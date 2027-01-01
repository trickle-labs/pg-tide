#!/usr/bin/env bash
# Versioned ownership and admission regressions, isolated PostgreSQL 18 instance. Never accept a database URL.
set -euo pipefail
export PATH="/usr/lib/postgresql/18/bin:$PATH"
[[ $(id -u) != 0 && $(postgres --version) == *" 18."* ]]
unset PGSERVICE PGHOSTADDR PGOPTIONS PGDATABASE
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
work=$(mktemp -d /tmp/tide-cc-review.XXXXXXXX)
export PGHOST="$work" PGPORT=54919 PGUSER=postgres
cleanup() {
    if [[ -s $work/data/postmaster.pid ]]; then
        pg_ctl -D "$work/data" -m immediate -w stop || return 1
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
initdb -D "$work/data" -U postgres --no-locale -E UTF8 -A trust >/dev/null
pg_ctl -D "$work/data" -l "$work/server.log" -o "-c listen_addresses='' -k $work -p $PGPORT" -w start
sql() { psql -XAtq -v ON_ERROR_STOP=1 -d "$@"; }
# Roles are cluster-level operator prerequisites, not extension-created objects.
# Provision them before both installs so the normal migration grants are exercised.
sql postgres -c "CREATE ROLE tide_publisher NOLOGIN; CREATE ROLE tide_relay NOLOGIN;"
createdb source_db
sql source_db -c "CREATE EXTENSION pg_tide VERSION '0.54.1'"
# Legacy object created before upgrade must never be adopted.
sql source_db -c "SELECT tide.outbox_create_if_not_exists('cc-legacy', 24, 10000, 'none'); SELECT tide.outbox_publish_large('cc-legacy', '{\"legacy\":true}', '', 0)"
sql source_db -c "ALTER EXTENSION pg_tide UPDATE TO '0.54.2'"
# Installing or updating must work before deployment roles are provisioned.
[[ $(sql source_db -c "SELECT to_regrole('tide_claim_check_reader_v2') IS NULL") == t ]]
sql source_db -c "BEGIN; ALTER EXTENSION pg_tide UPDATE TO '0.54.3'; ROLLBACK;"
[[ $(sql source_db -c "SELECT extversion = '0.54.2' AND to_regprocedure('tide.claim_check_read_batch_v2(text,bigint,integer)') IS NULL FROM pg_extension WHERE extname='pg_tide'") == t ]]
sql source_db -c "ALTER EXTENSION pg_tide UPDATE TO '0.54.3'"
sql source_db -c "BEGIN; ALTER EXTENSION pg_tide UPDATE TO '0.54.4'; ROLLBACK;"
[[ $(sql source_db -c "SELECT extversion = '0.54.3' AND to_regprocedure('tide.claim_check_read_range_v2(text,bigint,bigint,integer)') IS NULL FROM pg_extension WHERE extname='pg_tide'") == t ]]
sql source_db -c "ALTER EXTENSION pg_tide UPDATE TO '0.54.4'"
createdb fresh_db
sql fresh_db -c "CREATE EXTENSION pg_tide VERSION '0.54.4'"
for db in source_db fresh_db; do
    [[ $(sql "$db" -c "SELECT extversion FROM pg_extension WHERE extname='pg_tide'") == 0.54.4 ]]
    [[ $(sql "$db" -c "SELECT 'tide.claim_check_owned_objects'::regclass::oid = ANY(extconfig) FROM pg_extension WHERE extname='pg_tide'") == t ]]
    [[ $(sql "$db" -c "SELECT count(*) FROM tide.claim_check_owned_objects") == 0 ]]
    [[ $(sql "$db" -c "SELECT to_regrole('tide_claim_check_reader_v2') IS NULL") == t ]]
    # All eight functions are packaged extension members, not ad-hoc test SQL.
    [[ $(sql "$db" -c "SELECT count(*) FROM pg_depend d
        JOIN pg_extension e ON d.refobjid=e.oid AND d.refclassid='pg_extension'::regclass
        JOIN pg_proc p ON d.objid=p.oid AND d.classid='pg_proc'::regclass
        WHERE d.deptype='e' AND e.extname='pg_tide'
          AND p.pronamespace='tide'::regnamespace AND p.proname IN
          ('claim_check_reader_require_v2','claim_check_materialize_v2',
           'claim_check_read_batch_v2','claim_check_poll_group_v2','claim_check_ack_group_v2',
           'claim_check_read_range_v2','claim_check_poll_group_for_outbox_v2','claim_check_ack_group_for_outbox_v2')") == 8 ]]
    [[ $(sql "$db" -c "SELECT count(*) FROM pg_proc p
        CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a
        WHERE p.pronamespace='tide'::regnamespace AND p.proname IN
          ('claim_check_reader_require_v2','claim_check_materialize_v2',
           'claim_check_read_batch_v2','claim_check_poll_group_v2','claim_check_ack_group_v2',
           'claim_check_read_range_v2','claim_check_poll_group_for_outbox_v2','claim_check_ack_group_for_outbox_v2')
          AND a.grantee <> p.proowner") == 0 ]]
    # Positive controls ensure these are the actual application roles, not empty placeholders.
    [[ $(sql "$db" -c "SELECT has_schema_privilege('tide_publisher','tide','USAGE') AND has_schema_privilege('tide_relay','tide','USAGE') AND has_function_privilege('tide_publisher','tide.outbox_publish_large(text,jsonb,text,integer)','EXECUTE')") == t ]]
    [[ $(sql "$db" -c "SELECT NOT has_table_privilege('tide_publisher','tide.claim_check_owned_objects','INSERT') AND NOT has_function_privilege('tide_publisher','tide.claim_check_reclaim(oid,integer,boolean,boolean)','EXECUTE') AND NOT has_function_privilege('tide_relay','tide.claim_check_reclaim(oid,integer,boolean,boolean)','EXECUTE')") == t ]]
done
# Compare normalized installed catalog definitions before adding new fixtures.
python3 "$root/scripts/catalog_snapshot.py" --database-url source_db --output "$work/upgrade.json"
python3 "$root/scripts/catalog_snapshot.py" --database-url fresh_db --output "$work/fresh.json"
diff -u "$work/fresh.json" "$work/upgrade.json"
sql fresh_db -f "$root/tests/claim-check/fixture.sql"
sql source_db -f "$root/tests/claim-check/fixture.sql"
pg_dump -Fc -f "$work/logical.dump" source_db
createdb restored_db
pg_restore --exit-on-error --dbname=restored_db "$work/logical.dump"
# The restore must recover extension-owned state without reapplying SQL.
[[ $(sql restored_db -c "SELECT count(*) FROM tide.claim_check_owned_objects") == 1 ]]
[[ $(sql restored_db -c "SELECT to_regprocedure('tide.claim_check_read_batch_v2(text,bigint,integer)') IS NOT NULL AND to_regrole('tide_claim_check_reader_v2') IS NULL") == t ]]
# Crash with a reclamation transaction open. Wait until the backend has
# executed reclamation and reached its sleep, rather than racing a timer.
PGAPPNAME=tide-cc-precommit sql source_db -c 'BEGIN; SELECT tide.claim_check_reclaim(0,1,false,true); SELECT pg_sleep(60); COMMIT;' >"$work/precommit.log" 2>&1 &
worker=$!
ready=false
for _ in {1..100}; do
    if [[ $(sql postgres -c "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name='tide-cc-precommit' AND wait_event='PgSleep')") == t ]]; then
        ready=true
        break
    fi
    sleep 0.1
done
if [[ $ready != true ]]; then
    cat "$work/precommit.log"
    exit 1
fi
pg_ctl -D "$work/data" -m immediate -w stop
if wait "$worker"; then
    echo "reclamation transaction unexpectedly survived server crash" >&2
    exit 1
fi
pg_ctl -D "$work/data" -l "$work/server.log" -o "-c listen_addresses='' -k $work -p $PGPORT" -w start
for db in source_db restored_db fresh_db; do
    sql "$db" -f "$root/tests/claim-check/verify.sql"
    # Crash after committed reclaim; restart and confirm no resurrection or double count.
    pg_ctl -D "$work/data" -m immediate -w stop
    pg_ctl -D "$work/data" -l "$work/server.log" -o "-c listen_addresses='' -k $work -p $PGPORT" -w start
    [[ $(sql "$db" -c "SELECT (tide.claim_check_reclaim(0,1,false,true)->>'reclaimed')::int") == 0 ]]
    if [[ $db != fresh_db ]]; then
        [[ $(sql "$db" -c "SELECT convert_from(lo_get((payload->>'oid')::oid),'UTF8')::jsonb = '{\"legacy\":true}'::jsonb FROM tide.tide_outbox_messages WHERE outbox_name='cc-legacy'") == t ]]
    fi
done
echo "Claim-check migration: upgrade, fresh install, logical restore, ACL, transaction rollback, restart, exact survivors passed"

# Versioned admission is tested on a separate upgraded database in this private cluster.
source "$root/tests/claim-check/reader-admission-regression.sh"
