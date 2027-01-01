#!/usr/bin/env bash
# Review-only candidate, isolated PostgreSQL 18 instance. Never accept a database URL.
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
createdb source_db
sql source_db -c 'CREATE EXTENSION pg_tide'
# Legacy object created before candidate activation must never be adopted.
sql source_db -c "SELECT tide.outbox_create_if_not_exists('cc-legacy', 24, 10000, 'none'); SELECT tide.outbox_publish_large('cc-legacy', '{\"legacy\":true}', '', 0)"
sql source_db -f "$root/tests/claim-check/candidate.sql"
sql source_db -f "$root/tests/claim-check/fixture.sql"
pg_dump -Fc -f "$work/logical.dump" source_db
createdb restored_db
pg_restore --exit-on-error --dbname=restored_db "$work/logical.dump"
# The review replacement of an extension function is not dumped; reapply it.
sql restored_db -f "$root/tests/claim-check/candidate.sql"
# Crash with a reclamation transaction open. Wait until the backend has
# executed reclamation and reached its sleep, rather than racing a timer.
PGAPPNAME=tide-cc-precommit sql source_db -c 'BEGIN; SELECT tide_claim_check_review.reclaim(0,1,false,true); SELECT pg_sleep(60); COMMIT;' >"$work/precommit.log" 2>&1 &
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
for db in source_db restored_db; do
    sql "$db" -f "$root/tests/claim-check/verify.sql"
    # Crash after committed reclaim; restart and confirm no resurrection or double count.
    pg_ctl -D "$work/data" -m immediate -w stop
    pg_ctl -D "$work/data" -l "$work/server.log" -o "-c listen_addresses='' -k $work -p $PGPORT" -w start
    [[ $(sql "$db" -c "SELECT (tide_claim_check_review.reclaim(0,1,false,true)->>'reclaimed')::int") == 0 ]]
    [[ $(sql "$db" -c "SELECT convert_from(lo_get((payload->>'oid')::oid),'UTF8')::jsonb = '{\"legacy\":true}'::jsonb FROM tide.tide_outbox_messages WHERE outbox_name='cc-legacy'") == t ]]
done
echo "Claim-check review: source, logical restore, transaction rollback, restart, exact survivors passed"
