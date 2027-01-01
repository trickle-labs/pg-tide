#!/usr/bin/env bash
# Only private, throwaway clusters. No external database URL or existing data directory.
set -euo pipefail
export PATH="/usr/lib/postgresql/18/bin:$PATH"
[[ $(id -u) != 0 && $(postgres --version) == *" 18."* ]]
unset PGSERVICE PGHOSTADDR PGOPTIONS PGDATABASE
work=$(mktemp -d /tmp/tide-dr.XXXXXXXX)
export PGHOST="$work" PGPORT=54918 PGUSER=postgres
cleanup() {
    for dir in "$work"/{primary,recovered}; do
        if [[ -s $dir/postmaster.pid ]]; then
            pg_ctl -D "$dir" -m immediate -w stop || return 1
        fi
    done
    rm -rf -- "$work"
}
trap cleanup EXIT
mkdir "$work/archive"
initdb -D "$work/primary" -U postgres --no-locale -E UTF8 -A trust >/dev/null
cat >> "$work/primary/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$work'
port = $PGPORT
archive_mode = on
archive_command = 'cp %p $work/archive/%f'
EOF
start_cluster() {
    pg_ctl -D "$work/$1" -l "$work/$1.log" -w start || { tail "$work/$1.log"; return 1; }
}
sql() { psql -XAtq -v ON_ERROR_STOP=1 -d "$@"; }
start_cluster primary
createdb source_db
sql source_db <<'SQL'
CREATE EXTENSION pg_tide;
CREATE TABLE orders(id integer PRIMARY KEY);
SELECT tide.outbox_create_if_not_exists('orders', 24, 10000, 'none');
BEGIN;
INSERT INTO orders VALUES (1),(2),(3);
SELECT tide.outbox_publish('orders',jsonb_build_object('order_id',id),'{}'::jsonb)
FROM orders ORDER BY id;
COMMIT;
INSERT INTO tide.relay_consumer_offsets
(relay_group_id,pipeline_id,outbox_name,last_change_id,worker_id,updated_at)
SELECT 'dr','orders-dr','orders',min(id),'dr-worker',now() FROM tide.tide_outbox_messages;
INSERT INTO tide.relay_dlq
(relay_mode,pipeline_name,source_name,sink_name,dedup_key,subject,payload,error_message,error_kind)
SELECT 'forward','orders-dr','orders','nats','outbox_orders:'||id||':0','orders',
       payload,'fixture','sink_permanent'
FROM tide.tide_outbox_messages ORDER BY id LIMIT 1;
SQL
snapshot() {
    sql "$1" <<'SQL'
SELECT extversion FROM pg_extension WHERE extname='pg_tide';
SELECT id FROM orders ORDER BY id;
SELECT id,payload,headers FROM tide.tide_outbox_messages ORDER BY id;
SELECT relay_group_id,pipeline_id,outbox_name,last_change_id FROM tide.relay_consumer_offsets ORDER BY 1,2;
SELECT dedup_key,payload,resolved FROM tide.relay_dlq ORDER BY id;
SQL
}
verify() {
    snapshot "$1" > "$work/$1.actual"
    diff -u "$work/expected" "$work/$1.actual"
    sql "$1" <<'SQL'
DO $$
DECLARE frontier bigint;
BEGIN
    SELECT max(id) INTO frontier FROM tide.tide_outbox_messages;
    PERFORM tide.outbox_publish('orders','{"order_id":4}'::jsonb,'{}'::jsonb);
    IF (SELECT count(*) FROM tide.tide_outbox_messages WHERE id > frontier) <> 1 THEN
        RAISE EXCEPTION 'outbox identity did not advance';
    END IF;
END $$;
SQL
}
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# Preserve a gap above the maximum row ID, so a max(id) repair cannot pass.
sql source_db -c "SELECT nextval(pg_get_serial_sequence('tide.tide_outbox_messages','id'))"
snapshot source_db > "$work/expected"
sequence_snapshot() {
    sql "$1" <<'SQL'
SELECT format('SELECT last_value, is_called FROM %s', 
    pg_get_serial_sequence('tide.tide_outbox_messages','id'))
\gexec
SQL
}
sequence_snapshot source_db > "$work/sequence.expected"
pg_basebackup -D "$work/recovered" -X stream -c fast
pg_verifybackup "$work/recovered"
sql source_db -c "SELECT pg_create_restore_point('before_second_ack')"
pg_dump -Fc -f "$work/logical.dump" source_db
# Older releases omit some owned sequence states. Capture missing values
# while the fixture is quiescent. The 0.54.1 migration makes this file empty.
sql source_db -f "$script_dir/dump_extension_sequences.sql" > "$work/sequences.sql"
sql source_db -c "UPDATE tide.relay_consumer_offsets SET last_change_id=(SELECT max(id) FROM tide.tide_outbox_messages)"
segment=$(sql source_db -c "SELECT pg_walfile_name(pg_switch_wal())")
for i in {1..60}; do
    [[ -f "$work/archive/$segment" ]] && break
    sleep 1
done
test -s "$work/archive/$segment"
pg_ctl -D "$work/primary" -m fast -w stop
cat >> "$work/recovered/postgresql.conf" <<EOF
archive_mode = off
restore_command = 'cp $work/archive/%f %p'
recovery_target_name = 'before_second_ack'
recovery_target_action = 'promote'
EOF
touch "$work/recovered/recovery.signal"
start_cluster recovered
for i in {1..60}; do
    [[ $(sql postgres -c 'SELECT pg_is_in_recovery()') == f ]] && break
    sleep 1
done
[[ $(sql postgres -c 'SELECT pg_is_in_recovery()') == f ]]
echo "Verify physical PITR restore"
verify source_db
createdb logical_db
pg_restore --exit-on-error --dbname=logical_db "$work/logical.dump"
echo "Verify logical restore"
# Apply the legacy backup companion before enabling writers. Never infer
# sequence values from the maximum currently retained row.
if [[ -s "$work/sequences.sql" ]]; then
    sql logical_db -f "$work/sequences.sql"
fi
sequence_snapshot logical_db > "$work/sequence.actual"
diff -u "$work/sequence.expected" "$work/sequence.actual"
verify logical_db
