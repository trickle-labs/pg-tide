# Run only from test_claim_check_review_pg18.sh after its private cluster is
# running. Do not invoke this fixture against a real database.
[[ ${work:-} == /tmp/tide-cc-review.* && ${PGHOST:-} == "$work" \
    && ${PGPORT:-} == 54919 && -S "$work/.s.PGSQL.54919" ]] || {
    echo "reader admission fixture requires the disposable test cluster" >&2
    return 1 2>/dev/null || exit 1
}
reader_admission_regression() {
    local worker ready oid id output holder reader
    createdb admission_db
    sql postgres -c "
        CREATE ROLE tide_claim_check_reader_v2 NOLOGIN;
        CREATE ROLE cc_legacy_login LOGIN;
        CREATE ROLE cc_admitted_login LOGIN;
        CREATE ROLE cc_admitted_other LOGIN;
        CREATE ROLE cc_unknown_login LOGIN;
        GRANT tide_relay, pg_read_all_data TO cc_legacy_login;
        GRANT tide_claim_check_reader_v2 TO cc_admitted_login, cc_admitted_other;"
    sql admission_db -c "
        CREATE EXTENSION pg_tide VERSION '0.54.2';
        SELECT tide.outbox_create_if_not_exists('admission', 24, 10000, 'none');
        SELECT tide.create_consumer_group('cc-admission', 'admission', 'earliest', false);
        SELECT tide.outbox_publish_large('admission', '{\"reader\":\"verified\"}', '', 0);"
    # A cluster role existing before upgrade must not acquire API grants.
    # Even owner-defined default function grants cannot activate admission.
    sql admission_db -c "ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO tide_claim_check_reader_v2;"
    sql admission_db -c "ALTER EXTENSION pg_tide UPDATE TO '0.54.3'"
    sql admission_db -c "ALTER EXTENSION pg_tide UPDATE TO '0.54.4'"
    sql admission_db -c "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM tide_claim_check_reader_v2;"
    [[ $(sql admission_db -c "SELECT extversion FROM pg_extension WHERE extname='pg_tide'") == 0.54.4 ]]
    [[ $(sql admission_db -c "SELECT NOT has_function_privilege('tide_claim_check_reader_v2',
        'tide.claim_check_read_batch_v2(text,bigint,integer)','EXECUTE')") == t ]]
    [[ $(sql admission_db -c "SELECT NOT has_function_privilege('tide_claim_check_reader_v2',
        'tide.claim_check_read_range_v2(text,bigint,bigint,integer)','EXECUTE')") == t ]]
    # Only this isolated fixture grants the operator-provisioned role access.
    sql admission_db -c "GRANT USAGE ON SCHEMA tide TO tide_claim_check_reader_v2;
        GRANT EXECUTE ON FUNCTION tide.claim_check_read_batch_v2(text,bigint,integer),
          tide.claim_check_poll_group_v2(text,text,integer,integer),
          tide.claim_check_ack_group_v2(text,text,bigint),
          tide.claim_check_read_range_v2(text,bigint,bigint,integer),
          tide.claim_check_poll_group_for_outbox_v2(text,text,text,integer,integer),
          tide.claim_check_ack_group_for_outbox_v2(text,text,text,bigint) TO tide_claim_check_reader_v2;"
    # The upgraded catalog must evaluate tenant RLS without the reserved
    # pg_tide_admin role. Verify that a grant exposes only the authorized
    # login's pipeline; no catalog owner or admin membership is needed.
    sql admission_db -c "GRANT SELECT ON tide.relay_outbox_config, tide.relay_tenant_grants TO tide_claim_check_reader_v2;
        SELECT tide.relay_set_outbox_v2('{\"name\":\"cc-admission-relay\",\"outbox\":\"admission\",\"sink_type\":\"nats\",\"config\":{\"url\":\"nats://localhost:4222\",\"subject\":\"admission.events\"}}');"
    [[ $(sql admission_db -U cc_admitted_login -c "SELECT count(*) FROM tide.relay_outbox_config WHERE name='cc-admission-relay'") == 0 ]]
    sql admission_db -c "SELECT tide.relay_grant_tenant('default', 'cc_admitted_login')"
    [[ $(sql admission_db -U cc_admitted_login -c "SELECT count(*) FROM tide.relay_outbox_config WHERE name='cc-admission-relay'") == 1 ]]
    [[ $(sql admission_db -U cc_admitted_other -c "SELECT count(*) FROM tide.relay_outbox_config WHERE name='cc-admission-relay'") == 0 ]]
    sql admission_db -c "SELECT tide.relay_revoke_tenant('default', 'cc_admitted_login')"
    [[ $(sql admission_db -U cc_admitted_login -c "SELECT count(*) FROM tide.relay_outbox_config WHERE name='cc-admission-relay'") == 0 ]]
    oid=$(sql admission_db -c "SELECT object_oid FROM tide.claim_check_owned_objects")
    id=$(sql admission_db -c "SELECT id FROM tide.tide_outbox_messages WHERE outbox_name='admission'")
    [[ $oid =~ ^[0-9]+$ && $id =~ ^[0-9]+$ ]]

    # A real legacy credential initially has the old raw read privileges.
    [[ $(sql admission_db -U cc_legacy_login -c \
        "SELECT convert_from(lo_get((payload->>'oid')::oid),'UTF8')::jsonb = '{\"reader\":\"verified\"}'::jsonb FROM tide.tide_outbox_messages WHERE id=$id") == t ]]
    PGAPPNAME=tide-cc-legacy-active sql admission_db -U cc_legacy_login -c \
        "BEGIN; SELECT id FROM tide.tide_outbox_messages WHERE id=$id; COMMIT; SELECT pg_sleep(60)" \
        >"$work/legacy-active.log" 2>&1 &
    worker=$!
    ready=false
    for _ in {1..100}; do
        if [[ $(sql postgres -c "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
            WHERE application_name='tide-cc-legacy-active' AND usename='cc_legacy_login'
                AND datname='admission_db' AND wait_event='PgSleep')") == t ]]; then
            ready=true
            break
        fi
        sleep 0.1
    done
    if [[ $ready != true ]]; then
        cat "$work/legacy-active.log"
        exit 1
    fi

    # Credential rotation and drain are explicit fixture operator actions,
    # not side effects of a reader API or reclamation function.
    sql postgres -c "ALTER ROLE cc_legacy_login NOLOGIN;
        REVOKE tide_relay, pg_read_all_data FROM cc_legacy_login;"
    [[ $(sql postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
        WHERE application_name='tide-cc-legacy-active' AND usename='cc_legacy_login'
          AND datname='admission_db'") == t ]]
    if wait "$worker"; then
        echo "legacy reader unexpectedly survived credential rotation" >&2
        exit 1
    fi
    if output=$(sql admission_db -U cc_legacy_login -c "SELECT 1" 2>&1); then
        echo "disabled legacy login unexpectedly connected" >&2
        exit 1
    fi
    [[ $output == *"not permitted to log in"* ]]

    expect_reader_denied() {
        local role=$1 statement=$2 message
        if message=$(sql admission_db -U "$role" -v VERBOSITY=verbose -c "$statement" 2>&1); then
            echo "unexpected successful reader operation" >&2
            exit 1
        fi
        [[ $message == *42501* ]] || { printf '%s\n' "$message" >&2; exit 1; }
    }

    # Real per-login access checks, not SET ROLE in an administrator session.
    expect_reader_denied cc_unknown_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    expect_reader_denied cc_admitted_login "SELECT payload FROM tide.tide_outbox_messages"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_owned_objects"
    expect_reader_denied cc_admitted_login "SELECT lo_get($oid::oid)"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.poll_outbox('cc-admission','worker',1,30)"
    expect_reader_denied cc_admitted_login "SELECT tide.claim_check_materialize_v2('{\"_cc\":true,\"oid\":\"$oid\"}')"
    expect_reader_denied cc_admitted_login "SELECT tide.claim_check_reclaim()"
    [[ $(sql admission_db -U cc_admitted_login -c \
        "SELECT payload = '{\"reader\":\"verified\"}'::jsonb AND id=$id FROM tide.claim_check_read_batch_v2('admission',0,1)") == t ]]
    [[ $(sql admission_db -U cc_admitted_other -c \
        "SELECT payload = '{\"reader\":\"verified\"}'::jsonb FROM tide.claim_check_read_batch_v2('admission',0,1)") == t ]]

    # The new database API must itself retain the maintenance fence through
    # actual LO materialization, rather than returning a pointer to a client.
    PGAPPNAME=tide-cc-admission-holder sql admission_db -c \
        "BEGIN; LOCK TABLE pg_catalog.pg_largeobject IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(60); COMMIT" \
        >"$work/admission-holder.log" 2>&1 &
    holder=$!
    ready=false
    for _ in {1..100}; do
        if [[ $(sql postgres -c "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
            WHERE application_name='tide-cc-admission-holder' AND datname='admission_db'
                AND wait_event='PgSleep')") == t ]]; then
            ready=true
            break
        fi
        sleep 0.1
    done
    [[ $ready == true ]] || { cat "$work/admission-holder.log" >&2; exit 1; }

    PGAPPNAME=tide-cc-admission-reader sql admission_db -U cc_admitted_login -c \
        "SELECT payload = '{\"reader\":\"verified\"}'::jsonb FROM tide.claim_check_read_batch_v2('admission',0,1)" \
        >"$work/admission-reader.log" 2>&1 &
    reader=$!
    ready=false
    for _ in {1..100}; do
        if [[ $(sql postgres -c "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
            WHERE application_name='tide-cc-admission-reader' AND datname='admission_db'
                AND usename='cc_admitted_login' AND wait_event_type='Lock')") == t ]]; then
            ready=true
            break
        fi
        sleep 0.1
    done
    [[ $ready == true ]] || { cat "$work/admission-reader.log" >&2; exit 1; }
    if output=$(sql admission_db -v VERBOSITY=verbose -c "SELECT tide.claim_check_reclaim()" 2>&1); then
        echo "maintenance unexpectedly acquired the fence during materialization" >&2
        exit 1
    fi
    [[ $output == *55P03* ]] || { printf '%s\n' "$output" >&2; exit 1; }
    [[ $(sql postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
        WHERE application_name='tide-cc-admission-holder' AND datname='admission_db'") == t ]]
    if wait "$holder"; then
        echo "fixture catalog lock holder unexpectedly completed" >&2
        exit 1
    fi
    wait "$reader" || { cat "$work/admission-reader.log" >&2; exit 1; }
    [[ $(cat "$work/admission-reader.log") == t ]]
    [[ $(sql admission_db -c "SELECT (tide.claim_check_reclaim()->>'referenced')::int") == 1 ]]

    # Exercise the packaged entry point on a direct 0.54.4 install as well.
    sql fresh_db -c "GRANT USAGE ON SCHEMA tide TO tide_claim_check_reader_v2;
        GRANT EXECUTE ON FUNCTION tide.claim_check_read_batch_v2(text,bigint,integer) TO tide_claim_check_reader_v2;
        SELECT tide.outbox_create_if_not_exists('admission-fresh',24,10000,'none');
        SELECT tide.outbox_publish_large('admission-fresh','{\"reader\":\"fresh\"}', '', 0);"
    [[ $(sql fresh_db -U cc_admitted_login -c \
        "SELECT payload = '{\"reader\":\"fresh\"}'::jsonb FROM tide.claim_check_read_batch_v2('admission-fresh',0,1)") == t ]]
    sql fresh_db -c "REVOKE EXECUTE ON FUNCTION tide.claim_check_read_batch_v2(text,bigint,integer) FROM tide_claim_check_reader_v2"

    # A mismatched configured outbox must not acquire a group lease.
    if output=$(sql admission_db -U cc_admitted_login -c \
        "SELECT * FROM tide.claim_check_poll_group_for_outbox_v2('wrong','cc-admission','worker',1,30)" 2>&1); then
        echo "mismatched outbox unexpectedly polled" >&2
        exit 1
    fi
    [[ $output == *"consumer group does not match outbox"* ]]
    [[ $(sql admission_db -c "SELECT count(*) FROM tide.tide_consumer_leases WHERE group_name='cc-admission'") == 0 ]]

    # Group read materializes the payload; the lease is bound to the login,
    # not merely a caller-supplied consumer ID.
    [[ $(sql admission_db -U cc_admitted_login -c \
        "SELECT payload = '{\"reader\":\"verified\"}'::jsonb AND outbox_id=$id FROM tide.claim_check_poll_group_for_outbox_v2('admission','cc-admission','worker',1,30)") == t ]]
    if output=$(sql admission_db -U cc_admitted_other -c \
        "SELECT tide.claim_check_ack_group_v2('cc-admission','worker',$id)" 2>&1); then
        echo "a different login acknowledged another reader's lease" >&2
        exit 1
    fi
    [[ $output == *"missing or expired outbox lease"* ]]
    sql admission_db -U cc_admitted_login -c "SELECT tide.claim_check_ack_group_for_outbox_v2('admission','cc-admission','worker',$id)"
    [[ $(sql admission_db -c "SELECT min(committed_offset) FROM tide.tide_consumer_offsets WHERE group_name='cc-admission'") == "$id" ]]

    # An extra role invalidates admission even if the API grant still exists.
    sql postgres -c "GRANT pg_read_all_data TO cc_admitted_login"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    sql postgres -c "REVOKE pg_read_all_data FROM cc_admitted_login"
    [[ $(sql admission_db -U cc_admitted_login -c \
        "SELECT count(*) FROM tide.claim_check_read_batch_v2('admission',0,1)") == 1 ]]

    # Additional direct privileges invalidate admission, even when the API
    # itself still has EXECUTE. Test both registry and namespace isolation.
    sql admission_db -c "GRANT SELECT ON tide.claim_check_owned_objects TO cc_admitted_login"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    sql admission_db -c "REVOKE SELECT ON tide.claim_check_owned_objects FROM cc_admitted_login"
    sql admission_db -c "GRANT CREATE ON SCHEMA tide TO tide_claim_check_reader_v2"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    sql admission_db -c "REVOKE CREATE ON SCHEMA tide FROM tide_claim_check_reader_v2"

    # Direct object grants or a mismatched marker also invalidate the path,
    # even though the restricted login still has EXECUTE on the reader API.
    sql admission_db -c "GRANT SELECT ON LARGE OBJECT $oid TO cc_admitted_login"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    sql admission_db -c "REVOKE SELECT ON LARGE OBJECT $oid FROM cc_admitted_login"
    sql admission_db -c "COMMENT ON LARGE OBJECT $oid IS 'bad-owner-marker'"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    output=$(sql admission_db -c "SELECT 'pg_tide:' || ownership_token::text FROM tide.claim_check_owned_objects WHERE object_oid=$oid")
    [[ $output =~ ^pg_tide:[0-9a-f-]+$ ]]
    sql admission_db -c "COMMENT ON LARGE OBJECT $oid IS '$output'"
    [[ $(sql admission_db -U cc_admitted_login -c \
        "SELECT count(*) FROM tide.claim_check_read_batch_v2('admission',0,1)") == 1 ]]

    # A forged pointer to an unrelated, unregistered object cannot turn the
    # restricted API into an arbitrary privileged large-object lookup.
    sql admission_db -c "SELECT tide.outbox_publish('admission',
        jsonb_build_object('_cc',true,'oid',lo_from_bytea(0,convert_to('unrelated','UTF8'))::text),'{}'::jsonb)"
    [[ $(sql admission_db -U cc_admitted_login -c "SELECT count(*) FROM tide.claim_check_read_range_v2('admission',0,$id,1000)") == 1 ]]
    [[ $(sql admission_db -U cc_admitted_login -c "SELECT count(*) FROM tide.claim_check_read_range_v2('admission',$id,$id,1000)") == 0 ]]
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',$id,1)"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_poll_group_v2('cc-admission','worker',1,30)"
    [[ $(sql admission_db -c "SELECT count(*) FROM tide.tide_consumer_leases WHERE group_name='cc-admission'") == 0 ]]
    [[ $(sql admission_db -c "SELECT (tide.claim_check_reclaim()->>'reclaimed')::int") == 0 ]]
    # Removing API access is a reversible operator action, not a migration rollback.
    sql admission_db -c "REVOKE EXECUTE ON FUNCTION tide.claim_check_read_batch_v2(text,bigint,integer),
        tide.claim_check_poll_group_v2(text,text,integer,integer),
        tide.claim_check_ack_group_v2(text,text,bigint),
        tide.claim_check_read_range_v2(text,bigint,bigint,integer),
        tide.claim_check_poll_group_for_outbox_v2(text,text,text,integer,integer),
        tide.claim_check_ack_group_for_outbox_v2(text,text,text,bigint) FROM tide_claim_check_reader_v2"
    expect_reader_denied cc_admitted_login "SELECT * FROM tide.claim_check_read_batch_v2('admission',0,1)"
    echo "Claim-check reader admission: credential drain, restricted login, materialized reads, group lease isolation, invalid pointer rollback passed"
}
reader_admission_regression
