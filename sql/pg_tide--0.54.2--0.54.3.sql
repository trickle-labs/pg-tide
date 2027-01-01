-- pg_tide 0.54.2 -> 0.54.3: opt-in database reader admission.
-- Extension installation owns the functions; no cluster roles are created,
-- altered, or granted access. Reclamation remains explicitly quiesced-only.
CREATE FUNCTION tide.claim_check_reader_require_v2() RETURNS oid
LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, tide, pg_temp
AS $$
DECLARE
    reader_login pg_catalog.pg_roles%ROWTYPE;
    admission pg_catalog.pg_roles%ROWTYPE;
BEGIN
    SELECT * INTO reader_login FROM pg_catalog.pg_roles WHERE rolname = session_user;
    SELECT * INTO admission FROM pg_catalog.pg_roles
        WHERE rolname = 'tide_claim_check_reader_v2';
    IF reader_login.oid IS NULL OR admission.oid IS NULL
        OR NOT reader_login.rolcanlogin OR reader_login.rolsuper OR reader_login.rolcreaterole
        OR reader_login.rolcreatedb OR reader_login.rolreplication OR reader_login.rolbypassrls
        OR admission.rolcanlogin OR admission.rolsuper OR admission.rolcreaterole
        OR admission.rolcreatedb OR admission.rolreplication OR admission.rolbypassrls
        OR current_user <> pg_get_userbyid((SELECT relowner FROM pg_class
            WHERE oid = 'tide.claim_check_owned_objects'::regclass))
        OR has_schema_privilege(reader_login.oid, 'tide', 'CREATE')
        OR has_schema_privilege(admission.oid, 'tide', 'CREATE')
        OR has_table_privilege(reader_login.oid, 'tide.claim_check_owned_objects',
            'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
        OR has_table_privilege(admission.oid, 'tide.claim_check_owned_objects',
            'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
        OR has_any_column_privilege(reader_login.oid, 'tide.claim_check_owned_objects',
            'SELECT,INSERT,UPDATE,REFERENCES')
        OR has_any_column_privilege(admission.oid, 'tide.claim_check_owned_objects',
            'SELECT,INSERT,UPDATE,REFERENCES')
        OR current_setting('transaction_isolation') <> 'read committed'
        OR current_setting('lo_compat_privileges') <> 'off'
        OR NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_auth_members
            WHERE member = reader_login.oid AND roleid = admission.oid
              AND inherit_option AND NOT admin_option
        )
        OR EXISTS (
            SELECT 1 FROM pg_catalog.pg_auth_members
            WHERE member = admission.oid
               OR (member = reader_login.oid AND (roleid <> admission.oid OR admin_option))
        )
        OR has_any_column_privilege(reader_login.oid, 'tide.tide_outbox_messages', 'SELECT,INSERT,UPDATE,REFERENCES')
        OR has_any_column_privilege(admission.oid, 'tide.tide_outbox_messages', 'SELECT,INSERT,UPDATE,REFERENCES')
        OR EXISTS (
            SELECT 1 FROM pg_partition_tree('tide.tide_outbox_messages') part
            WHERE has_table_privilege(reader_login.oid, part.relid,
                      'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
               OR has_table_privilege(admission.oid, part.relid,
                      'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
               OR has_any_column_privilege(reader_login.oid, part.relid, 'SELECT,INSERT,UPDATE,REFERENCES')
               OR has_any_column_privilege(admission.oid, part.relid, 'SELECT,INSERT,UPDATE,REFERENCES')
        )
        OR has_function_privilege(reader_login.oid,
            'tide.poll_outbox(text,text,integer,integer)', 'EXECUTE')
        OR has_function_privilege(admission.oid,
            'tide.poll_outbox(text,text,integer,integer)', 'EXECUTE')
        OR has_function_privilege(reader_login.oid,
            'tide.ack_outbox_lease(text,text,bigint)', 'EXECUTE')
        OR has_function_privilege(admission.oid,
            'tide.ack_outbox_lease(text,text,bigint)', 'EXECUTE')
    THEN
        RAISE EXCEPTION 'claim-check reader admission denied' USING ERRCODE = '42501';
    END IF;
    RETURN reader_login.oid;
END;
$$;

-- Never expose a free-form privileged LO lookup. Only resolve a pointer
-- selected from a canonical row, and only if the registry and marker agree.
-- The candidate role is deliberately global across outboxes; origin/tenant
-- isolation is NOT inferred from the current ownership registry.
CREATE FUNCTION tide.claim_check_materialize_v2(p_payload jsonb) RETURNS jsonb
LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, tide, pg_temp
AS $$
DECLARE
    owned tide.claim_check_owned_objects%ROWTYPE;
    lo_owner oid;
    reference_text text;
BEGIN
    IF p_payload->'_cc' IS DISTINCT FROM 'true'::jsonb THEN
        RETURN p_payload;
    END IF;
    IF jsonb_typeof(p_payload->'oid') IS DISTINCT FROM 'string'
        OR p_payload->>'oid' !~ '^[+]?[0-9]+$' THEN
        RAISE EXCEPTION 'invalid claim-check reference' USING ERRCODE = '22023';
    END IF;
    reference_text := ltrim(p_payload->>'oid', '+0');
    IF reference_text = '' OR length(reference_text) > 10 THEN
        RAISE EXCEPTION 'invalid claim-check reference' USING ERRCODE = '22023';
    END IF;
    IF reference_text::bigint > 4294967295 THEN
        RAISE EXCEPTION 'invalid claim-check reference' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO owned FROM tide.claim_check_owned_objects
        WHERE object_oid = reference_text::oid;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'claim-check object is not registered' USING ERRCODE = '42501';
    END IF;
    SELECT lomowner INTO lo_owner FROM pg_catalog.pg_largeobject_metadata
        WHERE oid = owned.object_oid;
    IF NOT FOUND OR lo_owner IS DISTINCT FROM (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user)
        OR obj_description(owned.object_oid, 'pg_largeobject')
            IS DISTINCT FROM 'pg_tide:' || owned.ownership_token::text
        OR has_largeobject_privilege(session_user, owned.object_oid, 'SELECT')
        OR has_largeobject_privilege('tide_claim_check_reader_v2'::name, owned.object_oid, 'SELECT')
    THEN
        RAISE EXCEPTION 'claim-check ownership or reader isolation mismatch'
            USING ERRCODE = '42501';
    END IF;
    RETURN convert_from(lo_get(owned.object_oid), 'UTF8')::jsonb;
END;
$$;

CREATE FUNCTION tide.claim_check_read_batch_v2(
    p_outbox text, p_after bigint, p_limit integer
) RETURNS TABLE(id bigint, payload jsonb, headers jsonb, created_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide, pg_temp
AS $$
BEGIN
    PERFORM tide.claim_check_reader_require_v2();
    IF p_outbox IS NULL OR p_outbox !~ '^[a-zA-Z0-9_-]+$'
        OR p_after IS NULL OR p_after < 0
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'invalid admitted reader arguments' USING ERRCODE = '22023';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('pg_tide:outbox:' || p_outbox, 0));
    RETURN QUERY SELECT m.id, tide.claim_check_materialize_v2(m.payload), m.headers, m.created_at
        FROM tide.tide_outbox_messages m
        WHERE m.outbox_name = p_outbox AND m.id > p_after
        ORDER BY m.id LIMIT p_limit;
END;
$$;

-- Prefix the lease consumer with the authenticated login, so another login
-- cannot acknowledge a lease merely by choosing the same worker identifier.
CREATE FUNCTION tide.claim_check_poll_group_v2(
    p_group text, p_consumer text, p_limit integer, p_seconds integer
) RETURNS TABLE(outbox_id bigint, payload jsonb, headers jsonb, created_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide, pg_temp
AS $$
DECLARE
    consumer text;
    login_oid oid;
BEGIN
    login_oid := tide.claim_check_reader_require_v2();
    IF p_consumer IS NULL OR p_consumer !~ '^[a-zA-Z0-9_-]{1,128}$'
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000
        OR p_seconds IS NULL OR p_seconds NOT BETWEEN 1 AND 300 THEN
        RAISE EXCEPTION 'invalid admitted group reader arguments' USING ERRCODE = '22023';
    END IF;
    consumer := login_oid::text || ':' || p_consumer;
    RETURN QUERY SELECT r.outbox_id, tide.claim_check_materialize_v2(r.payload),
        r.headers, r.created_at
        FROM tide.poll_outbox(p_group, consumer, p_limit, p_seconds) r;
    IF FOUND AND NOT EXISTS (
        SELECT 1 FROM tide.tide_consumer_leases l
        WHERE l.group_name = p_group AND l.consumer_id = consumer
          AND l.expires_at > clock_timestamp()
    ) THEN
        RAISE EXCEPTION 'admitted reader lease expired during decode';
    END IF;
END;
$$;

CREATE FUNCTION tide.claim_check_ack_group_v2(
    p_group text, p_consumer text, p_last bigint
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide, pg_temp
AS $$
DECLARE
    login_oid oid;
BEGIN
    login_oid := tide.claim_check_reader_require_v2();
    IF p_consumer IS NULL OR p_consumer !~ '^[a-zA-Z0-9_-]{1,128}$' THEN
        RAISE EXCEPTION 'invalid admitted group consumer' USING ERRCODE = '22023';
    END IF;
    PERFORM tide.ack_outbox_lease(p_group, login_oid::text || ':' || p_consumer, p_last);
END;
$$;

REVOKE ALL ON FUNCTION tide.claim_check_reader_require_v2(),
    tide.claim_check_materialize_v2(jsonb),
    tide.claim_check_read_batch_v2(text,bigint,integer),
    tide.claim_check_poll_group_v2(text,text,integer,integer),
    tide.claim_check_ack_group_v2(text,text,bigint) FROM PUBLIC;

-- Do not inherit operator default EXECUTE grants for these privileged entry points.
-- Keep only the function owner's ACL; provisioning is an explicit later step.
DO $$
DECLARE
    grant_row record;
BEGIN
    FOR grant_row IN
        SELECT DISTINCT p.oid::regprocedure AS signature, r.rolname
        FROM pg_catalog.pg_proc p
        CROSS JOIN LATERAL pg_catalog.aclexplode(p.proacl) a
        JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
        WHERE p.oid IN (
            'tide.claim_check_reader_require_v2()'::regprocedure,
            'tide.claim_check_materialize_v2(jsonb)'::regprocedure,
            'tide.claim_check_read_batch_v2(text,bigint,integer)'::regprocedure,
            'tide.claim_check_poll_group_v2(text,text,integer,integer)'::regprocedure,
            'tide.claim_check_ack_group_v2(text,text,bigint)'::regprocedure
        ) AND a.grantee <> p.proowner
    LOOP
        EXECUTE pg_catalog.format('REVOKE ALL ON FUNCTION %s FROM %I CASCADE',
            grant_row.signature, grant_row.rolname);
    END LOOP;
END;
$$;
