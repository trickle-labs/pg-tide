-- pg_tide 0.54.3 -> 0.54.4: bounded materialization and group routing.
-- No production grants, role provisioning or reclamation changes.
CREATE FUNCTION tide.claim_check_read_range_v2(
    p_outbox text, p_after bigint, p_through bigint, p_limit integer
) RETURNS TABLE(id bigint, payload jsonb, headers jsonb, created_at timestamptz, consumed boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide, pg_temp
AS $$
BEGIN
    PERFORM tide.claim_check_reader_require_v2();
    IF p_outbox IS NULL OR p_outbox !~ '^[a-zA-Z0-9_-]+$'
        OR p_after IS NULL OR p_after < 0
        OR p_through IS NULL OR p_through < p_after
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'invalid admitted range arguments' USING ERRCODE = '22023';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('pg_tide:outbox:' || p_outbox, 0));
    RETURN QUERY WITH selected AS MATERIALIZED (
        SELECT m.id, m.payload, m.headers, m.created_at, m.consumed_at
        FROM tide.tide_outbox_messages m
        WHERE m.outbox_name = p_outbox AND m.id > p_after AND m.id <= p_through
        ORDER BY m.id LIMIT p_limit
    )
    SELECT s.id, tide.claim_check_materialize_v2(s.payload), s.headers, s.created_at,
        s.consumed_at IS NOT NULL FROM selected s ORDER BY s.id;
END;
$$;

-- Pin the trusted group mapping for the duration of the API transaction.
-- The relay must not label messages from a different outbox as its own.
CREATE FUNCTION tide.claim_check_poll_group_for_outbox_v2(
    p_outbox text, p_group text, p_consumer text, p_limit integer, p_seconds integer
) RETURNS TABLE(outbox_id bigint, payload jsonb, headers jsonb, created_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide, pg_temp
AS $$
DECLARE
    queue text;
BEGIN
    PERFORM tide.claim_check_reader_require_v2();
    SELECT g.outbox_name INTO queue FROM tide.tide_consumer_groups g
        WHERE g.group_name = p_group FOR SHARE;
    IF NOT FOUND OR queue IS DISTINCT FROM p_outbox THEN
        RAISE EXCEPTION 'consumer group does not match outbox' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY SELECT r.outbox_id, r.payload, r.headers, r.created_at
        FROM tide.claim_check_poll_group_v2(p_group, p_consumer, p_limit, p_seconds) r;
END;
$$;

CREATE FUNCTION tide.claim_check_ack_group_for_outbox_v2(
    p_outbox text, p_group text, p_consumer text, p_last bigint
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide, pg_temp
AS $$
DECLARE
    queue text;
BEGIN
    PERFORM tide.claim_check_reader_require_v2();
    SELECT g.outbox_name INTO queue FROM tide.tide_consumer_groups g
        WHERE g.group_name = p_group FOR SHARE;
    IF NOT FOUND OR queue IS DISTINCT FROM p_outbox THEN
        RAISE EXCEPTION 'consumer group does not match outbox' USING ERRCODE = '22023';
    END IF;
    PERFORM tide.claim_check_ack_group_v2(p_group, p_consumer, p_last);
END;
$$;

REVOKE ALL ON FUNCTION tide.claim_check_read_range_v2(text,bigint,bigint,integer),
    tide.claim_check_poll_group_for_outbox_v2(text,text,text,integer,integer),
    tide.claim_check_ack_group_for_outbox_v2(text,text,text,bigint) FROM PUBLIC;

-- Same owner-only default ACL policy as 0.54.3.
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
            'tide.claim_check_read_range_v2(text,bigint,bigint,integer)'::regprocedure,
            'tide.claim_check_poll_group_for_outbox_v2(text,text,text,integer,integer)'::regprocedure,
            'tide.claim_check_ack_group_for_outbox_v2(text,text,text,bigint)'::regprocedure
        ) AND a.grantee <> p.proowner
    LOOP
        EXECUTE pg_catalog.format('REVOKE ALL ON FUNCTION %s FROM %I CASCADE',
            grant_row.signature, grant_row.rolname);
    END LOOP;
END;
$$;

-- The historical tenant policies resolve a reserved pg_ role name directly.
-- A normal installation cannot create that role, so lookup must tolerate its
-- absence. Preserve owner/tenant policies and the legacy admin check if the
-- role exists; do not grant any additional privileges or bypass RLS.
ALTER POLICY relay_outbox_tenant_isolation ON tide.relay_outbox_config
    USING (
        COALESCE(pg_catalog.pg_has_role(current_user,
            pg_catalog.to_regrole('pg_tide_admin')::oid, 'MEMBER'), false)
        OR EXISTS (
            SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper
        )
        OR EXISTS (
            SELECT 1 FROM tide.relay_tenant_grants g
            WHERE g.tenant_name = relay_outbox_config.tenant_name
              AND pg_has_role(current_user, g.role_name, 'MEMBER')
        )
    );

ALTER POLICY relay_inbox_tenant_isolation ON tide.relay_inbox_config
    USING (
        COALESCE(pg_catalog.pg_has_role(current_user,
            pg_catalog.to_regrole('pg_tide_admin')::oid, 'MEMBER'), false)
        OR EXISTS (
            SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper
        )
        OR EXISTS (
            SELECT 1 FROM tide.relay_tenant_grants g
            WHERE g.tenant_name = relay_inbox_config.tenant_name
              AND pg_has_role(current_user, g.role_name, 'MEMBER')
        )
    );
