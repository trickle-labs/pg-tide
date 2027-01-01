-- Replace the installed function without altering earlier migration history.
CREATE OR REPLACE FUNCTION tide.admin_convert_outbox_storage(
    p_partition_span BIGINT DEFAULT 10000000,
    p_premake INTEGER DEFAULT 2,
    confirm_blocking_copy BOOLEAN DEFAULT FALSE
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, tide
AS $$
DECLARE
    v_layout TEXT;
    v_min_id BIGINT;
    v_max_id BIGINT;
    v_start BIGINT;
    v_span BIGINT := p_partition_span;
    v_shadow TEXT := 'tide_outbox_messages_v043_shadow';
    v_legacy TEXT := 'tide_outbox_messages_v043_legacy';
    v_seq TEXT;
    v_viewdef TEXT;
    v_outbox TEXT;
    v_range_count INTEGER;
BEGIN
    IF NOT confirm_blocking_copy THEN
        RAISE EXCEPTION
            'admin_convert_outbox_storage requires confirm_blocking_copy = TRUE';
    END IF;
    IF NOT (
        EXISTS (SELECT 1 FROM pg_roles
                 WHERE rolname = session_user AND rolsuper)
        OR (EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pg_tide_admin')
            AND pg_has_role(session_user, 'pg_tide_admin', 'MEMBER'))
    ) THEN
        RAISE EXCEPTION
            'admin_convert_outbox_storage: requires superuser or pg_tide_admin membership';
    END IF;
    IF v_span <= 0 OR p_premake < 0 OR p_premake > 100 THEN
        RAISE EXCEPTION 'partition span must be positive and p_premake must be 0..100';
    END IF;

    SELECT storage_layout INTO v_layout
      FROM tide.outbox_storage_config
     WHERE singleton
     FOR UPDATE;
    IF v_layout = 'id_range' THEN
        RETURN jsonb_build_object('storage_layout', 'id_range', 'converted', false);
    END IF;
    IF v_layout = 'legacy_noncanonical' THEN
        RAISE EXCEPTION
            'cannot convert legacy_noncanonical storage; restore the canonical '
            'shared parent or follow the explicit remediation procedure';
    END IF;

    PERFORM pg_advisory_xact_lock(
        hashtextextended('pg_tide:partition-maintenance', 0)
    );
    PERFORM pg_advisory_xact_lock(hashtextextended('pg_tide:outbox:conversion', 0));
    FOR v_outbox IN
        SELECT outbox_name FROM tide.tide_outbox_config ORDER BY outbox_name
    LOOP
        PERFORM pg_advisory_xact_lock(
            hashtextextended('pg_tide:outbox:' || v_outbox, 0)
        );
    END LOOP;
    LOCK TABLE tide.tide_outbox_messages IN ACCESS EXCLUSIVE MODE;
    EXECUTE format('DROP TABLE IF EXISTS tide.%I CASCADE', v_shadow);
    EXECUTE format(
        'CREATE TABLE tide.%I (LIKE tide.tide_outbox_messages INCLUDING ALL)
         PARTITION BY RANGE (id)',
        v_shadow
    );

    SELECT COALESCE(MIN(id), 0), COALESCE(MAX(id), 0)
      INTO v_min_id, v_max_id
      FROM tide.tide_outbox_messages;
    v_start := GREATEST(0, (v_min_id / v_span) * v_span);
    v_range_count := ((v_max_id - v_start) / v_span)::INTEGER + p_premake + 1;

    FOR i IN 0..v_range_count LOOP
        EXECUTE format(
            'CREATE TABLE tide.%I PARTITION OF tide.%I
               FOR VALUES FROM (%s) TO (%s)',
            format('tide_outbox_messages_v043_p_%s', v_start + i * v_span),
            v_shadow, v_start + i * v_span, v_start + (i + 1) * v_span
        );
    END LOOP;
    EXECUTE format(
        'CREATE TABLE tide.%I PARTITION OF tide.%I DEFAULT',
        v_shadow || '_default', v_shadow
    );
    EXECUTE format(
        'INSERT INTO tide.%I OVERRIDING SYSTEM VALUE
             SELECT * FROM tide.tide_outbox_messages',
        v_shadow
    );

    SELECT pg_get_serial_sequence(format('tide.%I', v_shadow), 'id')
      INTO v_seq;
    IF v_seq IS NOT NULL AND v_max_id > 0 THEN
        PERFORM setval(v_seq, v_max_id, true);
    END IF;

    ALTER TABLE tide.tide_outbox_messages RENAME TO tide_outbox_messages_v043_legacy;
    EXECUTE format('ALTER TABLE tide.%I RENAME TO tide_outbox_messages', v_shadow);

    -- Views retain relation OIDs across a table rename. Rebind the public
    -- views to the new canonical parent before returning.
    EXECUTE 'CREATE OR REPLACE VIEW tide.outbox_pending AS
        SELECT outbox_name, COUNT(*) AS pending_count, MIN(created_at) AS oldest_at,
               MAX(id) AS max_id
          FROM tide.tide_outbox_messages
         WHERE consumed_at IS NULL
         GROUP BY outbox_name';
    EXECUTE 'CREATE OR REPLACE VIEW tide.consumer_lag AS
        SELECT g.group_name, g.outbox_name, o.consumer_id, o.committed_offset,
               (SELECT COALESCE(MAX(id), 0)
                  FROM tide.tide_outbox_messages m
                 WHERE m.outbox_name = g.outbox_name) - o.committed_offset AS lag,
               o.last_heartbeat
          FROM tide.tide_consumer_groups g
          JOIN tide.tide_consumer_offsets o USING (group_name)';
    SELECT replace(
        pg_get_viewdef('tide.outbox_retention_status'::REGCLASS, true),
        v_legacy,
        'tide_outbox_messages'
    )
      INTO v_viewdef;
    EXECUTE 'CREATE OR REPLACE VIEW tide.outbox_retention_status AS ' || v_viewdef;

    UPDATE tide.outbox_storage_config
       SET storage_layout = 'id_range',
           partition_span = p_partition_span,
           premake_count = p_premake,
           updated_at = now()
     WHERE singleton;
    INSERT INTO tide.tide_partition_events
        (outbox_name, event_type, partition, strategy, details)
    VALUES ('*', 'converted', v_legacy, 'id_range', jsonb_build_object(
        'span', p_partition_span, 'premake', p_premake, 'legacy_table', v_legacy
    ));

    RETURN jsonb_build_object(
        'storage_layout', 'id_range',
        'converted', true,
        'legacy_table', v_legacy,
        'partition_span', p_partition_span,
        'premake', p_premake
    );
END;
$$;

-- Keep the original active row, metadata and error history across a retry.
ALTER TABLE tide.relay_dlq
    ADD COLUMN IF NOT EXISTS resolved_at timestamptz,
    ADD COLUMN IF NOT EXISTS resolved_by text,
    ADD COLUMN IF NOT EXISTS retry_requested_at timestamptz,
    ADD COLUMN IF NOT EXISTS retry_envelope jsonb;

CREATE OR REPLACE FUNCTION tide.dlq_requeue(p_pipeline_name text, p_dedup_key text)
RETURNS void LANGUAGE sql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
    UPDATE tide.relay_dlq
       SET retry_requested_at = clock_timestamp()
     WHERE pipeline_name = p_pipeline_name AND dedup_key = p_dedup_key
       AND NOT resolved AND retry_requested_at IS NULL AND retry_envelope IS NOT NULL;
$$;

CREATE OR REPLACE FUNCTION tide.relay_dlq_retry(p_id bigint)
RETURNS void LANGUAGE sql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
    UPDATE tide.relay_dlq SET retry_requested_at = clock_timestamp()
     WHERE id = p_id AND NOT resolved AND retry_requested_at IS NULL AND retry_envelope IS NOT NULL;
$$;

CREATE OR REPLACE FUNCTION tide.relay_dlq_retry_all()
RETURNS bigint LANGUAGE sql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
    WITH requests AS (
        UPDATE tide.relay_dlq SET retry_requested_at = clock_timestamp()
         WHERE NOT resolved AND retry_requested_at IS NULL AND retry_envelope IS NOT NULL RETURNING id
    ) SELECT count(*) FROM requests;
$$;

CREATE OR REPLACE FUNCTION tide.dlq_resolve(p_pipeline_name text, p_dedup_key text)
RETURNS void LANGUAGE sql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
    UPDATE tide.relay_dlq SET resolved = true, resolved_at = now(),
           resolved_by = current_user, retry_requested_at = NULL
     WHERE pipeline_name = p_pipeline_name AND dedup_key = p_dedup_key AND NOT resolved;
$$;

CREATE OR REPLACE FUNCTION tide.relay_dlq_resolve(p_id bigint)
RETURNS void LANGUAGE sql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
    UPDATE tide.relay_dlq SET resolved = true, resolved_at = now(),
           resolved_by = current_user, retry_requested_at = NULL
     WHERE id = p_id AND NOT resolved;
$$;

CREATE INDEX IF NOT EXISTS relay_dlq_requested
    ON tide.relay_dlq (pipeline_name, retry_requested_at, id)
    WHERE NOT resolved AND retry_requested_at IS NOT NULL;

-- One outstanding ordered range per group. A competing member may take
-- over only after expiration. The caller must use a unique consumer ID.
CREATE FUNCTION tide.poll_outbox(p_group text, p_consumer text, p_limit integer, p_seconds integer)
RETURNS TABLE(outbox_id bigint, payload jsonb, headers jsonb, created_at timestamptz)
LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
DECLARE
    queue text;
    reset_policy text;
    frontier bigint;
    first_id bigint;
    last_id bigint;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 OR p_seconds IS NULL
       OR p_seconds < 1 OR coalesce(p_consumer, '') = '' THEN
        RAISE EXCEPTION 'invalid group polling arguments';
    END IF;
    SELECT g.outbox_name, g.auto_offset_reset INTO STRICT queue, reset_policy
      FROM tide.tide_consumer_groups g WHERE g.group_name = p_group;
    PERFORM pg_advisory_xact_lock(hashtextextended('pg_tide:outbox:' || queue, 0));
    PERFORM pg_advisory_xact_lock(hashtextextended('pg_tide:group:' || p_group, 0));
    DELETE FROM tide.tide_consumer_leases
     WHERE group_name = p_group AND expires_at <= clock_timestamp();
    IF EXISTS (SELECT 1 FROM tide.tide_consumer_leases WHERE group_name = p_group) THEN
        RETURN;
    END IF;
    SELECT min(committed_offset) INTO frontier FROM tide.tide_consumer_offsets
     WHERE group_name = p_group;
    IF frontier IS NULL THEN
        IF reset_policy = 'none' THEN
            RAISE EXCEPTION 'consumer group requires an initial offset';
        ELSIF reset_policy = 'latest' THEN
            SELECT coalesce(max(id), 0) INTO frontier FROM tide.tide_outbox_messages
             WHERE outbox_name = queue;
        ELSE
            frontier := 0;
        END IF;
    END IF;
    INSERT INTO tide.tide_consumer_offsets(group_name, consumer_id, committed_offset)
    VALUES (p_group, p_consumer, frontier)
    ON CONFLICT (group_name, consumer_id) DO UPDATE SET last_heartbeat = now();
    SELECT min(id), max(id) INTO first_id, last_id FROM (
        SELECT m.id FROM tide.tide_outbox_messages m
         WHERE m.outbox_name = queue AND m.id > frontier ORDER BY m.id LIMIT p_limit
    ) batch;
    IF last_id IS NULL THEN RETURN; END IF;
    INSERT INTO tide.tide_consumer_leases(group_name, consumer_id, lease_start, lease_end, expires_at)
    VALUES (p_group, p_consumer, first_id, last_id, clock_timestamp() + make_interval(secs => p_seconds));
    RETURN QUERY SELECT m.id, m.payload, m.headers, m.created_at
      FROM tide.tide_outbox_messages m
     WHERE m.outbox_name = queue AND m.id BETWEEN first_id AND last_id ORDER BY m.id;
END;
$$;

CREATE FUNCTION tide.ack_outbox_lease(p_group text, p_consumer text, p_last bigint)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, tide AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('pg_tide:group:' || p_group, 0));
    DELETE FROM tide.tide_consumer_leases
     WHERE group_name = p_group AND consumer_id = p_consumer
       AND lease_end = p_last AND expires_at > clock_timestamp();
    IF NOT FOUND THEN RAISE EXCEPTION 'missing or expired outbox lease'; END IF;
    UPDATE tide.tide_consumer_offsets
       SET committed_offset = greatest(committed_offset, p_last)
     WHERE group_name = p_group;
END;
$$;

REVOKE ALL ON FUNCTION tide.poll_outbox(text,text,integer,integer),
    tide.ack_outbox_lease(text,text,bigint) FROM PUBLIC;
DO $grants$
BEGIN
    IF to_regrole('tide_relay') IS NOT NULL THEN
        GRANT EXECUTE ON FUNCTION tide.poll_outbox(text,text,integer,integer),
            tide.ack_outbox_lease(text,text,bigint) TO tide_relay;
        GRANT INSERT, UPDATE ON tide.tide_consumer_offsets TO tide_relay;
        GRANT INSERT, DELETE ON tide.tide_consumer_leases TO tide_relay;
        GRANT SELECT, UPDATE (resolved, resolved_by, resolved_at, retry_requested_at,
            retried_at, attempt_count, last_failed_at) ON tide.relay_dlq TO tide_relay;
    END IF;
    IF to_regrole('tide_admin') IS NOT NULL THEN
        GRANT EXECUTE ON FUNCTION tide.poll_outbox(text,text,integer,integer),
            tide.ack_outbox_lease(text,text,bigint) TO tide_admin;
    END IF;
END
$grants$;

-- Configuration-table dumps must also preserve their owned sequences.
-- Register only sequences attached to durable configuration relations.
DO $sequence_dump$
DECLARE seq_oid regclass;
BEGIN
    FOR seq_oid IN
        SELECT DISTINCT s.oid::regclass
        FROM pg_catalog.pg_extension e
        JOIN pg_catalog.pg_depend d ON d.refobjid = ANY(e.extconfig)
        JOIN pg_catalog.pg_class s ON s.oid = d.objid AND s.relkind = 'S'
        WHERE e.extname = 'pg_tide'
          AND d.classid = 'pg_catalog.pg_class'::regclass
          AND d.refclassid = 'pg_catalog.pg_class'::regclass
          AND d.deptype IN ('a', 'i')
          AND d.refobjsubid > 0
          AND NOT (s.oid = ANY(e.extconfig))
    LOOP
        PERFORM pg_catalog.pg_extension_config_dump(seq_oid, '');
    END LOOP;
END
$sequence_dump$;
