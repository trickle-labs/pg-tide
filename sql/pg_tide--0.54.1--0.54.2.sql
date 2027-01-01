-- pg_tide 0.54.1 -> 0.54.2: durable ownership for new claim-check objects.
-- No legacy adoption, unattended sweep, or per-consumer unlinking.
CREATE TABLE tide.claim_check_owned_objects (
    object_oid oid PRIMARY KEY,
    ownership_token uuid NOT NULL UNIQUE,
    payload_bytes bigint NOT NULL CHECK (payload_bytes >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON tide.claim_check_owned_objects FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('tide.claim_check_owned_objects', '');

-- Match noncanonical decimal spellings accepted by the relay, conservatively
-- including any textual or numeric reference with the matching magnitude.
CREATE INDEX claim_check_ref_idx
ON tide.tide_outbox_messages ((ltrim(payload->>'oid', '+0')))
WHERE payload->>'_cc' = 'true';

CREATE OR REPLACE FUNCTION tide.outbox_publish_large(
    p_name text, p_payload jsonb, p_dedup_key text DEFAULT '',
    p_threshold_bytes integer DEFAULT 65536
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, tide
AS $$
DECLARE
    bytes bytea;
    object_id oid;
    token uuid;
BEGIN
    IF p_name IS NULL OR p_name !~ '^[a-zA-Z0-9_-]+$'
       OR p_payload IS NULL OR p_threshold_bytes IS NULL OR p_threshold_bytes < 0 THEN
        RAISE EXCEPTION 'invalid large publish arguments' USING ERRCODE = '22023';
    END IF;
    IF pg_column_size(p_payload) <= p_threshold_bytes THEN
        PERFORM tide.outbox_publish(p_name, p_payload, '{}'::jsonb);
        RETURN;
    END IF;
    bytes := convert_to(p_payload::text, 'UTF8');
    object_id := lo_from_bytea(0, bytes);
    token := gen_random_uuid();
    -- Marker guards against OID reuse; no ownership is inferred from a row.
    EXECUTE format('COMMENT ON LARGE OBJECT %s IS %L', object_id, 'pg_tide:' || token::text);
    EXECUTE format('GRANT SELECT ON LARGE OBJECT %s TO pg_read_all_data', object_id);
    PERFORM tide.outbox_publish(p_name, jsonb_build_object(
        '_cc', true, 'oid', object_id::text, 'size', pg_column_size(p_payload),
        'dedup_key', p_dedup_key), '{}'::jsonb);
    INSERT INTO tide.claim_check_owned_objects(object_oid, ownership_token, payload_bytes)
    VALUES (object_id, token, octet_length(bytes));
END;
$$;

-- Invoker rights, restricted to the registry owner. Caller must stop all
-- publishers, relays, replay, and external LO users before destructive execution.
-- Fail fast on conflicting relation locks; a table lock alone is not a relay fence.
CREATE FUNCTION tide.claim_check_reclaim(
    p_after oid DEFAULT 0, p_limit integer DEFAULT 100,
    p_dry_run boolean DEFAULT true, p_quiesced boolean DEFAULT false
) RETURNS jsonb
LANGUAGE plpgsql SET search_path = pg_catalog, tide
AS $$
DECLARE
    item record;
    examined integer := 0;
    referenced integer := 0;
    missing integer := 0;
    mismatched integer := 0;
    eligible integer := 0;
    reclaimed integer := 0;
    reclaimed_bytes bigint := 0;
    next_oid oid := p_after;
    owner_id oid;
BEGIN
    IF current_user <> pg_get_userbyid((SELECT relowner FROM pg_class
        WHERE oid = 'tide.claim_check_owned_objects'::regclass)) THEN
        RAISE EXCEPTION 'claim-check maintenance requires the registry owner'
            USING ERRCODE = '42501';
    END IF;
    IF p_after IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100
       OR p_dry_run IS NULL OR p_quiesced IS NULL
       OR (NOT p_dry_run AND NOT p_quiesced) THEN
        RAISE EXCEPTION 'invalid reclamation arguments or maintenance not confirmed'
          USING ERRCODE = '22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'reclamation requires read committed isolation'
          USING ERRCODE = '25001';
    END IF;
    LOCK TABLE tide.tide_outbox_messages IN ACCESS EXCLUSIVE MODE NOWAIT;
    LOCK TABLE tide.claim_check_owned_objects IN SHARE ROW EXCLUSIVE MODE NOWAIT;
    FOR item IN
        SELECT * FROM tide.claim_check_owned_objects
        WHERE object_oid > p_after ORDER BY object_oid LIMIT p_limit
    LOOP
        examined := examined + 1;
        next_oid := item.object_oid;
        IF EXISTS (
            SELECT 1 FROM tide.tide_outbox_messages
            WHERE payload->>'_cc' = 'true'
              AND ltrim(payload->>'oid', '+0') = item.object_oid::text
        ) THEN
            referenced := referenced + 1;
            CONTINUE;
        END IF;
        SELECT lomowner INTO owner_id FROM pg_largeobject_metadata WHERE oid = item.object_oid;
        IF NOT FOUND THEN
            missing := missing + 1;
            CONTINUE;
        END IF;
        IF owner_id IS DISTINCT FROM (SELECT oid FROM pg_roles WHERE rolname = current_user)
           OR obj_description(item.object_oid, 'pg_largeobject')
               IS DISTINCT FROM 'pg_tide:' || item.ownership_token::text THEN
            mismatched := mismatched + 1;
            CONTINUE;
        END IF;
        eligible := eligible + 1;
        IF NOT p_dry_run THEN
            IF lo_unlink(item.object_oid) <> 1 THEN
                RAISE EXCEPTION 'large-object reclamation failed';
            END IF;
            DELETE FROM tide.claim_check_owned_objects WHERE object_oid = item.object_oid;
            reclaimed := reclaimed + 1;
            reclaimed_bytes := reclaimed_bytes + item.payload_bytes;
        END IF;
    END LOOP;
    RETURN jsonb_build_object('examined', examined, 'referenced', referenced,
        'missing', missing, 'mismatched', mismatched, 'eligible', eligible,
        'reclaimed', reclaimed, 'reclaimed_bytes', reclaimed_bytes, 'next_oid', next_oid);
END;
$$;
REVOKE ALL ON FUNCTION tide.claim_check_reclaim(oid,integer,boolean,boolean) FROM PUBLIC;
