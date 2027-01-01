-- Run once on the source and once after logical restore.
DO $$
DECLARE o oid; other oid; bytes bigint; result jsonb;
BEGIN
    SELECT object_oid, cc_expected.bytes INTO STRICT o, bytes FROM cc_expected WHERE kind='owned';
    SELECT object_oid INTO STRICT other FROM cc_expected WHERE kind='unrelated';
    IF octet_length(lo_get(o)) <> bytes OR lo_get(other) <> convert_to('untouched','UTF8') THEN
        RAISE EXCEPTION 'payload mismatch before reclamation';
    END IF;
    BEGIN
        PERFORM tide_claim_check_review.reclaim(0, 1, false, false);
        RAISE EXCEPTION 'unconfirmed maintenance accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        PERFORM tide_claim_check_review.reclaim(0, 101, true, false);
        RAISE EXCEPTION 'invalid batch accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    -- Rollback both deletion and registry removal, modelling an interrupted transaction.
    BEGIN
        result := tide_claim_check_review.reclaim(0, 1, false, true);
        IF (result->>'reclaimed_bytes')::bigint <> bytes THEN
            RAISE EXCEPTION 'unexpected byte count: %', result;
        END IF;
        RAISE EXCEPTION 'rollback fixture' USING ERRCODE='P0003';
    EXCEPTION WHEN SQLSTATE 'P0003' THEN NULL;
    END;
    IF octet_length(lo_get(o)) <> bytes OR NOT EXISTS (
        SELECT 1 FROM tide_claim_check_review.owned_objects WHERE object_oid=o) THEN
        RAISE EXCEPTION 'interrupted reclamation was not atomic';
    END IF;
    -- An altered marker must fail closed, then the fixture rolls it back.
    BEGIN
        EXECUTE format('COMMENT ON LARGE OBJECT %s IS %L', o, 'not-owned');
        IF (tide_claim_check_review.reclaim(0, 1, false, true)->>'mismatched')::int <> 1 THEN
            RAISE EXCEPTION 'ownership mismatch accepted';
        END IF;
        RAISE EXCEPTION 'rollback fixture' USING ERRCODE='P0003';
    EXCEPTION WHEN SQLSTATE 'P0003' THEN NULL;
    END;
    result := tide_claim_check_review.reclaim(0, 1, false, true);
    IF (result->>'reclaimed')::int <> 1 OR (result->>'reclaimed_bytes')::bigint <> bytes
       OR EXISTS (SELECT 1 FROM pg_largeobject_metadata WHERE oid=o)
       OR EXISTS (SELECT 1 FROM pg_largeobject WHERE loid=o)
       OR EXISTS (SELECT 1 FROM tide_claim_check_review.owned_objects)
       OR lo_get(other) <> convert_to('untouched','UTF8') THEN
        RAISE EXCEPTION 'incorrect final survivors or storage delta: %', result;
    END IF;
END;
$$;
