-- Run against the installed extension after the review candidate is loaded.
SELECT tide.outbox_create_if_not_exists('cc-review', 24, 10000, 'none');
SELECT tide.create_consumer_group('cc-first', 'cc-review', 'earliest', false);
SELECT tide.create_consumer_group('cc-second', 'cc-review', 'earliest', false);
CREATE TABLE cc_expected (kind text PRIMARY KEY, object_oid oid NOT NULL, bytes bigint NOT NULL);
INSERT INTO cc_expected VALUES ('unrelated', lo_from_bytea(0, convert_to('untouched', 'UTF8')), 9);
SELECT tide.outbox_publish_large('cc-review', '{"small":true}', '', 65536);
SELECT tide.outbox_publish_large('cc-review', jsonb_build_object('data', repeat('x', 12000)), '', 0);
INSERT INTO cc_expected
SELECT 'owned', object_oid, payload_bytes FROM tide_claim_check_review.owned_objects;
DO $$
DECLARE id bigint; o oid; result jsonb; objects_before bigint;
BEGIN
    SELECT object_oid INTO STRICT o FROM cc_expected WHERE kind = 'owned';
    SELECT m.id INTO STRICT id FROM tide.tide_outbox_messages m WHERE m.payload->>'oid' = o::text;
    IF (SELECT count(*) FROM tide_claim_check_review.owned_objects) <> 1
       OR (convert_from(lo_get(o), 'UTF8')::jsonb)->>'data' <> repeat('x', 12000) THEN
        RAISE EXCEPTION 'publish or ownership registration incorrect';
    END IF;
    SELECT count(*) INTO objects_before FROM pg_largeobject_metadata;
    -- A failed publish must roll back the allocation and registry together.
    BEGIN
        PERFORM tide.outbox_publish_large('missing-outbox', '{"bad":true}', '', 0);
        RAISE EXCEPTION 'unexpected publish success' USING ERRCODE = 'P0002';
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE = 'P0002' THEN RAISE; END IF;
    END;
    IF (SELECT count(*) FROM tide_claim_check_review.owned_objects) <> 1
       OR (SELECT count(*) FROM pg_largeobject_metadata) <> objects_before THEN
        RAISE EXCEPTION 'failed publish leaked an object or ownership record';
    END IF;
    UPDATE tide.tide_outbox_messages SET created_at = now() - interval '2 days'
      WHERE outbox_name = 'cc-review';
    PERFORM tide.commit_offset('cc-first', 'first-worker', id);
    PERFORM tide.commit_offset('cc-second', 'second-worker', 0);
    PERFORM tide.outbox_sweep('cc-review', 100, false);
    IF NOT EXISTS (SELECT 1 FROM tide.tide_outbox_messages WHERE payload->>'oid'=o::text)
       OR (tide_claim_check_review.reclaim()->>'referenced')::int <> 1 THEN
        RAISE EXCEPTION 'slower participant did not preserve ownership';
    END IF;
    -- Even after both groups acknowledge, the retained row is the boundary.
    PERFORM tide.commit_offset('cc-second', 'second-worker', id);
    IF (tide_claim_check_review.reclaim()->>'referenced')::int <> 1 THEN
        RAISE EXCEPTION 'acknowledgement was treated as reclamation';
    END IF;
    PERFORM tide.outbox_sweep('cc-review', 100, false);
    IF EXISTS (SELECT 1 FROM tide.tide_outbox_messages WHERE outbox_name='cc-review') THEN
        RAISE EXCEPTION 'safe row retention did not finish';
    END IF;
    result := tide_claim_check_review.reclaim();
    IF (result->>'eligible')::int <> 1 OR (result->>'reclaimed')::int <> 0 THEN
        RAISE EXCEPTION 'dry run changed storage or missed ownership: %', result;
    END IF;
END;
$$;
-- A retained cross-outbox alias, including a noncanonical spelling, blocks deletion.
SELECT tide.outbox_create_if_not_exists('cc-alias', 24, 10000, 'none');
SELECT tide.outbox_publish('cc-alias', jsonb_build_object('_cc', true, 'oid', '+00' || object_oid::text), '{}'::jsonb)
FROM cc_expected WHERE kind='owned';
DO $$
BEGIN
    IF (tide_claim_check_review.reclaim()->>'referenced')::int <> 1 THEN
        RAISE EXCEPTION 'cross-outbox reference was lost';
    END IF;
END;
$$;
DELETE FROM tide.tide_outbox_messages WHERE outbox_name='cc-alias';
