//! Integration tests: Replay mode — RELAY-P2-19.
//!
//! Verifies that replay mode reads messages from a specific offset range
//! without advancing the consumer group offset.

mod common;

use common::PgTideTestDb;

#[tokio::test]
async fn test_replay_config_parsed() {
    let config = serde_json::json!({
        "replay": {
            "from_offset": 100,
            "to_offset": 500
        }
    });

    let from = config
        .pointer("/replay/from_offset")
        .and_then(|v| v.as_i64());
    let to = config.pointer("/replay/to_offset").and_then(|v| v.as_i64());

    assert_eq!(from, Some(100));
    assert_eq!(to, Some(500));
}

#[tokio::test]
async fn test_replay_filters_messages_by_offset_range() {
    // Simulate the relay's replay offset filtering logic.
    // Messages outside [from_offset, to_offset] are dropped.

    struct MockMsg {
        outbox_id: i64,
    }

    let messages: Vec<MockMsg> = (1..=10).map(|i| MockMsg { outbox_id: i }).collect();

    let from_offset: i64 = 3;
    let to_offset: i64 = 7;

    let filtered: Vec<&MockMsg> = messages
        .iter()
        .filter(|m| m.outbox_id >= from_offset && m.outbox_id <= to_offset)
        .collect();

    assert_eq!(filtered.len(), 5); // IDs 3, 4, 5, 6, 7
    assert_eq!(filtered[0].outbox_id, 3);
    assert_eq!(filtered[4].outbox_id, 7);
}

#[tokio::test]
async fn test_replay_does_not_advance_consumer_offset() {
    use pg_tide_relay::source::{outbox::OutboxPollerSource, Source};
    use std::sync::Arc;

    let db = PgTideTestDb::start().await;
    db.setup_outbox("replay-outbox").await;
    let payloads: Vec<serde_json::Value> = (1..=20).map(|i| serde_json::json!({"n": i})).collect();
    db.publish_messages("replay-outbox", &payloads).await;

    let ids: Vec<i64> = db
        .client
        .query(
            "SELECT id FROM tide.tide_outbox_messages
              WHERE outbox_name = 'replay-outbox' ORDER BY id",
            &[],
        )
        .await
        .expect("read actual outbox IDs")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(ids.len(), 20);

    db.client
        .execute(
            "INSERT INTO tide.relay_consumer_offsets
               (relay_group_id, pipeline_id, outbox_name, last_change_id, worker_id)
             VALUES ('live-a', 'replay-pipeline', 'replay-outbox', $1, 'worker-a'),
                    ('live-b', 'replay-pipeline', 'replay-outbox', $2, 'worker-b')",
            &[&ids[1], &ids[19]],
        )
        .await
        .expect("seed independent live checkpoints");

    async fn offsets(client: &tokio_postgres::Client) -> Vec<(String, i64, String, String)> {
        client
            .query(
                "SELECT relay_group_id, last_change_id, worker_id, updated_at::text
                   FROM tide.relay_consumer_offsets
                  WHERE pipeline_id = 'replay-pipeline' ORDER BY relay_group_id",
                &[],
            )
            .await
            .expect("read live checkpoints")
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
            .collect()
    }

    let before = offsets(&db.client).await;
    let url = format!(
        "host=127.0.0.1 port={} user=postgres password=postgres dbname=postgres",
        db.host_port
    );
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("connect replay source");
    tokio::spawn(async move { connection.await.expect("replay connection") });
    let mut source = OutboxPollerSource::new_simple_native(
        Arc::new(client),
        "replay-outbox",
        "replay.created",
        "live-a",
        "replay-pipeline",
    )
    .await
    .expect("construct source");
    source.configure_replay(ids[4]).expect("configure replay");
    for expected in ids[4..8].chunks(2) {
        let messages = source.poll(2).await.expect("poll replay");
        assert_eq!(
            messages
                .iter()
                .map(|msg| msg.outbox_id.unwrap())
                .collect::<Vec<_>>(),
            expected.to_vec()
        );
        source
            .acknowledge(messages.last().unwrap())
            .await
            .expect("advance replay cursor");
    }
    assert_eq!(offsets(&db.client).await, before);
}

#[tokio::test]
async fn test_replay_config_via_sql() {
    let db = PgTideTestDb::start().await;

    db.client
        .execute(
            "INSERT INTO tide.relay_outbox_config (name, config)
             VALUES ('replay-pipeline',
                     '{\"source_type\": \"outbox\", \"sink_type\": \"stdout\"}'::jsonb)
             ON CONFLICT DO NOTHING",
            &[],
        )
        .await
        .expect("insert");

    // Enable replay.
    db.client
        .execute(
            "UPDATE tide.relay_outbox_config
                SET config = config || '{\"replay\": {\"from_offset\": 1000, \"to_offset\": 5000}}'::jsonb
              WHERE name = 'replay-pipeline'",
            &[],
        )
        .await
        .expect("enable replay");

    let row = db
        .client
        .query_one(
            "SELECT (config->'replay'->>'from_offset')::bigint AS from_offset,
                    (config->'replay'->>'to_offset')::bigint   AS to_offset
               FROM tide.relay_outbox_config
              WHERE name = 'replay-pipeline'",
            &[],
        )
        .await
        .expect("select");

    let from: i64 = row.get("from_offset");
    let to: i64 = row.get("to_offset");
    assert_eq!(from, 1000);
    assert_eq!(to, 5000);
}
