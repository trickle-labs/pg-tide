//! Authoritative public-API end-to-end test: native outbox → real relay
//! coordinator → NATS JetStream (v0.40.0, ADR-011, Workstream G).
//!
//! This is the release proof for "One Real Pipeline". It uses:
//!   * a real packaged `pg_tide` extension (`CREATE EXTENSION pg_tide`),
//!   * only public SQL functions (`outbox_create_if_not_exists`,
//!     `relay_set_outbox_v2`, `outbox_publish`),
//!   * the compiled `pg-tide` process,
//!   * NATS with JetStream enabled.
//!
//! No test-only table, direct relay-catalog insert, direct outbox-message
//! insert, or simulated sink publish is used to prove delivery.
//!
//! # Running
//!
//! The extension cannot be installed from an integration test. Point the test
//! at a PostgreSQL 18 server that already has `pg_tide` available (built with
//! `cargo pgrx install`) via the `PG_TIDE_E2E_DATABASE_URL` environment
//! variable, e.g.:
//!
//! ```bash
//! PG_TIDE_E2E_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/postgres' \
//!   cargo test --package pg-tide-relay --test public_api_outbox_to_nats_e2e -- --nocapture
//! ```
//!
//! The tests are ignored by the broad integration suite and must be run with
//! `PG_TIDE_E2E_DATABASE_URL` by the dedicated CI job. NATS is provided by
//! testcontainers with JetStream (`-js`) enabled.

#![allow(clippy::needless_range_loop)]

mod common;

use common::process::{relay_binary, RelayProcess};
use std::time::Duration;

use futures_util::StreamExt;
use tokio_postgres::NoTls;

const E2E_ENV: &str = "PG_TIDE_E2E_DATABASE_URL";
const STREAM: &str = "orders";
const SUBJECT: &str = "orders.created";

async fn connect(url: &str) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(url, NoTls)
        .await
        .expect("connect postgres");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

async fn connect_nats_with_retry(url: &str) -> async_nats::Client {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        match async_nats::connect(url).await {
            Ok(client) => return client,
            Err(error) if tokio::time::Instant::now() >= deadline => {
                panic!("connect nats after readiness retries: {error}")
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

async fn wait_for_offset(client: &tokio_postgres::Client, minimum: i64) -> i64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(row) = client
            .query_opt(
                "SELECT last_change_id FROM tide.relay_consumer_offsets \
                 WHERE relay_group_id = 'e2e-a' AND pipeline_id = 'orders-nats' \
                   AND outbox_name = 'orders'",
                &[],
            )
            .await
            .expect("offset query")
        {
            let offset: i64 = row.get(0);
            if offset >= minimum {
                return offset;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("offset did not reach {minimum}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Publish one business event in a single transaction: an application write
/// plus `tide.outbox_publish()`, both committed atomically.
async fn publish_business_event(url: &str, order_id: &str, event_type: &str) {
    let mut client = connect(url).await;
    let tx = client.transaction().await.expect("begin tx");
    tx.execute(
        "SELECT tide.outbox_publish($1, $2::jsonb, $3::jsonb)",
        &[
            &"orders",
            &serde_json::json!({"order_id": order_id, "amount": 100}),
            &serde_json::json!({"event_type": event_type}),
        ],
    )
    .await
    .expect("outbox_publish");
    tx.commit().await.expect("commit");
}

/// Receive up to `n` messages from the JetStream stream within `timeout`.
async fn receive(
    js: &async_nats::jetstream::Context,
    consumer_name: &str,
    n: usize,
    timeout: Duration,
) -> Vec<async_nats::jetstream::Message> {
    let stream = js.get_stream(STREAM).await.expect("get stream");
    let consumer = stream
        .get_or_create_consumer(
            consumer_name,
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some(consumer_name.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("create consumer");

    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while out.len() < n && tokio::time::Instant::now() < deadline {
        let mut batch = match consumer
            .fetch()
            .max_messages(n - out.len())
            .expires(Duration::from_millis(500))
            .messages()
            .await
        {
            Ok(b) => b,
            Err(_) => continue,
        };
        while let Some(Ok(msg)) = batch.next().await {
            let _ = msg.ack().await;
            out.push(msg);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an installed pg_tide extension and PG_TIDE_E2E_DATABASE_URL"]
async fn public_api_outbox_to_nats_e2e() {
    let admin_url = std::env::var(E2E_ENV).expect("PG_TIDE_E2E_DATABASE_URL must be set");

    // ── NATS JetStream via testcontainers ────────────────────────────────
    use testcontainers::runners::AsyncRunner;
    use testcontainers::ImageExt;
    let nats = testcontainers::GenericImage::new("nats", "2.11.0")
        .with_exposed_port(testcontainers::core::ContainerPort::Tcp(4222))
        .with_cmd(["-js"])
        .start()
        .await
        .expect("start NATS with JetStream");
    let nats_port = nats.get_host_port_ipv4(4222).await.expect("nats port");
    let nats_url = format!("nats://127.0.0.1:{nats_port}");

    let nats_client = connect_nats_with_retry(&nats_url).await;
    let js = async_nats::jetstream::new(nats_client);
    // Deterministic, generous dedup window so the coordinator-B replay below is
    // deduplicated within the test lifetime.
    js.create_stream(async_nats::jetstream::stream::Config {
        name: STREAM.to_string(),
        subjects: vec!["orders.>".to_string()],
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .expect("create JetStream stream");

    // ── Clean extension state + public setup ─────────────────────────────
    let client = connect(&admin_url).await;
    client
        .batch_execute("DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;")
        .await
        .expect("CREATE EXTENSION pg_tide");

    client
        .execute(
            "SELECT tide.outbox_create_if_not_exists('orders', 24, 10000, 'none')",
            &[],
        )
        .await
        .expect("outbox_create_if_not_exists");

    let pipeline_cfg = serde_json::json!({
        "name": "orders-nats",
        "outbox": "orders",
        "sink_type": "nats",
        "config": { "url": nats_url, "allow_insecure": true, "subject": SUBJECT },
        "batch_size": 50
    });
    client
        .execute(
            "SELECT tide.relay_set_outbox_v2($1::jsonb)",
            &[&pipeline_cfg],
        )
        .await
        .expect("relay_set_outbox_v2");

    // ── Coordinator A ─────────────────────────────────────────────────────
    let coord_a = RelayProcess::start(&admin_url, "e2e-a");
    tokio::time::sleep(Duration::from_millis(1_000)).await;

    // ── Transaction visibility: uncommitted publish is invisible ─────────
    {
        let mut writer = connect(&admin_url).await;
        let tx = writer.transaction().await.expect("begin T1");
        tx.execute(
            "SELECT tide.outbox_publish('orders', $1::jsonb, $2::jsonb)",
            &[
                &serde_json::json!({"order_id": "A-1", "amount": 1}),
                &serde_json::json!({"event_type": "order.created"}),
            ],
        )
        .await
        .expect("publish in T1");

        // Second connection must not see the uncommitted row.
        let count: i64 = client
            .query_one(
                "SELECT COUNT(*)::bigint FROM tide.tide_outbox_messages WHERE outbox_name = 'orders'",
                &[],
            )
            .await
            .expect("visibility count")
            .get(0);
        assert_eq!(
            count, 0,
            "uncommitted outbox row must be invisible to the relay"
        );

        tx.commit().await.expect("commit T1");
    }

    // ── Receive first event from NATS ─────────────────────────────────────
    let msgs = receive(&js, "e2e-consumer", 1, Duration::from_secs(15)).await;
    assert_eq!(
        msgs.len(),
        1,
        "expected the first order event via JetStream"
    );
    let first = &msgs[0];
    let body: serde_json::Value =
        serde_json::from_slice(&first.payload).expect("decode relay message");
    assert_eq!(body["payload"]["order_id"].as_str(), Some("A-1"));
    assert_eq!(body["outbox_name"].as_str(), Some("orders"));
    assert_eq!(
        body["headers"]["event_type"].as_str(),
        Some("order.created"),
        "headers must survive native delivery"
    );
    let source_id = body["outbox_id"].as_i64().expect("outbox_id present");
    let msg_id = first
        .headers
        .as_ref()
        .and_then(|h| h.get("Nats-Msg-Id"))
        .map(|v| v.to_string())
        .expect("Nats-Msg-Id header present");
    assert_eq!(msg_id, format!("outbox_orders:{source_id}:0"));

    // ── Offset keyed by (relay group, pipeline, outbox) ──────────────────
    let offset = wait_for_offset(&client, source_id).await;
    assert!(offset >= source_id, "offset must cover the delivered event");

    // ── Stop A, publish while stopped, restart A ─────────────────────────
    coord_a.stop().await;
    publish_business_event(&admin_url, "A-2", "order.created").await;

    let coord_a2 = RelayProcess::start(&admin_url, "e2e-a");
    tokio::time::sleep(Duration::from_millis(800)).await;

    let msgs2 = receive(&js, "e2e-consumer", 1, Duration::from_secs(15)).await;
    assert!(
        !msgs2.is_empty(),
        "second event must arrive after coordinator restart (no committed event lost)"
    );
    let body2: serde_json::Value =
        serde_json::from_slice(&msgs2[0].payload).expect("decode second message");
    assert_eq!(body2["payload"]["order_id"].as_str(), Some("A-2"));
    let offset2 = wait_for_offset(&client, offset + 1).await;
    assert!(offset2 > offset, "offset must advance for the second event");

    // ── Coordinator B replays from offset 0; JetStream dedup by Nats-Msg-Id ─
    coord_a2.stop().await;
    let coord_b = RelayProcess::start(&admin_url, "e2e-b");
    tokio::time::sleep(Duration::from_millis(1_000)).await;

    // Give B time to re-publish the same rows with identical Nats-Msg-Ids.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let info = js
        .get_stream(STREAM)
        .await
        .expect("get stream")
        .info()
        .await
        .expect("stream info")
        .state
        .messages;
    // The stream deduplicates by the stable Nats-Msg-Id, so replaying the same
    // two rows must not grow the stored message count beyond the two originals.
    assert!(
        info <= 2,
        "JetStream must deduplicate the stable Nats-Msg-Id on replay (stored messages: {info})"
    );

    coord_b.stop().await;
}

/// G.4 negative companion: a pipeline bound to `orders` must ignore rows from
/// another outbox (`payments`), and its offset may cross global-ID gaps left by
/// the interleaved `payments` rows without treating them as missing events.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an installed pg_tide extension and PG_TIDE_E2E_DATABASE_URL"]
async fn public_api_orders_only_ignores_other_outbox() {
    let admin_url = std::env::var(E2E_ENV).expect("PG_TIDE_E2E_DATABASE_URL must be set");

    use testcontainers::runners::AsyncRunner;
    use testcontainers::ImageExt;
    let nats = testcontainers::GenericImage::new("nats", "2.11.0")
        .with_exposed_port(testcontainers::core::ContainerPort::Tcp(4222))
        .with_cmd(["-js"])
        .start()
        .await
        .expect("start NATS with JetStream");
    let nats_port = nats.get_host_port_ipv4(4222).await.expect("nats port");
    let nats_url = format!("nats://127.0.0.1:{nats_port}");
    let js = async_nats::jetstream::new(connect_nats_with_retry(&nats_url).await);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: STREAM.to_string(),
        subjects: vec!["orders.>".to_string()],
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .expect("create stream");

    let client = connect(&admin_url).await;
    client
        .batch_execute("DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;")
        .await
        .expect("CREATE EXTENSION");
    client
        .execute(
            "SELECT tide.outbox_create_if_not_exists('orders', 24, 10000, 'none')",
            &[],
        )
        .await
        .expect("create orders");
    client
        .execute(
            "SELECT tide.outbox_create_if_not_exists('payments', 24, 10000, 'none')",
            &[],
        )
        .await
        .expect("create payments");
    let cfg = serde_json::json!({
        "name": "orders-nats",
        "outbox": "orders",
        "sink_type": "nats",
        "config": { "url": nats_url, "allow_insecure": true, "subject": SUBJECT },
        "batch_size": 50
    });
    client
        .execute("SELECT tide.relay_set_outbox_v2($1::jsonb)", &[&cfg])
        .await
        .expect("relay_set_outbox_v2");

    let coord = RelayProcess::start(&admin_url, "e2e-gap");
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Interleave publishes to both outboxes; only `orders` has a pipeline.
    for i in 0..3 {
        publish_business_event(&admin_url, &format!("O-{i}"), "order.created").await;
        // payments rows consume global IDs but have no relay pipeline.
        let payments = connect(&admin_url).await;
        payments
            .execute(
                "SELECT tide.outbox_publish('payments', $1::jsonb, '{}'::jsonb)",
                &[&serde_json::json!({"pay": i})],
            )
            .await
            .expect("publish payments");
    }

    let msgs = receive(&js, "gap-consumer", 3, Duration::from_secs(15)).await;
    assert_eq!(msgs.len(), 3, "exactly the three orders events must arrive");
    for m in &msgs {
        let body: serde_json::Value = serde_json::from_slice(&m.payload).expect("decode");
        assert_eq!(
            body["outbox_name"].as_str(),
            Some("orders"),
            "only orders rows may reach the stream"
        );
    }

    // The stream must hold exactly the three orders messages — no payments.
    let stored = js
        .get_stream(STREAM)
        .await
        .expect("stream")
        .info()
        .await
        .expect("info")
        .state
        .messages;
    assert_eq!(stored, 3, "stream must contain only the 3 orders events");

    coord.stop().await;
}

#[cfg(feature = "test-failpoints")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the disposable public API database and a failpoint-enabled binary"]
async fn crash_windows_with_real_jetstream() {
    use pg_tide_relay::delivery_model::{transition, DeliveryEvent, DeliveryFacts};

    let admin_url = std::env::var(E2E_ENV).expect("PG_TIDE_E2E_DATABASE_URL must be set");

    // ── NATS JetStream via testcontainers ────────────────────────────────
    use testcontainers::runners::AsyncRunner;
    use testcontainers::ImageExt;
    let nats = testcontainers::GenericImage::new("nats", "2.11.0")
        .with_exposed_port(testcontainers::core::ContainerPort::Tcp(4222))
        .with_cmd(["-js"])
        .start()
        .await
        .expect("start NATS with JetStream");
    let nats_port = nats.get_host_port_ipv4(4222).await.expect("nats port");
    let nats_url = format!("nats://127.0.0.1:{nats_port}");

    let nats_client = connect_nats_with_retry(&nats_url).await;
    let js = async_nats::jetstream::new(nats_client);
    // Deterministic, generous dedup window so the coordinator-B replay below is
    // deduplicated within the test lifetime.
    js.create_stream(async_nats::jetstream::stream::Config {
        name: STREAM.to_string(),
        subjects: vec!["orders.>".to_string()],
        max_message_size: 2048,
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .expect("create JetStream stream");

    // ── Clean extension state + public setup ─────────────────────────────
    let client = connect(&admin_url).await;
    client
        .batch_execute("DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;")
        .await
        .expect("CREATE EXTENSION pg_tide");

    client
        .execute(
            "SELECT tide.outbox_create_if_not_exists('orders', 24, 10000, 'none')",
            &[],
        )
        .await
        .expect("outbox_create_if_not_exists");

    let pipeline_cfg = serde_json::json!({
        "name": "orders-nats",
        "outbox": "orders",
        "sink_type": "nats",
        "config": { "url": nats_url, "allow_insecure": true, "subject": SUBJECT },
        "dlq": {"enabled": true, "max_retries": 0},
        "batch_size": 50
    });
    client
        .execute(
            "SELECT tide.relay_set_outbox_v2($1::jsonb)",
            &[&pipeline_cfg],
        )
        .await
        .expect("relay_set_outbox_v2");

    let markers = tempfile::tempdir().unwrap();
    let mut previous = 0_i64;
    let mut delivered = 0_u64;
    for (point, committed) in [
        ("after_poll_before_encode", false),
        ("after_encode_before_publish", false),
        ("after_sink_ack", false),
        ("before_checkpoint_commit", false),
        ("after_offset_db_commit_before_cleanup", true),
        ("after_checkpoint_commit", true),
    ] {
        let first_label = format!("{point}-first");
        publish_business_event(&admin_url, &first_label, "order.created").await;
        let first_id: i64 = client
            .query_one("SELECT max(id) FROM tide.tide_outbox_messages", &[])
            .await
            .unwrap()
            .get(0);
        publish_business_event(&admin_url, point, "order.created").await;
        let id: i64 = client
            .query_one("SELECT max(id) FROM tide.tide_outbox_messages", &[])
            .await
            .unwrap()
            .get(0);
        let ready = markers.path().join(point);
        let worker = RelayProcess::start_with_hook(&admin_url, "e2e-a", Some((point, &ready)));
        tokio::time::timeout(Duration::from_secs(30), async {
            while std::fs::read_to_string(&ready).unwrap_or_default().trim() != point {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("worker never reached {point}"));
        worker.stop().await;
        let offset: i64 = client
            .query_one(
                "SELECT coalesce(max(last_change_id), 0) FROM tide.relay_consumer_offsets
                 WHERE relay_group_id='e2e-a' AND pipeline_id='orders-nats' AND outbox_name='orders'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        let mut model = DeliveryFacts::polled(id as u64);
        if point != "after_poll_before_encode" {
            model = transition(model, DeliveryEvent::Encoded).unwrap();
        }
        if !matches!(
            point,
            "after_poll_before_encode" | "after_encode_before_publish"
        ) {
            model = transition(model, DeliveryEvent::PublishStarted).unwrap();
            model = transition(model, DeliveryEvent::SinkAccepted).unwrap();
            model = transition(
                model,
                DeliveryEvent::SinkAcknowledged {
                    frontier: id as u64,
                },
            )
            .unwrap();
        }
        if committed {
            model = transition(model, DeliveryEvent::CheckpointCommitted).unwrap();
        }
        let expected_offset = if model.source_visible { previous } else { id };
        assert_eq!(offset, expected_offset, "{point}: checkpoint versus model");
        let expected_stored = delivered
            + if model.sink_acknowledged_frontier.is_some() {
                2
            } else {
                0
            };
        let mut stream = js.get_stream(STREAM).await.unwrap();
        assert_eq!(
            stream.info().await.unwrap().state.messages,
            expected_stored,
            "{point}: sink state versus model"
        );
        let restarted = RelayProcess::start(&admin_url, "e2e-a");
        assert_eq!(wait_for_offset(&client, id).await, id);
        let events = receive(&js, "crash-observer", 2, Duration::from_secs(15)).await;
        assert_eq!(events.len(), 2, "{point}");
        for (message, expected_id, label) in [
            (&events[0], first_id, first_label.as_str()),
            (&events[1], id, point),
        ] {
            let event: serde_json::Value = serde_json::from_slice(&message.payload).unwrap();
            assert_eq!(event["payload"]["order_id"], label);
            assert_eq!(event["dedup_key"], format!("outbox_orders:{expected_id}:0"));
        }
        delivered += 2;
        let mut stream = js.get_stream(STREAM).await.unwrap();
        let stored = stream.info().await.unwrap().state.messages;
        assert_eq!(stored, delivered, "{point}: exact stored count");
        restarted.stop().await;
        previous = id;
    }

    let ready = markers.path().join("during_replay");
    let resume = markers.path().join("resume");
    let bound = previous.to_string();
    let start_replay = || {
        tokio::process::Command::new(relay_binary())
            .args([
                "--postgres-url",
                &admin_url,
                "--relay-group-id",
                "e2e-a",
                "replay",
                "execute",
                "--pipeline",
                "orders-nats",
                "--from-id",
                &bound,
                "--to-id",
                &bound,
                "--batch-size",
                "1",
            ])
            .env("PG_TIDE_FAILPOINT", "during_replay")
            .env("PG_TIDE_FAILPOINT_READY", &ready)
            .env("PG_TIDE_FAILPOINT_CONTINUE", &resume)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let mut interrupted = start_replay();
    tokio::time::timeout(Duration::from_secs(30), async {
        while std::fs::read_to_string(&ready).unwrap_or_default().trim() != "during_replay" {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("interrupted replay did not reach the barrier");
    interrupted.kill().await.expect("kill replay");
    assert!(!interrupted.wait().await.unwrap().success());
    assert_eq!(wait_for_offset(&client, previous).await, previous);
    let mut stream = js.get_stream(STREAM).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, delivered);
    std::fs::remove_file(&ready).unwrap();

    let mut replay = start_replay();
    tokio::time::timeout(Duration::from_secs(30), async {
        while std::fs::read_to_string(&ready).unwrap_or_default().trim() != "during_replay" {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("replay did not reach the barrier");
    let live = RelayProcess::start(&admin_url, "e2e-a");
    publish_business_event(&admin_url, "live", "order.created").await;
    let advanced = wait_for_offset(&client, previous + 1).await;
    std::fs::write(&resume, b"go").unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(30), replay.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
    live.stop().await;
    let final_offset: i64 = client
        .query_one(
            "SELECT last_change_id FROM tide.relay_consumer_offsets
             WHERE relay_group_id='e2e-a' AND pipeline_id='orders-nats' AND outbox_name='orders'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(final_offset, advanced);
    let observed = receive(&js, "crash-observer", 1, Duration::from_secs(15)).await;
    assert_eq!(observed.len(), 1);
    let event: serde_json::Value = serde_json::from_slice(&observed[0].payload).unwrap();
    assert_eq!(event["payload"]["order_id"], "live");
    assert_eq!(event["dedup_key"], format!("outbox_orders:{advanced}:0"));
    delivered += 1;
    let mut stream = js.get_stream(STREAM).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, delivered);
    previous = advanced;

    async fn barrier(path: &std::path::Path, name: &str) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while std::fs::read_to_string(path).unwrap_or_default().trim() != name {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing marker for {name}"));
    }

    async fn durable_state(client: &tokio_postgres::Client, id: i64) -> (i64, i64) {
        let row = client
            .query_one(
                "SELECT last_change_id, (SELECT count(*) FROM tide.relay_dlq
                    WHERE pipeline_name='orders-nats' AND dedup_key=$1)
                 FROM tide.relay_consumer_offsets
                 WHERE relay_group_id='e2e-a' AND pipeline_id='orders-nats' AND outbox_name='orders'",
                &[&format!("outbox_orders:{id}:0")],
            )
            .await
            .unwrap();
        (row.get(0), row.get(1))
    }

    for (point, count) in [("during_dlq_write", 0), ("after_dlq_commit", 1)] {
        // Fits the outbox but exceeds this stream's 2 KiB limit.
        publish_business_event(&admin_url, &"x".repeat(4096), "order.created").await;
        let id: i64 = client
            .query_one("SELECT max(id) FROM tide.tide_outbox_messages", &[])
            .await
            .unwrap()
            .get(0);
        let marker = markers.path().join(point);
        let worker = RelayProcess::start_with_hook(&admin_url, "e2e-a", Some((point, &marker)));
        barrier(&marker, point).await;
        assert_eq!(durable_state(&client, id).await, (previous, count));
        worker.stop().await;
        assert_eq!(durable_state(&client, id).await, (previous, count));
        let restarted = RelayProcess::start(&admin_url, "e2e-a");
        assert_eq!(wait_for_offset(&client, id).await, id);
        assert_eq!(durable_state(&client, id).await, (id, 1));
        restarted.stop().await;
        previous = id;
    }

    for point in ["ownership_connection_lost", "during_shutdown"] {
        let marker = markers.path().join(point);
        let tagged = format!(
            "{admin_url}{}application_name=crash_{point}",
            if admin_url.contains('?') { '&' } else { '?' }
        );
        publish_business_event(&admin_url, point, "order.created").await;
        let worker = RelayProcess::start_with_hook(&tagged, "e2e-a", Some((point, &marker)));
        let committed = wait_for_offset(&client, previous + 1).await;
        if point == "ownership_connection_lost" {
            // Only the disposable worker's advisory-lock session in this database.
            let terminated: bool = client
                .query_one(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE datname=current_database() AND application_name=$1
                 AND pid IN (SELECT pid FROM pg_locks WHERE locktype='advisory'
                             AND granted AND classid=hashtext('e2e-a')::oid AND objsubid=2)",
                    &[&format!("crash_{point}")],
                )
                .await
                .unwrap()
                .get(0);
            assert!(terminated);
        } else {
            worker.request_shutdown();
        }
        barrier(&marker, point).await;
        worker.stop().await;
        assert_eq!(durable_state(&client, committed).await, (committed, 0));
        publish_business_event(&admin_url, "handoff", "order.created").await;
        let next = RelayProcess::start(&admin_url, "e2e-a");
        previous = wait_for_offset(&client, committed + 1).await;
        let events = receive(&js, "crash-observer", 2, Duration::from_secs(15)).await;
        assert_eq!(events.len(), 2);
        for (message, id, expected) in [
            (&events[0], committed, point),
            (&events[1], previous, "handoff"),
        ] {
            let event: serde_json::Value = serde_json::from_slice(&message.payload).unwrap();
            assert_eq!(event["payload"]["order_id"], expected);
            assert_eq!(event["dedup_key"], format!("outbox_orders:{id}:0"));
        }
        delivered += 2;
        next.stop().await;
    }

    // One real sink acknowledgement followed by a stream rejection in the
    // same polled batch. The current settlement model writes the whole batch
    // to DLQ, then advances the checkpoint. The accepted event must retain
    // its original identity across a crash/retry.
    publish_business_event(&admin_url, "partial-accepted", "order.created").await;
    let good_id: i64 = client
        .query_one("SELECT max(id) FROM tide.tide_outbox_messages", &[])
        .await
        .unwrap()
        .get(0);
    publish_business_event(&admin_url, &"x".repeat(4096), "order.created").await;
    let bad_id: i64 = client
        .query_one("SELECT max(id) FROM tide.tide_outbox_messages", &[])
        .await
        .unwrap()
        .get(0);
    let aged = client
        .execute(
            "UPDATE tide.tide_outbox_messages SET created_at = now() - interval '2 days'
              WHERE outbox_name = 'orders' AND id IN ($1, $2)",
            &[&good_id, &bad_id],
        )
        .await
        .unwrap();
    assert_eq!(aged, 2);
    let marker = markers.path().join("partial-dlq-commit");
    let worker =
        RelayProcess::start_with_hook(&admin_url, "e2e-a", Some(("after_dlq_commit", &marker)));
    barrier(&marker, "after_dlq_commit").await;
    worker.stop().await;
    assert_eq!(durable_state(&client, good_id).await, (previous, 1));
    assert_eq!(durable_state(&client, bad_id).await, (previous, 1));
    let mut stream = js.get_stream(STREAM).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, delivered + 1);

    async fn remaining(client: &tokio_postgres::Client, first: i64, last: i64) -> i64 {
        client
            .query_one(
                "SELECT count(*) FROM tide.tide_outbox_messages
                  WHERE outbox_name = 'orders' AND id IN ($1, $2)",
                &[&first, &last],
            )
            .await
            .unwrap()
            .get(0)
    }
    client
        .query_one("SELECT tide.outbox_sweep('orders', 2, false)", &[])
        .await
        .expect("sweep before checkpoint commit");
    assert_eq!(remaining(&client, good_id, bad_id).await, 2);

    let worker = RelayProcess::start(&admin_url, "e2e-a");
    assert_eq!(wait_for_offset(&client, bad_id).await, bad_id);
    worker.stop().await;
    assert_eq!(durable_state(&client, good_id).await, (bad_id, 1));
    assert_eq!(durable_state(&client, bad_id).await, (bad_id, 1));
    delivered += 1;
    let observed = receive(&js, "crash-observer", 1, Duration::from_secs(15)).await;
    assert_eq!(observed.len(), 1);
    let event: serde_json::Value = serde_json::from_slice(&observed[0].payload).unwrap();
    assert_eq!(event["payload"]["order_id"], "partial-accepted");
    assert_eq!(event["dedup_key"], format!("outbox_orders:{good_id}:0"));
    let mut stream = js.get_stream(STREAM).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, delivered);
    client
        .query_one("SELECT tide.outbox_sweep('orders', 2, false)", &[])
        .await
        .expect("sweep after checkpoint commit");
    assert_eq!(remaining(&client, good_id, bad_id).await, 0);

    // A claim-check object is shared by the retained event, not owned by the
    // worker acknowledging it. Test an installed-extension large publish
    // across a crash before committing the checkpoint, then a normal
    // acknowledgement and bounded replay of the same retained source row.
    client
        .execute(
            "SELECT tide.outbox_publish_large('orders', $1::jsonb, '', 1)",
            &[&serde_json::json!({"order_id": "claim-check"})],
        )
        .await
        .expect("publish claim-check event");
    let row = client
        .query_one(
            "SELECT id, (payload->>'oid')::oid FROM tide.tide_outbox_messages
              WHERE outbox_name = 'orders' ORDER BY id DESC LIMIT 1",
            &[],
        )
        .await
        .unwrap();
    let claim_id: i64 = row.get(0);
    let oid: u32 = row.get(1);
    async fn object_exists(client: &tokio_postgres::Client, oid: u32) -> bool {
        client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM pg_largeobject_metadata WHERE oid = $1)",
                &[&oid],
            )
            .await
            .unwrap()
            .get(0)
    }
    let marker = markers.path().join("claim-check-commit");
    let worker = RelayProcess::start_with_hook(
        &admin_url,
        "e2e-a",
        Some(("before_checkpoint_commit", &marker)),
    );
    barrier(&marker, "before_checkpoint_commit").await;
    assert!(object_exists(&client, oid).await);
    worker.stop().await;
    assert_eq!(wait_for_offset(&client, bad_id).await, bad_id);
    let worker = RelayProcess::start(&admin_url, "e2e-a");
    assert_eq!(wait_for_offset(&client, claim_id).await, claim_id);
    // Receipt is written after the ordinary acknowledgement returns, so
    // stopping here cannot race past the old eager large-object cleanup.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let written: bool = client
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM tide.relay_delivery_receipts
                       WHERE pipeline_name = 'orders-nats' AND message_id = $1)",
                    &[&claim_id],
                )
                .await
                .unwrap()
                .get(0);
            if written {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("normal acknowledgement did not finish");
    let observed = receive(&js, "crash-observer", 1, Duration::from_secs(15)).await;
    assert_eq!(observed.len(), 1);
    let event: serde_json::Value = serde_json::from_slice(&observed[0].payload).unwrap();
    assert_eq!(event["payload"]["order_id"], "claim-check");
    assert_eq!(event["dedup_key"], format!("outbox_orders:{claim_id}:0"));
    worker.stop().await;
    assert!(object_exists(&client, oid).await);
    let bound = claim_id.to_string();
    let status = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(relay_binary())
            .args([
                "--postgres-url",
                &admin_url,
                "--relay-group-id",
                "e2e-a",
                "replay",
                "execute",
                "--pipeline",
                "orders-nats",
                "--from-id",
                &bound,
                "--to-id",
                &bound,
                "--batch-size",
                "1",
            ])
            .kill_on_drop(true)
            .status(),
    )
    .await
    .expect("claim-check replay timed out")
    .unwrap();
    assert!(status.success());
    assert!(object_exists(&client, oid).await);
    assert_eq!(wait_for_offset(&client, claim_id).await, claim_id);
    let mut stream = js.get_stream(STREAM).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, delivered + 1);
}

/// Exercise the installed extension and the actual relay source with distinct
/// PostgreSQL sessions. The catalog lock pauses lo_get itself, not a model of
/// the reader; no messages are delivered or acknowledged while it is blocked.
#[tokio::test]
#[ignore = "requires installed PostgreSQL 18 extension"]
async fn claim_check_reader_fences_maintenance_until_decode() {
    use pg_tide_relay::source::{outbox::OutboxPollerSource, Source};
    use std::sync::Arc;
    use tokio_postgres::error::SqlState;

    let url = std::env::var(E2E_ENV).expect("installed extension database URL");
    let observer = connect(&url).await;
    observer
        .batch_execute(
            "DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;
             SELECT tide.outbox_create_if_not_exists('reader-sync', 24, 10000, 'none');
             SELECT tide.create_consumer_group('cc-reader-a', 'reader-sync', 'earliest', false);
             SELECT tide.create_consumer_group('cc-reader-b', 'reader-sync', 'earliest', false);
             SELECT tide.create_consumer_group('cc-reader-expired', 'reader-sync', 'earliest', false);",
        )
        .await
        .unwrap();
    let payload = serde_json::json!({"reader": "protected"});
    observer
        .execute(
            "SELECT tide.outbox_publish_large('reader-sync', $1::jsonb, '', 0)",
            &[&payload],
        )
        .await
        .unwrap();
    let id: i64 = observer
        .query_one(
            "SELECT id FROM tide.tide_outbox_messages WHERE outbox_name = 'reader-sync'",
            &[],
        )
        .await
        .unwrap()
        .get(0);

    for (name, group, replay, visibility) in [
        ("live", None, false, 30),
        ("replay", None, true, 30),
        ("group-a", Some("cc-reader-a"), false, 30),
        ("group-b", Some("cc-reader-b"), false, 30),
        ("expired", Some("cc-reader-expired"), false, 1),
        ("retry", Some("cc-reader-expired"), false, 30),
    ] {
        let reader = Arc::new(connect(&url).await);
        let pid: i32 = reader
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let mut source = if let Some(group) = group {
            OutboxPollerSource::new_consumer_group(
                reader,
                "reader-sync",
                "reader.sync",
                name,
                name,
                group,
                name,
                visibility,
            )
            .await
            .unwrap()
        } else {
            OutboxPollerSource::new_simple_native(reader, "reader-sync", "reader.sync", name, name)
                .await
                .unwrap()
        };
        if replay {
            source.configure_replay(id).unwrap();
        }

        let mut holder = connect(&url).await;
        let pause = holder.transaction().await.unwrap();
        pause
            .batch_execute("LOCK TABLE pg_catalog.pg_largeobject IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        let poll = tokio::spawn(async move {
            let result = source.poll(1).await;
            (source, result)
        });

        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let waiting: bool = observer
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE pid = $1 AND wait_event_type = 'Lock'
                           AND query LIKE 'SELECT lo_get%')",
                        &[&pid],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("reader did not reach the large-object read barrier");

        let error = observer
            .query_one("SELECT tide.claim_check_reclaim()", &[])
            .await
            .expect_err("maintenance must not acquire its lock while decoding");
        assert_eq!(error.code(), Some(&SqlState::LOCK_NOT_AVAILABLE), "{name}");
        if name == "expired" {
            // The lease exists before lo_get begins, so waiting longer than
            // its visibility interval guarantees expiration before decode.
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        pause.rollback().await.unwrap();

        let (mut source, result) = tokio::time::timeout(Duration::from_secs(15), poll)
            .await
            .expect("reader did not finish after releasing the barrier")
            .unwrap();
        let report: serde_json::Value = observer
            .query_one("SELECT tide.claim_check_reclaim()", &[])
            .await
            .expect("reader transaction must release its locks before returning")
            .get(0);
        assert_eq!(report["referenced"], 1, "{name}");
        assert_eq!(report["reclaimed"], 0, "{name}");

        if name == "expired" {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("consumer lease expired during claim-check read"));
            let state = observer
                .query_one(
                    "SELECT
                        (SELECT count(*) FROM tide.tide_consumer_leases
                         WHERE group_name = 'cc-reader-expired'),
                        (SELECT count(*) FROM tide.tide_consumer_offsets
                         WHERE group_name = 'cc-reader-expired')",
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(state.get::<_, i64>(0), 0);
            assert_eq!(state.get::<_, i64>(1), 0);
        } else {
            let messages = result.unwrap();
            assert_eq!(messages.len(), 1, "{name}");
            assert_eq!(messages[0].payload, payload, "{name}");
            assert_eq!(
                messages[0].dedup_key,
                format!("outbox_reader-sync:{id}:0"),
                "{name}"
            );
            if group.is_some() {
                source.acknowledge(&messages[0]).await.unwrap();
            }
        }
    }
}

/// A retained client must be safe to reuse after aborting a real source task,
/// including while the server is blocked in a large-object read.
#[tokio::test]
#[ignore = "requires installed PostgreSQL 18 extension"]
async fn claim_check_cancelled_reader_releases_transaction() {
    use pg_tide_relay::source::{outbox::OutboxPollerSource, Source};
    use std::sync::Arc;

    let url = std::env::var(E2E_ENV).expect("installed extension database URL");
    let observer = connect(&url).await;
    observer
        .batch_execute(
            "DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;
             SELECT tide.outbox_create_if_not_exists('reader-cancel', 24, 10000, 'none');
             SELECT tide.create_consumer_group('cc-cancel', 'reader-cancel', 'earliest', false);
             SELECT tide.outbox_publish_large('reader-cancel', '{\"valid\":true}', '', 0);",
        )
        .await
        .unwrap();
    let id: i64 = observer
        .query_one(
            "SELECT id FROM tide.tide_outbox_messages WHERE outbox_name = 'reader-cancel'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let reader = Arc::new(connect(&url).await);
    let pid: i32 = reader
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    // The source's local timeout must never relax a stricter operator setting.
    reader
        .batch_execute("SET statement_timeout = '5s'")
        .await
        .unwrap();

    for (lock, query_prefix) in [
        (
            "SELECT pg_advisory_xact_lock(hashtextextended('pg_tide:outbox:reader-cancel', 0))",
            "SELECT pg_advisory_xact_lock%",
        ),
        (
            "LOCK TABLE pg_catalog.pg_largeobject IN ACCESS EXCLUSIVE MODE",
            "SELECT lo_get%",
        ),
    ] {
        let mut source = OutboxPollerSource::new_consumer_group(
            reader.clone(),
            "reader-cancel",
            "reader.cancel",
            "cancel",
            "cancel",
            "cc-cancel",
            "worker",
            30,
        )
        .await
        .unwrap();
        let mut holder = connect(&url).await;
        let pause = holder.transaction().await.unwrap();
        pause.batch_execute(lock).await.unwrap();
        let task = tokio::spawn(async move { source.poll(1).await });
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let waiting: bool = observer
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE pid = $1 AND wait_event_type = 'Lock' AND query LIKE $2)",
                        &[&pid, &query_prefix],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("reader did not reach the cancellation barrier");

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        // Keep the blocker alive. The pending server statement must time out,
        // then the queued rollback must complete BEFORE this next command on
        // the retained session. An abandoned or aborted transaction fails it.
        let timeout: String = tokio::time::timeout(
            Duration::from_secs(12),
            reader.query_one("SHOW statement_timeout", &[]),
        )
        .await
        .expect("cancelled reader did not release its session within the timeout")
        .expect("reader session must be reusable")
        .get(0);
        assert_eq!(timeout, "5s");
        let state = observer
            .query_one(
                "SELECT
                    (SELECT count(*) FROM tide.tide_consumer_leases
                     WHERE group_name = 'cc-cancel'),
                    (SELECT count(*) FROM tide.tide_consumer_offsets
                     WHERE group_name = 'cc-cancel'),
                    (SELECT count(*) FROM pg_locks
                     WHERE pid = $1 AND granted AND locktype = 'advisory')",
                &[&pid],
            )
            .await
            .unwrap();
        assert_eq!(state.get::<_, i64>(0), 0);
        assert_eq!(state.get::<_, i64>(1), 0);
        assert_eq!(state.get::<_, i64>(2), 0);
        pause.rollback().await.unwrap();
        let report: serde_json::Value = observer
            .query_one("SELECT tide.claim_check_reclaim()", &[])
            .await
            .expect("maintenance fence must be released")
            .get(0);
        assert_eq!(report["referenced"], 1);
        assert_eq!(report["reclaimed"], 0);
    }

    // Take over on the *same* retained session, with a different group member.
    let mut source = OutboxPollerSource::new_consumer_group(
        reader.clone(),
        "reader-cancel",
        "reader.cancel",
        "cancel",
        "cancel",
        "cc-cancel",
        "replacement",
        30,
    )
    .await
    .unwrap();
    let messages = source.poll(1).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].payload, serde_json::json!({"valid": true}));
    assert_eq!(messages[0].outbox_id, Some(id));
    source.acknowledge(&messages[0]).await.unwrap();

    // A malformed pointer is a decode failure, not permission to commit the
    // newly created lease or advance the previous checkpoint.
    observer
        .execute(
            "SELECT tide.outbox_publish('reader-cancel', $1::jsonb, '{}'::jsonb)",
            &[&serde_json::json!({"_cc": true, "oid": "invalid"})],
        )
        .await
        .unwrap();
    assert!(source.poll(1).await.is_err());
    let state = observer
        .query_one(
            "SELECT committed_offset,
                (SELECT count(*) FROM tide.tide_consumer_leases
                 WHERE group_name = 'cc-cancel')
             FROM tide.tide_consumer_offsets WHERE group_name = 'cc-cancel'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(state.get::<_, i64>(0), id);
    assert_eq!(state.get::<_, i64>(1), 0);

    // Repair only the disposable test fixture and retry with the same source.
    observer
        .execute(
            "UPDATE tide.tide_outbox_messages SET payload = $1
             WHERE outbox_name = 'reader-cancel' AND id > $2",
            &[&serde_json::json!({"repaired": true}), &id],
        )
        .await
        .unwrap();
    let messages = source.poll(1).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].payload, serde_json::json!({"repaired": true}));
    source.acknowledge(&messages[0]).await.unwrap();
}

/// Real restricted login, coordinator delivery, group acknowledgement and
/// bounded replay. The fixture supplies only explicit API/metadata grants.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires installed PostgreSQL 18 extension and disposable CI database"]
async fn admitted_reader_live_and_bounded_replay() {
    use pg_tide_relay::source::{outbox::OutboxPollerSource, Source};
    use std::sync::Arc;
    use testcontainers::runners::AsyncRunner;
    use testcontainers::ImageExt;

    let admin_url = std::env::var(E2E_ENV).expect("installed extension database URL");
    let (scheme, rest) = admin_url.split_once("://").expect("URL scheme");
    let (_, host_db) = rest.rsplit_once('@').expect("test database credentials");
    let reader_url = format!("{scheme}://cc_relay_fixture:fixture-only@{host_db}");
    let admin = connect(&admin_url).await;
    admin
        .batch_execute(
            "DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;
             CREATE ROLE tide_claim_check_reader_v2 NOLOGIN;
             CREATE ROLE cc_relay_fixture LOGIN PASSWORD 'fixture-only';
             GRANT tide_claim_check_reader_v2 TO cc_relay_fixture;
             GRANT USAGE ON SCHEMA tide TO tide_claim_check_reader_v2;
             GRANT EXECUTE ON FUNCTION
                 tide.claim_check_read_range_v2(text,bigint,bigint,integer),
                 tide.claim_check_poll_group_for_outbox_v2(text,text,text,integer,integer),
                 tide.claim_check_ack_group_for_outbox_v2(text,text,text,bigint)
                 TO tide_claim_check_reader_v2;
             GRANT SELECT ON tide.relay_outbox_config, tide.relay_dlq,
                 tide.relay_tenant_grants TO tide_claim_check_reader_v2;
             GRANT SELECT, INSERT, UPDATE ON tide.relay_consumer_offsets
                 TO tide_claim_check_reader_v2;
             GRANT SELECT (relay_group_id, pipeline_id, direction, tenant_name, owner_acquired_at),
                 INSERT (relay_group_id, pipeline_id, direction, tenant_name, owner_token,
                         owner_acquired_at, last_owner_heartbeat, last_state_update_at),
                 UPDATE (owner_token, owner_acquired_at, last_owner_heartbeat,
                         last_checkpoint_success_at, last_state_update_at, last_error_code,
                         last_error_component, last_error_class, last_error_at, retry_state)
                 ON tide.relay_runtime_status TO tide_claim_check_reader_v2;
             GRANT INSERT (pipeline_name, outbox_name, message_id, dedup_key, sink_type, tenant_name)
                 ON tide.relay_delivery_receipts TO tide_claim_check_reader_v2;
             GRANT USAGE ON SEQUENCE tide.relay_delivery_receipts_id_seq
                 TO tide_claim_check_reader_v2;
             SELECT tide.outbox_create_if_not_exists('orders', 24, 10000, 'none');
             SELECT tide.create_consumer_group('admitted-group', 'orders', 'earliest', false);",
        )
        .await
        .unwrap();

    let nats = testcontainers::GenericImage::new("nats", "2.11.0")
        .with_exposed_port(testcontainers::core::ContainerPort::Tcp(4222))
        .with_cmd(["-js"])
        .start()
        .await
        .unwrap();
    let nats_port = nats.get_host_port_ipv4(4222).await.unwrap();
    let nats_url = format!("nats://127.0.0.1:{nats_port}");
    let js = async_nats::jetstream::new(connect_nats_with_retry(&nats_url).await);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: STREAM.to_string(),
        subjects: vec!["orders.>".to_string()],
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .unwrap();
    let config = serde_json::json!({
        "name": "orders-nats",
        "outbox": "orders",
        "sink_type": "nats",
        "config": {"url": nats_url, "allow_insecure": true, "subject": SUBJECT},
        "batch_size": 50
    });
    admin
        .execute("SELECT tide.relay_set_outbox_v2($1::jsonb)", &[&config])
        .await
        .unwrap();

    // Payload that would be misinterpreted by a second pointer decode.
    let payload = serde_json::json!({"_cc":true,"oid":"application-data","reader":"admitted"});
    admin
        .execute(
            "SELECT tide.outbox_publish_large('orders', $1::jsonb, '', 0)",
            &[&payload],
        )
        .await
        .unwrap();
    let id: i64 = admin
        .query_one(
            "SELECT id FROM tide.tide_outbox_messages WHERE outbox_name='orders'",
            &[],
        )
        .await
        .unwrap()
        .get(0);

    let reader = Arc::new(connect(&reader_url).await);
    let hidden: i64 = reader
        .query_one(
            "SELECT count(*) FROM tide.relay_outbox_config WHERE name='orders-nats' AND enabled",
            &[],
        )
        .await
        .expect("catalog ACL must permit the RLS-filtered query")
        .get(0);
    assert_eq!(
        hidden, 0,
        "pipeline must be hidden before tenant authorization"
    );
    admin
        .batch_execute("SELECT tide.relay_grant_tenant('default', 'cc_relay_fixture')")
        .await
        .unwrap();
    let visible: i64 = reader
        .query_one(
            "SELECT count(*) FROM tide.relay_outbox_config WHERE name='orders-nats' AND enabled",
            &[],
        )
        .await
        .expect("admitted login must be able to discover the authorized pipeline")
        .get(0);
    assert_eq!(visible, 1, "tenant authorization must expose the pipeline");
    assert!(reader
        .query("SELECT payload FROM tide.tide_outbox_messages", &[])
        .await
        .is_err());
    assert!(reader
        .query("SELECT * FROM tide.relay_runtime_status", &[])
        .await
        .is_err());
    assert!(reader
        .query("SELECT * FROM tide.relay_delivery_receipts", &[])
        .await
        .is_err());
    let mut rejected = OutboxPollerSource::new_simple_native(
        Arc::new(connect(&admin_url).await),
        "orders",
        SUBJECT,
        "reject",
        "orders-nats",
    )
    .await
    .unwrap();
    assert!(rejected.enable_reader_admission().await.is_err());
    assert!(
        rejected.poll(1).await.is_err(),
        "no fallback after admission failure"
    );
    drop(rejected);

    let daemon = RelayProcess::start_admitted(&reader_url, "e2e-a");
    let delivered = receive(&js, "admitted-delivery", 1, Duration::from_secs(20)).await;
    assert_eq!(delivered.len(), 1, "admitted daemon did not deliver");
    let envelope: serde_json::Value = serde_json::from_slice(&delivered[0].payload).unwrap();
    assert_eq!(envelope["payload"], payload);
    assert_eq!(envelope["dedup_key"], format!("outbox_orders:{id}:0"));
    assert_eq!(wait_for_offset(&admin, id).await, id);
    let receipt_count = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let count: i64 = admin
                .query_one(
                    "SELECT count(*) FROM tide.relay_delivery_receipts
                     WHERE pipeline_name='orders-nats' AND message_id=$1",
                    &[&id],
                )
                .await
                .expect("delivery receipt query")
                .get(0);
            if count > 0 {
                return count;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("restricted relay did not write a delivery receipt");
    assert_eq!(receipt_count, 1);
    let status = admin
        .query_one(
            "SELECT ownership, health, last_offset, last_checkpoint_success_at IS NOT NULL
             FROM tide.relay_pipeline_status
             WHERE pipeline_id='orders-nats' AND relay_group_id='e2e-a'",
            &[],
        )
        .await
        .expect("pipeline status view query");
    assert_eq!(status.get::<_, String>(0), "owned");
    assert_eq!(status.get::<_, String>(1), "healthy");
    assert_eq!(status.get::<_, i64>(2), id);
    assert!(status.get::<_, bool>(3), "checkpoint timestamp is missing");
    daemon.stop().await;

    let mut group = OutboxPollerSource::new_consumer_group(
        reader.clone(),
        "orders",
        SUBJECT,
        "admitted",
        "admitted-group",
        "admitted-group",
        "member",
        30,
    )
    .await
    .unwrap();
    group.enable_reader_admission().await.unwrap();
    let messages = group.poll(1).await.unwrap();
    assert_eq!(messages[0].payload, payload);
    group.acknowledge(&messages[0]).await.unwrap();
    let committed: i64 = admin
        .query_one(
            "SELECT min(committed_offset) FROM tide.tide_consumer_offsets WHERE group_name='admitted-group'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(committed, id);

    // A later invalid claim-check must not be decoded by a bounded replay.
    admin
        .execute(
            "SELECT tide.outbox_publish('orders', $1::jsonb, '{}'::jsonb)",
            &[&serde_json::json!({"_cc":true,"oid":"invalid"})],
        )
        .await
        .unwrap();
    let mut replay = tokio::process::Command::new(relay_binary());
    let bound = id.to_string();
    replay
        .args([
            "--postgres-url",
            &reader_url,
            "--claim-check-admission",
            "replay",
            "execute",
            "--pipeline",
            "orders-nats",
            "--from-id",
            &bound,
            "--to-id",
            &bound,
            "--batch-size",
            "50",
        ])
        .kill_on_drop(true);
    let result = tokio::time::timeout(Duration::from_secs(30), replay.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.status.success(),
        "replay failed ({}): stdout: {}; stderr: {}",
        result.status,
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(wait_for_offset(&admin, id).await, id);
    let mut stream = js.get_stream(STREAM).await.unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, 1);

    // A cancelled admitted read queues rollback on the retained connection.
    let mut blocked = OutboxPollerSource::new_simple_native(
        reader.clone(),
        "orders",
        SUBJECT,
        "cancel",
        "orders-nats",
    )
    .await
    .unwrap();
    blocked.enable_reader_admission().await.unwrap();
    blocked.configure_bounded_replay(id, id).unwrap();
    let pid: i32 = reader
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let mut holder = connect(&admin_url).await;
    let pause = holder.transaction().await.unwrap();
    pause
        .batch_execute("LOCK TABLE pg_catalog.pg_largeobject IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let poll = tokio::spawn(async move { blocked.poll(1).await });
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let waiting: bool = admin
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1
                     AND wait_event_type='Lock' AND query LIKE '%claim_check_read_range_v2%')",
                    &[&pid],
                )
                .await
                .unwrap()
                .get(0);
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("admitted read did not reach decode barrier");
    let error = admin
        .query_one("SELECT tide.claim_check_reclaim()", &[])
        .await
        .unwrap_err();
    assert_eq!(
        error.code(),
        Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE)
    );
    poll.abort();
    assert!(poll.await.unwrap_err().is_cancelled());
    pause.rollback().await.unwrap();
    let one: i32 = tokio::time::timeout(Duration::from_secs(15), reader.query_one("SELECT 1", &[]))
        .await
        .unwrap()
        .unwrap()
        .get(0);
    assert_eq!(one, 1);

    // Only admitted range data is previewed, and the second malformed row
    // outside the bound cannot make the preview fail.
    let rows = pg_tide_relay::source::outbox::read_admitted_preview(&reader, "orders", id, id, 50)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, serde_json::Value>("payload"), payload);

    drop(group);
    drop(reader);
    admin
        .batch_execute(
            "DROP EXTENSION pg_tide CASCADE;
             DROP OWNED BY cc_relay_fixture, tide_claim_check_reader_v2;
             DROP ROLE cc_relay_fixture, tide_claim_check_reader_v2;",
        )
        .await
        .unwrap();
}
