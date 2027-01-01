//! Public API E2E: native outbox -> real `pg-tide` process -> HTTP webhook.

mod common;

use axum::{extract::State, http::StatusCode, routing::post, Json, Router};
use common::process::{wait_until, RelayProcess};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_postgres::NoTls;

const DATABASE_ENV: &str = "PG_TIDE_E2E_DATABASE_URL";
const OUTBOX: &str = "e2e_webhook_outbox";

async fn connect(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .expect("connect PostgreSQL");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires pg_tide extension, built pg-tide binary, and PG_TIDE_E2E_DATABASE_URL"]
async fn public_api_outbox_to_webhook_e2e() {
    let received = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let app = Router::new()
        .route(
            "/events",
            post(
                |State(received): State<Arc<Mutex<Vec<serde_json::Value>>>>,
                 Json(body): Json<serde_json::Value>| async move {
                    received.lock().expect("record webhook body").push(body);
                    StatusCode::OK
                },
            ),
        )
        .with_state(Arc::clone(&received));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook listener");
    let port = listener.local_addr().expect("webhook address").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve webhook");
    });

    let database_url = std::env::var(DATABASE_ENV).expect("PG_TIDE_E2E_DATABASE_URL must be set");
    let client = connect(&database_url).await;
    client
        .batch_execute("DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;")
        .await
        .expect("install pg_tide extension");
    client
        .execute(
            "SELECT tide.outbox_create_if_not_exists($1, 24, 10000, 'none')",
            &[&OUTBOX],
        )
        .await
        .expect("create outbox");
    let pipeline = serde_json::json!({
        "name": "e2e-webhook",
        "outbox": OUTBOX,
        "sink_type": "webhook",
        "config": {
            "url": format!("http://127.0.0.1:{port}/events"),
            "allow_http": true,
            "ssrf_protection": false
        },
        "batch_size": 10
    });
    client
        .execute("SELECT tide.relay_set_outbox_v2($1::jsonb)", &[&pipeline])
        .await
        .expect("configure webhook pipeline");
    client
        .execute(
            "SELECT tide.outbox_publish($1, $2::jsonb, $3::jsonb)",
            &[
                &OUTBOX,
                &serde_json::json!({"order_id": "WH-1"}),
                &serde_json::json!({"event_type": "order.created"}),
            ],
        )
        .await
        .expect("publish outbox event");

    let relay = RelayProcess::start(&database_url, "e2e-webhook");
    wait_until(Duration::from_secs(20), || {
        let received = Arc::clone(&received);
        async move { received.lock().expect("read webhook bodies").len() == 1 }
    })
    .await;
    let bodies = { received.lock().expect("read webhook body").clone() };
    assert_eq!(bodies.len(), 1);
    assert!(bodies[0].to_string().contains("WH-1"));
    relay.stop().await;
}

/// Exercise the actual bounded replay CLI with a recording HTTP destination.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires installed extension, relay binary, and disposable PG18 database"]
async fn public_api_outbox_to_webhook_e2e_replay() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    #[derive(Clone, Default)]
    struct Recorder {
        bodies: Arc<Mutex<Vec<serde_json::Value>>>,
        reject: Arc<AtomicBool>,
        pause_next: Arc<AtomicBool>,
        paused: Arc<Notify>,
        resume: Arc<Notify>,
    }

    let recorder = Recorder::default();
    let app = Router::new()
        .route(
            "/events",
            post(
                |State(recorder): State<Recorder>, Json(body): Json<serde_json::Value>| async move {
                    recorder.bodies.lock().unwrap().push(body);
                    if recorder.pause_next.swap(false, Ordering::SeqCst) {
                        recorder.paused.notify_one();
                        recorder.resume.notified().await;
                    }
                    if recorder.reject.load(Ordering::SeqCst) {
                        StatusCode::BAD_REQUEST
                    } else {
                        StatusCode::OK
                    }
                },
            ),
        )
        .with_state(recorder.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let url = std::env::var(DATABASE_ENV).expect("disposable PG18 database URL");
    let client = connect(&url).await;
    client
        .batch_execute("DROP EXTENSION IF EXISTS pg_tide CASCADE; CREATE EXTENSION pg_tide;")
        .await
        .unwrap();
    for outbox in [OUTBOX, "replay_gap"] {
        client
            .execute(
                "SELECT tide.outbox_create_if_not_exists($1, 24, 10000, 'none')",
                &[&outbox],
            )
            .await
            .unwrap();
    }
    let pipeline = serde_json::json!({
        "name": "e2e-webhook",
        "outbox": OUTBOX,
        "sink_type": "webhook",
        "config": {
            "url": format!("http://127.0.0.1:{port}/events"),
            "allow_http": true,
            "ssrf_protection": false
        },
        "dlq": {"enabled": true, "max_retries": 0},
        "batch_size": 10
    });
    client
        .execute("SELECT tide.relay_set_outbox_v2($1::jsonb)", &[&pipeline])
        .await
        .unwrap();

    // Other-outbox events create actual gaps without deleting rows.
    let mut ids = Vec::<i64>::new();
    let mut gaps = Vec::<i64>::new();
    for (n, outbox) in [OUTBOX, OUTBOX, "replay_gap", OUTBOX, OUTBOX, OUTBOX, OUTBOX]
        .into_iter()
        .enumerate()
    {
        client
            .execute(
                "SELECT tide.outbox_publish($1, $2::jsonb, $3::jsonb)",
                &[
                    &outbox,
                    &serde_json::json!({"n": n}),
                    &serde_json::json!({}),
                ],
            )
            .await
            .unwrap();
        let id = client
            .query_one(
                "SELECT max(id) FROM tide.tide_outbox_messages WHERE outbox_name = $1",
                &[&outbox],
            )
            .await
            .unwrap()
            .get(0);
        if outbox == OUTBOX {
            ids.push(id);
        } else {
            gaps.push(id);
        }
    }
    // A live group at a lower checkpoint must not be hidden by another
    // group's maximum. Seed distinct identities in this disposable fixture.
    client
        .execute(
            "INSERT INTO tide.relay_consumer_offsets
               (relay_group_id, pipeline_id, outbox_name, last_change_id, worker_id)
             VALUES ('live-a', 'e2e-webhook', $1, $2, 'worker-a'),
                    ('live-b', 'e2e-webhook', $1, $3, 'worker-b')",
            &[&OUTBOX, &ids[0], &ids[5]],
        )
        .await
        .unwrap();

    async fn checkpoints(client: &tokio_postgres::Client) -> Vec<(String, i64, String, String)> {
        client
            .query(
                "SELECT relay_group_id, last_change_id, worker_id, updated_at::text
                   FROM tide.relay_consumer_offsets
                  WHERE pipeline_id = 'e2e-webhook' ORDER BY relay_group_id",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
            .collect()
    }

    async fn replay(url: &str, from: i64, to: i64) -> std::process::Output {
        let binary = std::env::var("PG_TIDE_RELAY_BIN").unwrap_or_else(|_| {
            option_env!("CARGO_BIN_EXE_pg-tide")
                .unwrap_or("target/debug/pg-tide")
                .to_owned()
        });
        tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(binary)
                .args([
                    "--postgres-url",
                    url,
                    "--relay-group-id",
                    "live-a",
                    "replay",
                    "execute",
                    "--pipeline",
                    "e2e-webhook",
                    "--from-id",
                    &from.to_string(),
                    "--to-id",
                    &to.to_string(),
                    "--batch-size",
                    "2",
                ])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("replay did not terminate")
        .expect("execute replay")
    }

    let before = checkpoints(&client).await;
    let result = replay(&url, ids[1], ids[4]).await;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let bodies = std::mem::take(&mut *recorder.bodies.lock().unwrap());
    let sizes: Vec<_> = bodies
        .iter()
        .map(|body| body.as_array().unwrap().len())
        .collect();
    assert_eq!(
        sizes,
        [2, 2],
        "CLI limit must override persisted batch size"
    );
    let events: Vec<_> = bodies
        .iter()
        .flat_map(|body| body.as_array().unwrap())
        .collect();
    let actual: Vec<_> = events
        .iter()
        .map(|event| event["outbox_id"].as_i64().unwrap())
        .collect();
    assert_eq!(actual, ids[1..=4].to_vec());
    for (event, id) in events.iter().zip(&actual) {
        assert_eq!(event["dedup_key"], format!("outbox_{OUTBOX}:{id}:0"));
    }
    assert_eq!(checkpoints(&client).await, before);

    let result = replay(&url, gaps[0], gaps[0]).await;
    assert!(result.status.success(), "replay of a gap must succeed");
    assert!(recorder.bodies.lock().unwrap().is_empty());

    recorder.reject.store(true, Ordering::SeqCst);
    let result = replay(&url, ids[1], ids[4]).await;
    assert!(!result.status.success(), "rejected replay must fail");
    assert_eq!(recorder.bodies.lock().unwrap().len(), 1);
    assert_eq!(checkpoints(&client).await, before);
    let row = client
        .query_one(
            "SELECT (SELECT count(*) FROM tide.relay_dlq WHERE pipeline_name = 'e2e-webhook'),
                    (SELECT count(*) FROM tide.relay_delivery_receipts
                      WHERE pipeline_name = 'e2e-webhook')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0, "replay must not write live DLQ");
    assert_eq!(
        row.get::<_, i64>(1),
        0,
        "replay must not write live receipts"
    );

    // Pause the first replay HTTP request without blocking the live worker's
    // request. B already has the maximum; A must advance while that maximum
    // remains unchanged. Compare complete per-group records, not just MAX().
    recorder.bodies.lock().unwrap().clear();
    recorder.reject.store(false, Ordering::SeqCst);
    recorder.pause_next.store(true, Ordering::SeqCst);
    let replay_url = url.clone();
    let (from, to) = (ids[1], ids[4]);
    let replay_task = tokio::spawn(async move { replay(&replay_url, from, to).await });
    tokio::time::timeout(Duration::from_secs(15), recorder.paused.notified())
        .await
        .expect("replay did not reach recording HTTP barrier");

    let live = RelayProcess::start(&url, "live-a");
    let target = ids[5];
    let advanced = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let rows = checkpoints(&client).await;
            if rows[0].1 == target {
                break rows;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("live worker did not advance while replay was paused");
    assert_eq!(advanced.len(), 2);
    assert_eq!(advanced[0].0, "live-a");
    assert_ne!(advanced[0].2, before[0].2);
    assert_eq!(advanced[1], before[1], "other group must not be changed");
    assert_eq!(advanced[0].1, advanced[1].1);
    live.stop().await;

    recorder.resume.notify_one();
    let result = replay_task.await.expect("join replay");
    assert!(result.status.success(), "concurrent replay must complete");
    assert_eq!(checkpoints(&client).await, advanced);
    let bodies = std::mem::take(&mut *recorder.bodies.lock().unwrap());
    let actual: Vec<Vec<i64>> = bodies
        .iter()
        .map(|body| {
            body.as_array()
                .unwrap()
                .iter()
                .map(|event| event["outbox_id"].as_i64().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(
        actual,
        vec![
            ids[1..=2].to_vec(),
            ids[1..=5].to_vec(),
            ids[3..=4].to_vec()
        ],
        "replay and live publish batches must remain independently bounded"
    );
}
