//! Native PostgreSQL outbox source.

use std::sync::Arc;

use futures_util::FutureExt;
use tokio_postgres::Client;

use crate::envelope::{AckToken, OutboxBatch, RelayMessage};
use crate::error::RelayError;

/// Version 1 identifies readers that retain the outbox fence through decode
/// and queue rollback on cancellation. Package semver alone cannot distinguish
/// earlier builds that do not implement this protocol.
pub const CLAIM_CHECK_READER_PROTOCOL: u32 = 1;

/// Return the advisory-lock namespace shared by publishers, pollers, and
/// maintenance operations for one logical outbox.
pub fn outbox_fence_lock_key(outbox_name: &str) -> String {
    format!("pg_tide:outbox:{outbox_name}")
}

/// Decode one row from the canonical outbox table.
pub async fn decode_payload(
    payload: &serde_json::Value,
    db: &Client,
    _stream_table_name: &str,
    outbox_id: i64,
    _raw_mode: bool,
) -> Result<OutboxBatch, RelayError> {
    if payload
        .get("_cc")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        let oid = payload
            .get("oid")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| RelayError::other("native claim-check missing 'oid'"))?
            .parse::<u32>()
            .map_err(|_| RelayError::other("native claim-check 'oid' is invalid"))?;
        let row = db
            .query_one("SELECT lo_get($1)", &[&oid])
            .await
            .map_err(|error| RelayError::other(format!("lo_get({oid}) failed: {error}")))?;
        let bytes: Vec<u8> = row.get(0);
        let full_payload = serde_json::from_slice(&bytes).map_err(|error| {
            RelayError::other(format!("claim-check payload is invalid JSON: {error}"))
        })?;
        return Ok(OutboxBatch {
            outbox_id,
            refresh_id: None,
            is_full_refresh: false,
            inserted: vec![full_payload],
            deleted: vec![],
        });
    }

    Ok(OutboxBatch {
        outbox_id,
        refresh_id: None,
        is_full_refresh: false,
        inserted: vec![payload.clone()],
        deleted: vec![],
    })
}

/// The supplied session must be used sequentially: no other task may issue
/// statements while a source poll or acknowledgement is in progress. The
/// relay coordinator shares this session with its sink and status writes,
/// but only uses them after polling has returned or been dropped.
pub struct OutboxPollerSource {
    db: Arc<Client>,
    outbox_name: String,
    subject_template: String,
    relay_group_id: String,
    pipeline_id: String,
    worker_id: String,
    consumer_group: Option<ConsumerGroupConfig>,
    last_offset: i64,
    replay_mode: bool,
}

pub struct ConsumerGroupConfig {
    pub group_name: String,
    pub consumer_id: String,
    pub visibility_seconds: i32,
}

impl OutboxPollerSource {
    pub async fn new_simple_native(
        db: Arc<Client>,
        outbox_name: impl Into<String>,
        subject_template: impl Into<String>,
        relay_group_id: impl Into<String>,
        pipeline_id: impl Into<String>,
    ) -> Result<Self, RelayError> {
        let relay_group_id = relay_group_id.into();
        let pipeline_id = pipeline_id.into();
        let outbox_name = outbox_name.into();
        let last_offset = load_offset(&db, &relay_group_id, &pipeline_id, &outbox_name).await?;
        Ok(Self {
            db,
            outbox_name,
            subject_template: subject_template.into(),
            relay_group_id,
            pipeline_id,
            worker_id: worker_id(),
            consumer_group: None,
            last_offset,
            replay_mode: false,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new_consumer_group(
        db: Arc<Client>,
        outbox_name: impl Into<String>,
        subject_template: impl Into<String>,
        relay_group_id: impl Into<String>,
        pipeline_id: impl Into<String>,
        group_name: impl Into<String>,
        consumer_id: impl Into<String>,
        visibility_seconds: i32,
    ) -> Result<Self, RelayError> {
        let outbox_name = outbox_name.into();
        crate::config::validate_relay_identifier(&outbox_name)?;
        Ok(Self {
            db,
            outbox_name,
            subject_template: subject_template.into(),
            relay_group_id: relay_group_id.into(),
            pipeline_id: pipeline_id.into(),
            worker_id: worker_id(),
            consumer_group: Some(ConsumerGroupConfig {
                group_name: group_name.into(),
                consumer_id: consumer_id.into(),
                visibility_seconds,
            }),
            last_offset: 0,
            replay_mode: false,
        })
    }
}

fn worker_id() -> String {
    format!(
        "{}:{}",
        std::env::var("HOSTNAME").unwrap_or_else(|_| "relay".to_string()),
        std::process::id()
    )
}

#[async_trait::async_trait]
impl super::Source for OutboxPollerSource {
    fn name(&self) -> &str {
        "outbox"
    }

    fn configure_replay(&mut self, from_offset: i64) -> Result<(), RelayError> {
        if self.consumer_group.is_some() {
            return Err(RelayError::InvalidConfig {
                name: self.pipeline_id.clone(),
                reason: "replay does not support consumer-group sources".to_string(),
            });
        }
        if from_offset < 0 {
            return Err(RelayError::InvalidConfig {
                name: self.pipeline_id.clone(),
                reason: "replay from_offset must be non-negative".to_string(),
            });
        }
        self.replay_mode = true;
        self.last_offset = from_offset.saturating_sub(1);
        Ok(())
    }

    async fn poll(&mut self, batch_size: i64) -> Result<Vec<RelayMessage>, RelayError> {
        if let Some(group) = &self.consumer_group {
            poll_consumer_group(
                &self.db,
                group,
                &self.outbox_name,
                &self.subject_template,
                batch_size as i32,
            )
            .await
        } else {
            poll_simple_native(
                &self.db,
                &self.outbox_name,
                &self.subject_template,
                self.last_offset,
                batch_size,
            )
            .await
        }
    }

    async fn acknowledge(&mut self, last_message: &RelayMessage) -> Result<(), RelayError> {
        if let AckToken::OutboxOffset(offset) = &last_message.ack_token {
            if let Some(group) = &self.consumer_group {
                self.db
                    .execute(
                        "SELECT tide.ack_outbox_lease($1, $2, $3)",
                        &[&group.group_name, &group.consumer_id, offset],
                    )
                    .await?;
            } else {
                if !self.replay_mode {
                    update_simple_offset(
                        &self.db,
                        &self.relay_group_id,
                        &self.pipeline_id,
                        &self.outbox_name,
                        *offset,
                        &self.worker_id,
                    )
                    .await?;
                }
                self.last_offset = self.last_offset.max(*offset);
            }
        }

        // A checkpoint settles only this consumer's cursor, not the retained
        // outbox row. Other groups and bounded replay can still need its
        // claim-check object. Reclamation must be tied to owned-object
        // retention, not a worker's individual acknowledgement.
        Ok(())
    }

    async fn close(&mut self) -> Result<(), RelayError> {
        Ok(())
    }
}

// Keep the relation's AccessShare lock (and the per-outbox publication fence)
// until every claim-check byte has been copied into relay-owned memory. The
// maintenance function takes AccessExclusive NOWAIT on the same relation.
// Never hold this transaction across sink delivery or checkpoint advancement.
// The session is shared sequentially with the sink and checkpoint code, so
// tokio-postgres's &mut Client transaction API is not available here. Arm
// before BEGIN is first polled, and queue rollback even on future cancellation.
struct OutboxReadTransaction<'a> {
    db: &'a Client,
    armed: bool,
}

impl<'a> OutboxReadTransaction<'a> {
    async fn begin(db: &'a Client, outbox_name: &str) -> Result<Self, RelayError> {
        let transaction = Self { db, armed: true };
        // A cancelled query can still be executing on the server. Bound each
        // read statement to 30s, without relaxing a stricter session timeout.
        // SET LOCAL effects disappear on either COMMIT or ROLLBACK.
        db.batch_execute(
            "BEGIN;
             SELECT set_config('statement_timeout',
                 CASE WHEN setting::bigint = 0 THEN '30000'
                      ELSE least(setting::bigint, 30000)::text END, true)
             FROM pg_settings WHERE name = 'statement_timeout'",
        )
        .await?;
        let key = outbox_fence_lock_key(outbox_name);
        db.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            &[&key],
        )
        .await
        .map_err(|error| RelayError::other(format!("acquire outbox fence failed: {error}")))?;
        Ok(transaction)
    }

    async fn finish<T>(mut self, result: Result<T, RelayError>) -> Result<T, RelayError> {
        match result {
            Ok(value) => {
                self.db.batch_execute("COMMIT").await?;
                self.armed = false;
                Ok(value)
            }
            Err(error) => {
                self.db.batch_execute("ROLLBACK").await?;
                self.armed = false;
                Err(error)
            }
        }
    }
}

impl Drop for OutboxReadTransaction<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // tokio-postgres queues requests at first poll and processes them
        // in that order. Poll here, not in a spawned task: a spawned
        // rollback could race the next query on this same connection.
        // A dropped response does not cancel an already queued request.
        // If COMMIT was already queued, its outcome is uncertain; no
        // checkpoint is emitted by the cancelled poll, and a committed
        // lease can still expire normally.
        if let Some(Err(error)) = self.db.batch_execute("ROLLBACK").now_or_never() {
            tracing::warn!(%error, "could not queue cancelled outbox read rollback");
        }
    }
}

async fn poll_simple_native(
    db: &Client,
    outbox_name: &str,
    subject_template: &str,
    last_offset: i64,
    batch_size: i64,
) -> Result<Vec<RelayMessage>, RelayError> {
    let transaction = OutboxReadTransaction::begin(db, outbox_name).await?;
    let result = async {
        let rows = db
            .query(
                "SELECT id, payload, headers, created_at \
                 FROM tide.tide_outbox_messages \
                 WHERE outbox_name = $1 AND id > $2 \
                 ORDER BY id LIMIT $3",
                &[&outbox_name, &last_offset, &batch_size],
            )
            .await?;
        decode_rows(db, outbox_name, subject_template, &rows, "id").await
    }
    .await;
    transaction.finish(result).await
}

async fn poll_consumer_group(
    db: &Client,
    group: &ConsumerGroupConfig,
    outbox_name: &str,
    subject_template: &str,
    batch_size: i32,
) -> Result<Vec<RelayMessage>, RelayError> {
    let transaction = OutboxReadTransaction::begin(db, outbox_name).await?;
    let result = async {
        let group_matches = db
            .query_opt(
                "SELECT 1 FROM tide.tide_consumer_groups
                 WHERE group_name = $1 AND outbox_name = $2",
                &[&group.group_name, &outbox_name],
            )
            .await?;
        if group_matches.is_none() {
            return Err(RelayError::other("consumer group does not match outbox"));
        }
        let rows = db
            .query(
                "SELECT * FROM tide.poll_outbox($1, $2, $3, $4)",
                &[
                    &group.group_name,
                    &group.consumer_id,
                    &batch_size,
                    &group.visibility_seconds,
                ],
            )
            .await?;
        let messages = decode_rows(db, outbox_name, subject_template, &rows, "outbox_id").await?;
        if !rows.is_empty() {
            let lease_valid: bool = db
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM tide.tide_consumer_leases
                     WHERE group_name = $1 AND consumer_id = $2
                       AND expires_at > clock_timestamp())",
                    &[&group.group_name, &group.consumer_id],
                )
                .await?
                .get(0);
            if !lease_valid {
                return Err(RelayError::other(
                    "consumer lease expired during claim-check read",
                ));
            }
        }
        Ok(messages)
    }
    .await;
    let messages = transaction.finish(result).await?;
    if messages.is_empty() {
        let _ = db
            .execute(
                "SELECT tide.consumer_heartbeat($1, $2)",
                &[&group.group_name, &group.consumer_id],
            )
            .await;
    }
    Ok(messages)
}

async fn decode_rows(
    db: &Client,
    outbox_name: &str,
    subject_template: &str,
    rows: &[tokio_postgres::Row],
    id_column: &str,
) -> Result<Vec<RelayMessage>, RelayError> {
    let logical_name = format!("outbox_{outbox_name}");
    let mut messages = Vec::new();
    for row in rows {
        let id: i64 = row.try_get(id_column)?;
        let payload: serde_json::Value = row.try_get("payload")?;
        let headers: Option<serde_json::Value> = row.try_get("headers")?;
        let created_at: Option<chrono::DateTime<chrono::Utc>> = row.try_get("created_at")?;
        let batch = decode_payload(&payload, db, outbox_name, id, true).await?;
        let mut batch_messages = batch.into_messages(&logical_name, subject_template);
        for message in &mut batch_messages {
            message.outbox_name = Some(outbox_name.to_string());
            message.headers = headers.clone();
            message.created_at = created_at;
        }
        if let Some(last) = batch_messages.last_mut() {
            last.ack_token = AckToken::OutboxOffset(id);
        }
        messages.extend(batch_messages);
    }
    Ok(messages)
}

async fn load_offset(
    db: &Client,
    relay_group_id: &str,
    pipeline_id: &str,
    outbox_name: &str,
) -> Result<i64, RelayError> {
    let row = db
        .query_opt(
            "SELECT last_change_id FROM tide.relay_consumer_offsets \
             WHERE relay_group_id = $1 AND pipeline_id = $2 AND outbox_name = $3",
            &[&relay_group_id, &pipeline_id, &outbox_name],
        )
        .await?;
    Ok(row.map(|row| row.get(0)).unwrap_or(0))
}

async fn update_simple_offset(
    db: &Client,
    relay_group_id: &str,
    pipeline_id: &str,
    outbox_name: &str,
    last_change_id: i64,
    worker_id: &str,
) -> Result<(), RelayError> {
    if last_change_id < 0 {
        return Err(RelayError::other(format!(
            "relay offset for pipeline '{pipeline_id}' must be non-negative"
        )));
    }
    let row = db
        .query_opt(
            "INSERT INTO tide.relay_consumer_offsets \
                 (relay_group_id, pipeline_id, outbox_name, last_change_id, worker_id, updated_at) \
             VALUES ($1, $2, $3, $4, $5, now()) \
             ON CONFLICT (relay_group_id, pipeline_id, outbox_name) DO UPDATE SET \
                 last_change_id = GREATEST(tide.relay_consumer_offsets.last_change_id, EXCLUDED.last_change_id), \
                 worker_id = EXCLUDED.worker_id, updated_at = now() \
             RETURNING last_change_id",
            &[
                &relay_group_id,
                &pipeline_id,
                &outbox_name,
                &last_change_id,
                &worker_id,
            ],
        )
        .await?;
    match row {
        Some(row) if row.get::<_, i64>(0) >= last_change_id => {
            crate::test_failpoint!("after_offset_db_commit_before_cleanup", pipeline_id)?;
            Ok(())
        }
        Some(_) => Err(RelayError::other("offset commit moved backwards")),
        None => Err(RelayError::other("offset commit wrote zero rows")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbox_fence_key_is_stable_and_namespaced() {
        assert_eq!(outbox_fence_lock_key("orders"), "pg_tide:outbox:orders");
        assert_ne!(
            outbox_fence_lock_key("orders"),
            outbox_fence_lock_key("payments")
        );
    }
}
