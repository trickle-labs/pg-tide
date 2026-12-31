pub mod inbox;
pub mod pg_outbox;
/// Sink trait and implementations.
/// A Sink consumes RelayMessages published by a Source.
#[cfg(feature = "stdout")]
pub mod stdout;

#[cfg(feature = "nats")]
pub mod nats;

#[cfg(feature = "webhook")]
pub mod webhook;

#[cfg(feature = "kafka")]
pub mod kafka;

use async_trait::async_trait;

use crate::envelope::RelayMessage;
use crate::error::RelayError;

/// A Sink consumes batches of RelayMessages.
#[async_trait]
pub trait Sink: Send {
    /// Return the sink backend type name (for logging/metrics).
    fn name(&self) -> &str;

    /// Network sinks use the configured wire format. Database sinks store logical rows.
    fn set_wire_format(&mut self, _format: Box<dyn crate::wire_format::WireFormat>) {}

    /// Publish a batch of messages.
    /// Returns Ok(()) if all messages were published successfully.
    /// On error, the caller will retry or fail the pipeline.
    async fn publish(&mut self, messages: &[RelayMessage]) -> Result<(), RelayError>;

    /// Check if the sink is healthy (optional health check).
    async fn is_healthy(&mut self) -> bool;

    /// Gracefully close the sink (flush, disconnect, etc.).
    async fn close(&mut self) -> Result<(), RelayError>;
}

/// Keep native bytes compatible, including JSON field order. CloudEvents IDs
/// must distinguish multiple events expanded from a single outbox row.
pub(crate) fn encode_event(
    message: &RelayMessage,
    format: &dyn crate::wire_format::WireFormat,
) -> Result<Vec<u8>, RelayError> {
    use crate::wire_format::{EncodeContext, OutboxRow};

    if format.name() == "native" {
        return Ok(serde_json::to_vec(message)?);
    }
    let mut row = OutboxRow::from_relay_message(message);
    row.commit_ts = message.created_at;
    let batch = format
        .encode(&row, &EncodeContext::default())
        .map_err(|error| RelayError::other(error.to_string()))?;
    let bytes = batch
        .messages
        .first()
        .and_then(|event| event.value.as_deref())
        .ok_or_else(|| RelayError::other("missing encoded event"))?;
    let mut event: serde_json::Value = serde_json::from_slice(bytes)?;
    event["id"] = serde_json::json!(message.dedup_key);
    if row.commit_ts.is_none() {
        // Avoid a changing wall-clock timestamp between validation and retry.
        if let Some(object) = event.as_object_mut() {
            object.remove("time");
        }
    }
    Ok(serde_json::to_vec(&event)?)
}

#[cfg(test)]
mod wire_tests {
    use super::*;
    use crate::wire_format::{CloudEventsFormat, NativePgTideFormat};

    #[test]
    fn native_bytes_and_stable_cloud_event_identity() {
        let mut msg = RelayMessage {
            outbox_id: Some(42),
            dedup_key: "orders:42:0".into(),
            op: "insert".into(),
            subject: "orders".into(),
            payload: serde_json::json!({"total": 99}),
            ..Default::default()
        };
        let native = encode_event(&msg, &NativePgTideFormat::new()).unwrap();
        assert_eq!(native, serde_json::to_vec(&msg).unwrap());
        let format = CloudEventsFormat::new();
        let bytes = encode_event(&msg, &format).unwrap();
        assert_eq!(bytes, encode_event(&msg, &format).unwrap());
        let event: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(event["id"], "orders:42:0");
        assert_eq!(event["specversion"], "1.0");
        assert_eq!(event["type"], "io.pgtide.insert");
        assert_eq!(event["data"], msg.payload);
        msg.dedup_key = "orders:42:1".into();
        assert_ne!(bytes, encode_event(&msg, &format).unwrap());
    }
}
