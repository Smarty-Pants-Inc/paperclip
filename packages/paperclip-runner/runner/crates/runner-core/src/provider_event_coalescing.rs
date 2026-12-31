//! Join adjacent text before assigning another executor id. The text itself
//! lives in the normal durable provider FIFO. Only the permission to extend
//! its last, not-yet-handed event is transient: a restore (even by an older
//! binary) always sees an ordinary, immutable pending event.
use super::{
    CodexProviderState, DurableRunnerError, EventPriority, NormalizedProviderEvent,
    MAX_EVENTS_PER_POLL,
};
use crate::durable::redact_sensitive_text_values;
use serde_json::Value;
use std::time::{Duration, Instant};

// Stay below the run log's per-string limit, even with multi-byte text.
const MAX_TEXT_BYTES: usize = 8 * 1024;

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct DeltaStream {
    // Every field except text, including item, method, kind and channel.
    key: Option<Value>,
    pub(super) until: Option<Instant>,
}

impl CodexProviderState {
    pub(super) fn ready_event_count(&self) -> usize {
        let held = self
            .delta_stream
            .until
            .is_some_and(|until| Instant::now() < until);
        self.pending_events.len().saturating_sub(usize::from(held))
    }

    /// Map a merged provider frame to the existing executor id for tracing.
    pub(super) fn push_stream_delta(
        &mut self,
        event: NormalizedProviderEvent,
        hold_ms: u64,
    ) -> Result<Option<String>, DurableRunnerError> {
        let Some(text) = event.payload["text"].as_str().filter(|text| {
            !text.is_empty()
                && text.len() < MAX_TEXT_BYTES
                && matches!(
                    event.payload["kind"].as_str(),
                    Some("agentMessage" | "reasoning")
                )
                && event.payload["itemId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
                && event.priority == EventPriority::P2
        }) else {
            self.push_event(event)?;
            return Ok(None);
        };
        let mut key = event.payload.clone();
        key.as_object_mut()
            .expect("delta has a text field")
            .remove("text");
        let continuing = self.delta_stream.key.as_ref() == Some(&key);
        let now = Instant::now();
        // A leading brace can start a structured answer in the transcript.
        if continuing
            && !text.trim_start().starts_with('{')
            && self.delta_stream.until.is_some_and(|until| now < until)
        {
            let held = self
                .pending_events
                .back_mut()
                .expect("held delta is pending");
            if let Value::String(prefix) = &mut held.payload["text"] {
                if prefix.len() + text.len() <= MAX_TEXT_BYTES {
                    prefix.push_str(text);
                    // Individually innocuous fragments can form a credential.
                    // The FIFO is persisted before the outbox's own scrub.
                    *prefix = redact_sensitive_text_values(prefix);
                    if prefix.len() >= MAX_TEXT_BYTES {
                        self.delta_stream.until = None;
                    }
                    return Ok(Some(held.executor_event_id.clone()));
                }
            }
        }
        // Never hold a queued overflow entry. Keep the normal capacity and
        // sequence checks. The first text of each stream goes out immediately.
        let hold = continuing
            && self.queued_events.is_empty()
            && self.pending_events.len() < MAX_EVENTS_PER_POLL;
        self.push_event(event)?;
        self.delta_stream = DeltaStream {
            key: Some(key),
            until: hold.then(|| now + Duration::from_millis(hold_ms)),
        };
        Ok(None)
    }
}
