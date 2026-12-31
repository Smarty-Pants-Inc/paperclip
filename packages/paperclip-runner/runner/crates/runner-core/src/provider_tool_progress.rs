//! Only root item/updated snapshots can wait. Their ordinary bounded payloads travel
//! in the provider checkpoint, without an event number. The clock controls publication,
//! not crash safety: even a synchronous RPC or a stalled reconnect can outlive it.
use super::{
    provider_event_id, CodexCommandExecutor, CodexProviderState, DurableRunnerError, EventPriority,
    NormalizedProviderEvent, MAX_REGULAR_QUEUED_PROVIDER_EVENTS,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

// A Runner keeps the policy it inherited at launch, including across adoption.
static INTERVAL: std::sync::LazyLock<Duration> = std::sync::LazyLock::new(|| {
    let ms = std::env::var("PAPERCLIP_TOOL_PROGRESS_INTERVAL_MS")
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| v.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(300);
    Duration::from_millis(ms.min(2000))
});
const MAX_TOOLS: usize = 64;

#[derive(Clone, Debug, PartialEq)]
struct Clock {
    due: Instant,
    facts: [u8; 32],
    frame: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct ToolProgress {
    clocks: BTreeMap<String, Clock>,
    pub(super) settled: Vec<(u64, Option<String>)>,
    pub(super) disconnected: bool,
}

// The normalizer already counted and hashed the original bytes, before shortening.
// Check the same number of bytes, not the new preview or just the new length.
fn contains(output: &[u8], old: &Value) -> bool {
    let Some(len) = old["outputBytes"].as_u64() else {
        return false;
    };
    output
        .get(..len as usize)
        .is_some_and(|prefix| old["outputDigest"] == format!("sha256:{:x}", Sha256::digest(prefix)))
}

impl CodexProviderState {
    #[cfg(unix)]
    pub(super) fn next_progress(&self) -> Option<Instant> {
        self.waiting_tool_progress
            .keys()
            .map(|id| self.tool_progress.clocks[id].due)
            .min()
    }

    // Run before counting this frame's events. A previous snapshot flushed here
    // belongs to its own frame, never to the frame that caused the flush.
    pub(super) fn hold_progress(
        &mut self,
        method: &str,
        mut params: Value,
        events: &mut Vec<NormalizedProviderEvent>,
        frame: Option<u64>,
    ) -> Result<bool, DurableRunnerError> {
        if INTERVAL.is_zero() {
            return Ok(false);
        }
        let Some(event) = events
            .first()
            .filter(|event| event.event_type.starts_with("tool.execution."))
        else {
            return Ok(false);
        };
        let Some(id) = event.payload["executionId"].as_str() else {
            return Ok(false);
        };
        if event.event_type != "tool.execution.progressed" || event.payload["status"] != "running" {
            self.publish_progress(id)?;
            self.tool_progress.clocks.remove(id);
            return Ok(false);
        }
        // Native compound updates (e.g. fileChange) and deltas, including empty
        // ones, keep their original event boundaries and interpretation.
        let item = &params["item"];
        let key = if item.get("aggregatedOutput").is_some() {
            "aggregatedOutput"
        } else {
            "output"
        };
        if method != "item/updated"
            || self.active_provider_turn_id.is_none()
            || !item[key].is_string()
            || events.len() != 1
        {
            self.publish_progress(id)?;
            return Ok(false);
        }
        let id = id.to_owned();
        let output = params["item"][key].take();
        let facts: [u8; 32] = Sha256::digest(params.to_string()).into();
        let now = Instant::now();
        let Some(clock) = self.tool_progress.clocks.get(&id) else {
            let clocks = &mut self.tool_progress.clocks;
            clocks.retain(|key, clock| {
                now < clock.due || self.waiting_tool_progress.contains_key(key)
            });
            if clocks.len() < MAX_TOOLS {
                clocks.insert(
                    id,
                    Clock {
                        due: now + *INTERVAL,
                        facts,
                        frame: None,
                    },
                );
            }
            return Ok(false);
        };
        if self.waiting_tool_progress.get(&id).is_some_and(|old| {
            clock.facts != facts || !contains(output.as_str().unwrap().as_bytes(), old)
        }) {
            self.publish_progress(&id)?;
        }
        if !self.waiting_tool_progress.contains_key(&id)
            && self.queued_events.len() + self.waiting_tool_progress.len()
                >= MAX_REGULAR_QUEUED_PROVIDER_EVENTS
        {
            return Ok(false);
        }
        let clock = self.tool_progress.clocks.get_mut(&id).unwrap();
        if let Some(replaced) = clock.frame.take() {
            self.tool_progress.settled.push((replaced, None));
        }
        clock.facts = facts;
        clock.frame = frame;
        self.waiting_tool_progress
            .insert(id, events.pop().unwrap().payload);
        // This report breaks adjacency once, on arrival, not again on publication.
        self.delta_stream = Default::default();
        Ok(true)
    }

    fn publish_progress(&mut self, id: &str) -> Result<(), DurableRunnerError> {
        let Some(payload) = self.waiting_tool_progress.remove(id) else {
            return Ok(());
        };
        let seq = self.next_provider_event_seq;
        let stream = std::mem::take(&mut self.delta_stream);
        self.push_event(NormalizedProviderEvent {
            event_type: "tool.execution.progressed".to_owned(),
            priority: EventPriority::P2,
            payload,
        })?;
        self.delta_stream = stream;
        if let Some(clock) = self.tool_progress.clocks.get_mut(id) {
            clock.due = Instant::now() + *INTERVAL;
            if let Some(frame) = clock.frame.take() {
                self.tool_progress
                    .settled
                    .push((frame, Some(provider_event_id(seq))));
            }
        }
        Ok(())
    }

    pub(super) fn send_progress(&mut self, all: bool) -> Result<bool, DurableRunnerError> {
        let now = Instant::now();
        let ids: Vec<_> = self
            .waiting_tool_progress
            .keys()
            .filter(|id| all || self.tool_progress.clocks[*id].due <= now)
            .cloned()
            .collect();
        for id in &ids {
            self.publish_progress(id)?;
        }
        Ok(!ids.is_empty())
    }
}

impl CodexCommandExecutor {
    pub(crate) fn progress_pending(&self) -> bool {
        !INTERVAL.is_zero()
            && self.state.as_ref().is_some_and(|s| {
                !s.waiting_tool_progress.is_empty()
                    || s.pending_events
                        .iter()
                        .chain(&s.queued_events)
                        .any(|e| e.event_type == "tool.execution.progressed")
            })
    }

    pub(super) fn save_progress(&mut self, all: bool) -> Result<(), DurableRunnerError> {
        if self.publish_unsaved_progress(all)? {
            self.save_unsaved_frame_state()?;
            self.record_saved_trace_interpretations();
        }
        Ok(())
    }

    /// Give waiting snapshots their event numbers and leave the save to the caller,
    /// who is about to save the frames it has just read. Each save syncs the disk
    /// twice, so on a slow disk one of its own would keep a due snapshot waiting.
    pub(super) fn publish_unsaved_progress(
        &mut self,
        all: bool,
    ) -> Result<bool, DurableRunnerError> {
        let Some(state) = &mut self.state else {
            return Ok(false);
        };
        let published = state.send_progress(all)?;
        if published {
            self.unsaved_frame_state.set(true);
        }
        Ok(published)
    }
}
