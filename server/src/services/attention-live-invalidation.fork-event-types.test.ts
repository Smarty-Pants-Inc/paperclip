import { describe, expect, it } from "vitest";
import { LIVE_EVENT_TYPES, type LiveEventType } from "@paperclipai/shared";
import {
  ATTENTION_NEUTRAL_LIVE_EVENT_TYPES,
  FORK_ATTENTION_NEUTRAL_LIVE_EVENT_TYPES,
  shouldInvalidateAttentionSummaryForLiveEvent,
} from "./attention-live-invalidation.js";

// The fork publishes three issue-scoped notices that upstream does not have.
// Each one reports a state change (queued comments, an email thread, a browser
// task), not streaming telemetry, so it invalidates the attention summary.
const FORK_STATE_CHANGING_EVENTS: LiveEventType[] = [
  "issue.queued_comments.updated",
  "email.thread.updated",
  "browser.task.updated",
];

const UPSTREAM_STATE_CHANGING_EVENTS: LiveEventType[] = [
  "heartbeat.run.queued",
  "heartbeat.run.status",
  "agent.status",
  "agent.runtime_state.updated",
  "agent.session.goal.changed",
  "activity.logged",
  "external_object.updated",
  "plugin.ui.updated",
  "plugin.worker.crashed",
  "plugin.worker.restarted",
  "agent_setup_progress.updated",
  "ai_provider.budget_exhausted",
  "cloud_trial.status.updated",
];

describe("shouldInvalidateAttentionSummaryForLiveEvent (fork live event types)", () => {
  it("invalidates immediately for the fork's issue-scoped state notices", () => {
    for (const type of FORK_STATE_CHANGING_EVENTS) {
      expect(LIVE_EVENT_TYPES).toContain(type);
      expect(ATTENTION_NEUTRAL_LIVE_EVENT_TYPES.has(type)).toBe(false);
      expect(shouldInvalidateAttentionSummaryForLiveEvent({ type })).toBe(true);
    }
  });

  it("accounts for every declared live event type, the fork's included, in exactly one set", () => {
    const stateChanging = [...UPSTREAM_STATE_CHANGING_EVENTS, ...FORK_STATE_CHANGING_EVENTS];
    for (const type of stateChanging) {
      expect(shouldInvalidateAttentionSummaryForLiveEvent({ type })).toBe(true);
    }
    const neutral = [...ATTENTION_NEUTRAL_LIVE_EVENT_TYPES, ...FORK_ATTENTION_NEUTRAL_LIVE_EVENT_TYPES];
    for (const type of neutral) {
      expect(shouldInvalidateAttentionSummaryForLiveEvent({ type })).toBe(false);
    }
    expect(new Set([...stateChanging, ...neutral])).toEqual(new Set(LIVE_EVENT_TYPES));
    expect(stateChanging.length + neutral.length).toBe(LIVE_EVENT_TYPES.length);
  });
});
