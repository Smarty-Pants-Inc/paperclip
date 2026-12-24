// A server that takes a run over can store what the Runner said a second time: new events, each naming the same Runner event.
import { describe, expect, it } from "vitest";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { nativeRunEventsToTranscript } from "./native-run-events";

const RUN_ID = "10000000-0000-4000-8000-000000000001";
type Said = { eventType: string; itemId: string; payload: Record<string, unknown>; runnerEvent: number; ordinal?: number };

const said: Said[] = [
  { runnerEvent: 1, eventType: "item.started", itemId: "thought", payload: { kind: "reasoning", status: "inProgress" } },
  { runnerEvent: 2, eventType: "item.completed", itemId: "thought", payload: { kind: "reasoning", status: "completed", channel: "summary", text: "I look first." } },
  { runnerEvent: 3, eventType: "item.delta", itemId: "note", payload: { kind: "agentMessage", channel: "progress", text: "Looking " } },
  { runnerEvent: 4, eventType: "item.completed", itemId: "note", payload: { kind: "agentMessage", channel: "progress", status: "completed", text: "Looking around." } },
  { runnerEvent: 5, eventType: "provider.notice.recorded", itemId: "notice", payload: { schema: "paperclip.provider.notice.v1", noticeId: "notice",
    category: "error", severity: "error", scope: "turn", recoverable: false, message: "The provider had a fault." } },
  // Two things made of one Runner event.
  { runnerEvent: 6, eventType: "usage.reported", itemId: "usage", payload: { runDeltaAvailable: true, runDelta: { inputTokens: 7, outputTokens: 3 } } },
  { runnerEvent: 6, ordinal: 1, eventType: "usage.reported", itemId: "usage", payload: { runDeltaAvailable: true, runDelta: { inputTokens: 1, outputTokens: 1 } } },
  { runnerEvent: 7, eventType: "item.completed", itemId: "answer", payload: { kind: "agentMessage", channel: "final", status: "completed", text: "Done." } },
];

/** The events as stored; `named`: whether they name their Runner event, as those of older servers do not. */
function stored(times: number, named = true): HeartbeatRunEvent[] {
  return Array.from({ length: times }, () => said).flat().map(({ eventType, itemId, payload, runnerEvent, ordinal = 0 }, index) => ({
    id: index + 1, seq: index + 1, companyId: "10000000-0000-4000-8000-000000000002", runId: RUN_ID, agentId: "10000000-0000-4000-8000-000000000003",
    eventType, stream: "system", level: "info", color: null, message: null, createdAt: new Date("2026-12-23T04:00:00.000Z"),
    payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: "server", sourceSeq: index + 1,
      sourceEventId: `stored-${index + 1}`, runId: RUN_ID, normalizedSessionId: "session", turnId: "turn", itemId, eventType, priority: 1,
      emittedAt: `2026-12-23T04:00:${String(runnerEvent).padStart(2, "0")}.000Z`,
      ...(named ? { runnerDelivery: { sourceEventId: `runner:${runnerEvent}`, sourceSeq: runnerEvent, ordinal } } : {}), payload: { itemId, ...payload } } },
  }));
}

describe("a run whose events were stored twice", () => {
  it("shows every row once, and counts its tokens once", () => {
    const once = nativeRunEventsToTranscript(stored(1));
    expect(once.find(entry => entry.kind === "result")).toMatchObject({ inputTokens: 8, outputTokens: 4 });
    expect(nativeRunEventsToTranscript(stored(2))).toEqual(once);
    expect(nativeRunEventsToTranscript(stored(3))).toEqual(once);
  });

  it("keeps two events that do not say which event of the Runner they are", () => {
    const notices = (times: number) => nativeRunEventsToTranscript(stored(times, false)).filter(entry => entry.kind === "provider_activity").length;
    expect([notices(1), notices(2)]).toEqual([1, 2]);
  });
});
