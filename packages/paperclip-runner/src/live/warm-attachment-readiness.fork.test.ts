// The time that a warm Runner has for its answers counts from the last of its events that came in, for the answers lie behind them.
import { afterEach, expect, it, vi } from "vitest";
import { waitForWarmAttachmentReadiness } from "./warm-attachment-readiness.js";

afterEach(() => vi.useRealTimers());

it.each([
  // It answers when it has handed over all it kept, after 9 seconds, and is asked once more.
  { eventsUntil: 9_000, ready: true, ends: "ready", from: 9_000, through: 9_200 },
  // Nothing comes any more after 2 seconds, and its turn does not end.
  { eventsUntil: 2_000, ready: false, ends: 'native_runner_warm_attachment_not_quiescent: ["active_turn"]', from: 7_000, through: 7_200 },
  // Its turn goes on and on: the wait has a ceiling.
  { eventsUntil: Infinity, ready: false, ends: 'native_runner_warm_attachment_not_quiescent: ["active_turn"]', from: 65_000, through: 65_200 },
])("a wait of 5 seconds, events for $eventsUntil ms, ready: $ready", async ({ eventsUntil, ready, ends, from, through }) => {
  vi.useFakeTimers();
  vi.setSystemTime(0);
  const wait = waitForWarmAttachmentReadiness({ graceMs: 5_000, replayMs: 60_000, progressAt: () => Math.min(Date.now(), eventsUntil), waitForConnection: async () => {},
    snapshot: async () => {
      while (ready && Date.now() < eventsUntil) await new Promise(resolve => { setTimeout(resolve, 50); });
      return { warmAttachReady: ready, warmAttachBlockers: ready ? [] : ["active_turn"] };
    } }).then(() => ["ready", Date.now()] as const, (error: Error) => [error.message, Date.now()] as const);
  await vi.advanceTimersByTimeAsync(100_000);
  const [end, at] = await wait;
  expect(end).toBe(ends);
  expect(at).toBeGreaterThanOrEqual(from);
  expect(at).toBeLessThanOrEqual(through);
});
