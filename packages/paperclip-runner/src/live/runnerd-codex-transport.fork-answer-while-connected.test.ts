// Fork-only: the wait for the stop of a turn a replaced Runner left open counts
// only the time the Runner is connected, within an overall bound.
import { expect, it } from "vitest";
import { waitForAnswerWhileConnected } from "./runnerd-codex-transport.js";

/** Runs the wait on its own clock. `cutOff`: when the Runner has no connection. */
async function wait(options: { answeredAt?: number; cutOff?: readonly [number, number]; exitsAt?: number }) {
  let now = 0;
  const outcome = await waitForAnswerWhileConnected({
    answered: () => now >= (options.answeredAt ?? Infinity),
    connected: () => !options.cutOff || now < options.cutOff[0] || now >= options.cutOff[1],
    assertWaiting: async () => { if (now >= (options.exitsAt ?? Infinity)) throw new Error("exited"); },
    connectedMs: 30_000, totalMs: 600_000,
    waitStep: async maxDelayMs => { now += maxDelayMs; },
    now: () => now,
  }).then(() => "answered", (error: Error) => error.message);
  return { outcome, at: now };
}

it("gives a connected Runner 30 seconds to answer", async () => {
  expect(await wait({ answeredAt: 29_000 })).toEqual({ outcome: "answered", at: 29_000 });
  expect(await wait({})).toEqual({ outcome: "the runner did not answer in time", at: 30_000 });
});

it("does not count the minutes a Runner is cut off", async () => {
  expect(await wait({ cutOff: [5_000, 305_000], answeredAt: 306_000 })).toEqual({ outcome: "answered", at: 306_000 });
  // After it is back, it has what was left of its 30 seconds.
  const late = await wait({ cutOff: [5_000, 305_000] });
  expect(late.outcome).toBe("the runner did not answer in time");
  expect(late.at).toBeGreaterThanOrEqual(330_000);
  expect(late.at).toBeLessThanOrEqual(332_000);
});

it("ends after ten minutes when the Runner stays cut off, and at once when no answer can come", async () => {
  expect(await wait({ cutOff: [5_000, Infinity] })).toEqual({ outcome: "the runner did not answer in time", at: 600_000 });
  expect(await wait({ cutOff: [5_000, Infinity], exitsAt: 9_000 })).toEqual({ outcome: "exited", at: 9_000 });
});
