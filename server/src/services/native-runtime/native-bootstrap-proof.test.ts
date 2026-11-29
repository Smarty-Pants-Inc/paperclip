import { describe, expect, it } from "vitest";
import { attemptLaunchesFreshBootstrap, runnerdStateHasNoProviderTurn, runnerdStateIsIncompleteBootstrap,
  runnerdStateIsUnconnectedBootstrap, runnerdStateIsOpenedSessionBeforeTurn } from "./native-bootstrap-proof.js";

// Keep reason: a shortened journal can never authorize replacement of a conversation as fresh bootstrap.
it("refuses every bootstrap proof when durable compaction marks hidden work", () => {
  const state = { schema: "paperclip.runner.durable.control-plane-state.v1", connectionCount: 0,
    commands: [], committedEvents: [], ackedSourceSeq: 0, compactedCommandCount: 372, highestCompactedControllerSeq: 373 };
  expect(runnerdStateIsUnconnectedBootstrap(state)).toBe(false);
  expect(runnerdStateIsIncompleteBootstrap(state)).toBe(false);
  expect(runnerdStateHasNoProviderTurn(state)).toBe(false);
  expect(runnerdStateIsOpenedSessionBeforeTurn(state, {}, { localProcesses: true, processGone: () => true })).toBe(false);
});

describe("attemptLaunchesFreshBootstrap", () => {
  it("accepts a first attempt", () => {
    expect(attemptLaunchesFreshBootstrap(undefined)).toBe(true);
    expect(attemptLaunchesFreshBootstrap(null)).toBe(true);
  });

  // The restart stops and quarantines the unfinished bootstrap, then launches a
  // new one on the same run. A transient endpoint failure of that new bootstrap
  // is as retryable as one on a first attempt.
  it("accepts a same-run restart of an incomplete bootstrap", () => {
    expect(attemptLaunchesFreshBootstrap({ kind: "bootstrap_incomplete" })).toBe(true);
  });

  it.each(["reattach_existing_runner", "reattach_remote_runner", "resume_dead_runner"])(
    "refuses a %s recovery, which continues an existing Runner or provider session",
    kind => { expect(attemptLaunchesFreshBootstrap({ kind })).toBe(false); },
  );
});
