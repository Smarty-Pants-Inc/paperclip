import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
// The session resume reads this file's key, and that is loaded early: nothing but canonical.js may be imported here.
import { nativeSha256 } from "./canonical.js";

type Decisions = NonNullable<ExecutionContinuationEnvelope["recoveryOutcomes"]>;
type PreviousRun = { status: string; runnerProfileJson: unknown };

/**
 * Ours: whether the task has a decision after a repaired start (the wake's recovery outcomes) that this conversation was not told of. Only the
 * full framing holds them, so a new one brings that framing once, and the short turn is prepared only when it leaves none out. Then it
 * never matters which of the two forms the Runner sent, or how many servers had the run.
 *
 * Each run keeps the digests of the decisions in its wake: the newest ones, eight at most, and those of the wake's own that are older, eight at
 * most. The conversation knows them once the run ended well. A run of an older server has no such list and could leave a decision out without a word, so it proves nothing. Neither
 * does a decision's age: its time comes from another clock. In doubt the full framing comes, once.
 */
export const TOLD_DECISIONS_KEY = "nativeToldDecisions";
export const decisionDigests = (decisions: Decisions) => decisions.map(decision => nativeSha256(decision));

const toldBy = (run: PreviousRun | null): string[] | null => {
  const told = run?.status === "succeeded" ? (run.runnerProfileJson as Record<string, unknown> | null)?.[TOLD_DECISIONS_KEY] : null;
  return Array.isArray(told) ? told as string[] : null;
};

export function hasNewDecision(digests: string[], previousRun: PreviousRun): boolean {
  const told = toldBy(previousRun);
  return digests.some(digest => !told?.includes(digest));
}

/** What a run records: the decisions in its wake, or, when it submits no task opening (a session control), what its predecessor recorded. */
export const toldDecisionsToRecord = (digests: string[], sendsNoOpening: boolean, previousRun: PreviousRun | null) =>
  sendsNoOpening ? toldBy(previousRun) : digests;
