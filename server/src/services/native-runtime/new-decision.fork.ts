import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { submitsNoTaskOpening } from "../execution-continuation.js";

/** A decision's time comes from the server's clock, a run's from the database's. */
const CLOCKS_APART_MS = 5 * 60_000;

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const recordedAt = (entry: { decision: unknown }) => record(entry.decision).recordedAt;
const keyOf = (entry: { recoveryActionId: string; decision: unknown }) => JSON.stringify([entry.recoveryActionId, recordedAt(entry) ?? null]);

/**
 * Ours: whether the task has a decision after a repaired start (the wake's recovery outcomes) that this conversation was not told of. Only the
 * full framing holds them, so a new one brings that framing once, and the short turn is prepared only when it leaves none out. Then it
 * never matters which of the two forms the Runner sent, or how many servers had the run: no record of that is needed.
 *
 * The conversation was told of those that its last turn was prepared with, if that turn ended well. The wake holds only the newest decisions
 * within a limit: an old one that comes back into that window is not new, as little as the full framing would have named it before.
 */
export function hasNewDecision(
  outcomes: NonNullable<ExecutionContinuationEnvelope["recoveryOutcomes"]>,
  /** As findNativeSessionResumeRun reads it, with the decisions its turn was prepared with. */
  previousRun: { status: string; createdAt: Date; contextSnapshot: unknown },
): boolean {
  if (!outcomes.length) return false;
  if (previousRun.status !== "succeeded" || submitsNoTaskOpening(previousRun.contextSnapshot)) return true;
  const before = record(previousRun.contextSnapshot).recoveryOutcomes;
  const told = new Set((Array.isArray(before) ? before as typeof outcomes : []).map(keyOf));
  return outcomes.some(entry => !told.has(keyOf(entry))
    && !(Date.parse(String(recordedAt(entry))) < previousRun.createdAt.getTime() - CLOCKS_APART_MS));
}
