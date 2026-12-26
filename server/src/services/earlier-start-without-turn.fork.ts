import { posix } from "node:path";
import { and, eq, inArray, or } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, toolInvocations,
  type environmentLeases, type Db } from "@paperclipai/db";
import { claimedAdapterType } from "./conversation-continuation.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./native-runtime/provider-event-types.fork.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";

type Run = typeof heartbeatRuns.$inferSelect;
const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** Fork: whether a folder of a sandbox lies inside another one of it. */
export function liesInside(inner: string, outer: string): boolean {
  const [a, b] = [inner, outer].map(path => `${posix.resolve("/", path).replace(/\/$/, "")}/`);
  return a !== b && a!.startsWith(b!);
}

/**
 * Fork: whether an ended run that had this sandbox before never had a turn there. It then left no work that a save could lose, so it
 * needs no save of its own. A missing record is never the proof. One of these has to say it:
 *
 * - The run's own row, for a start that ended while it was being prepared. The server chooses the Runner, names the conversation and
 *   makes the coordinator's row in one transaction, and only a claimed coordinator starts a Runner. This row still stands before that
 *   transaction, and whoever ended the run wrote down that no provider work had begun, or that it stopped before that choice.
 * - The settled coordinator's row, for a start that came further: it was never claimed, asked for no Runner, or its Runner never got a turn.
 *
 * Any trace of a Runner, a provider or a tool contradicts the first, and any trace of a turn the second.
 */
export async function neverHadTurn(db: Db, run: Run, lease: Pick<typeof environmentLeases.$inferSelect, "issueId">): Promise<boolean> {
  const ofRun = { companyId: run.companyId, runId: run.id };
  const [coordinator] = await db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)));
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    coordinator ? inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES)
      : or(executionStartedEventPredicate(), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES)))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  const [tool] = await db.select({ id: toolInvocations.id }).from(toolInvocations).where(and(
    eq(toolInvocations.companyId, run.companyId), eq(toolInvocations.runId, run.id))).limit(1);
  const outcome = object(run.resultJson), profile = object(run.runnerProfileJson), recovery = object(outcome.executionRecovery);
  if (event || result || tool || run.sessionIdAfter !== null || outcome.firstTurnDispatchCommitted != null || recovery.providerWorkStarted === true) return false;
  if (!coordinator) {
    const [journal] = await db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
      eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
    return !journal && run.runtimeMode === "legacy" && run.runtimeModeResolvedAt === null && claimedAdapterType(run) === "paperclip_runner"
      && (run.issueId ?? run.contextSnapshot?.issueId) === lease.issueId && run.nativeIssueId === null && run.nativeSessionId === null && run.processPid === null && run.processGroupId === null
      && run.processStartedAt === null && ["sessionCheckpoint", "nativeExecutionInput", "nativeWorkspaceSync"].every(key => profile[key] == null)
      && (recovery.providerWorkStarted === false || object(outcome.startupCancellation).beforeNativeSelection === true);
  }
  if (run.runtimeMode !== "native" || run.nativeIssueId !== lease.issueId || coordinator.issueId !== lease.issueId || coordinator.leaseOwner
    || coordinator.phase !== "terminal_failure" || coordinator.resultId || object(coordinator.failureDetail).providerEventsExist === true) return false;
  // These also load from the queue's startup graph.
  const { readFailedBeforeProviderTurnRecord } = await import("./native-runtime/failed-before-provider-turn.js");
  const { startNeverClaimed } = await import("./native-runtime/never-claimed-start.fork.js");
  const { nativeRunAskedForNoRunner } = await import("./native-runtime/stopped-before-runner.fork.js");
  const { attachmentNeverLeft } = await import("./native-runtime/undelivered-attachment.fork.js");
  const { runFellOpeningConversation } = await import("./native-runtime/fallen-start.fork.js");
  const { isCancelledNativeStartup } = await import("./cancelled-native-startup.js");
  return readFailedBeforeProviderTurnRecord(profile) !== null || await startNeverClaimed(db, ofRun) || await nativeRunAskedForNoRunner(db, ofRun)
    || await attachmentNeverLeft(db, ofRun) || await runFellOpeningConversation(db, ofRun) || await isCancelledNativeStartup(db, run, coordinator);
}
