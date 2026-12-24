import { and, eq, inArray, isNull } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { startedAfter } from "./native-run-order.fork.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./provider-event-types.fork.js";

/** Fork: a start that fell while Pi opened the saved conversation. Its own settled rows say so, and no turn, provider
 * event or result of it exists: the conversation is where the last good turn left it. */
export async function fellOpeningConversation(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; normalizedSessionId: string; runId: string; runnerInstanceId?: string;
}): Promise<boolean> {
  const { companyId, issueId, runId } = input;
  if (!isUuidLike(runId)) return false;
  const [failed] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), isNull(nativeRunFinalizations.resultId),
      isNull(nativeRunFinalizations.leaseOwner)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId), eq(heartbeatRuns.id, runId),
      input.runnerInstanceId ? eq(heartbeatRuns.runnerInstanceId, input.runnerInstanceId) : undefined,
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.driverKind, "pi_rpc"), eq(heartbeatRuns.status, "failed"),
      eq(heartbeatRuns.errorCode, NATIVE_PROVIDER_CRASH_HOLD_CAUSE)));
  const crash = failed?.detail?.providerCrash as { failedStage?: unknown } | undefined;
  if (crash?.failedStage !== "thread_open" || failed?.detail?.providerEventsExist !== false) return false;
  // Includes both acceptance events and every progress event, in this company only.
  return !await providerWorkedFor(db, { companyId, runId });
}

/** Whether the provider did anything for this run. Asked while it ends, when its own rows may not be settled yet. */
export async function providerWorkedFor(db: Pick<Db, "select">, { companyId, runId }: { companyId: string; runId: string }): Promise<boolean> {
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  return !!event || !!result;
}

/** `fellOpeningConversation` for a run of which only the id is at hand. */
export async function runFellOpeningConversation(db: Pick<Db, "select">, { companyId, runId }: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId, agentId: heartbeatRuns.agentId, normalizedSessionId: heartbeatRuns.nativeSessionId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  const { issueId, normalizedSessionId } = run ?? {};
  return Boolean(issueId && normalizedSessionId) && fellOpeningConversation(db, { companyId, runId, agentId: run!.agentId, issueId: issueId!, normalizedSessionId: normalizedSessionId! });
}

/** The orders that end a Runner, in the order the controller gives them. */
export const ENDING_ORDERS = ["runner.drain", "runner.suspend"];

/** Fork: a fallen start that ended in order is saved like any other, so the copy a new box is filled from holds its
 * Runner state beside the untouched conversation. Its own journal belongs to that copy, not the last good turn's. A turn
 * that came after the fallen start is not in that copy. */
export async function savedFallenStart(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; normalizedSessionId: string; goodRunId: string; runnerInstanceId: string | null;
}) {
  const { companyId, issueId } = input;
  const [saved] = await db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, nativeHarnessBackups.runId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId)))
    .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")));
  if (!saved || saved.runId === input.goodRunId || !input.runnerInstanceId
    || !await startedAfter(db, { companyId, runId: input.goodRunId, otherRunId: saved.runId })
    || !await fellOpeningConversation(db, { ...input, runId: saved.runId, runnerInstanceId: input.runnerInstanceId })) return null;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: saved.runId });
  if (!journal || journal.predecessor || journal.recoveryEvidence.runnerInstanceId !== input.runnerInstanceId
    || journal.recoveryEvidence.normalizedSessionId !== input.normalizedSessionId) return null;
  const commands = [...journal.records].filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value) as { type?: string; status?: string });
  return commands.length === 3 && commands.every(({ type, status }) => type === "run.attach" ? status === "failed"
    : ENDING_ORDERS.includes(type ?? "") && status === "completed") ? journal : null;
}
