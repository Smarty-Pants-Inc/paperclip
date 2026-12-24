import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { readRunCancellation } from "../run-cancellation.js";
import { hasPendingNativeRunStop } from "./native-cancellation-request.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { NATIVE_PROVIDER_PROCESS_EVENT_TYPES } from "./native-provider-process-event-types.js";

/** Ours (fork). Every durable event that can show provider work: the same set
 * restart recovery reads before treating a run as empty of provider turns. */
const PROVIDER_WORK_EVIDENCE_EVENT_TYPES = [
  ...NATIVE_PROVIDER_PROCESS_EVENT_TYPES,
  "turn.accepted",
  "turn.submitted",
  "turn.completed",
  "turn.failed",
  "turn.cancelled",
  "turn.interrupted",
  "tool.execution.started",
  "tool.execution.completed",
  "item.started",
  "item.completed",
] as const;

/** Ours (fork). A message that interrupts a run names a person too, but it is not
 * a Stop. Its source is saved only when the cancellation completes. While it is
 * pending, the code of its request is the only record. */
export function messageInterruptedRun(result: Record<string, unknown> | null): boolean {
  return result?.queuedCommentInterruptQueueId != null || result?.queuedCommentInterruptTarget != null ||
    result?.interruptionSource != null || parseObject(result?.startupCancellation).errorCode === "operator_interrupted";
}

/** Ours (fork). A person's run-only Stop that is recorded and still pending: it
 * dispatched nothing. A message that interrupted the run, a record without a
 * known state or with an acknowledgement, and a cancellation that names somebody
 * else are not one. */
export function isUnacknowledgedPersonRunOnlyStop(run: Parameters<typeof hasPendingNativeRunStop>[0]): boolean {
  const result = run.resultJson;
  if (result?.cancelledByActorType !== "user" || typeof result.cancelledByUserId !== "string" || !result.cancelledByUserId ||
      messageInterruptedRun(result) || parseObject(result.nativeCancellation).acknowledgementAuditId != null) return false;
  const cancellation = readRunCancellation(result);
  return (!cancellation || (cancellation.source === "operator" && cancellation.initiator.type === "user" &&
    cancellation.initiator.id === result.cancelledByUserId)) && hasPendingNativeRunStop(run);
}

/** Ours (fork). Keep the hold if the server requested a process, even
 * before sign-in. A local Runner can have work in its own journal then. */
export async function hasNativeProviderOrRunnerEvidence(
  tx: Pick<Db, "select">, run: { companyId: string; id: string; nativeIssueId: string | null },
): Promise<boolean> {
  const [providerEvent] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      inArray(heartbeatRunEvents.eventType, [...PROVIDER_WORK_EVIDENCE_EVENT_TYPES])))
    .limit(1);
  if (providerEvent || !run.nativeIssueId || await hasNativeExecutionStartEvidence(tx, run)) return true;
  // The controller journals commands before dispatch. A claim by itself is
  // not work, but a compacted or unreadable journal cannot rule work out.
  try {
    const journal = await loadNativeRunnerCheckpoint(tx, { companyId: run.companyId, issueId: run.nativeIssueId, runId: run.id });
    if (!journal) return false;
    const header = JSON.parse(journal.records.get("header")!);
    return header.state.compactedThroughControllerSeq != null || journal.workCommandIds.length > 0;
  } catch {
    return true;
  }
}
