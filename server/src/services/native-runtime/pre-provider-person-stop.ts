import { and, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, type Db, type heartbeatRuns } from "@paperclipai/db";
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

const record = (value: unknown): Record<string, unknown> | null =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;

/** Ours (fork). A person's run-only Stop intent that was recorded, never
 * acknowledged, and dispatched nothing. */
export function isUnacknowledgedPersonRunOnlyStop(
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "nativeIssueId" | "resultJson">,
): boolean {
  const result = record(run.resultJson);
  if (!result || result.cancelledByActorType !== "user" ||
      typeof result.cancelledByUserId !== "string" || !result.cancelledByUserId) return false;
  const cancellation = record(result.nativeCancellation);
  if (!cancellation) return false;
  return cancellation.schema === "paperclip.native-cancellation.v1" &&
    cancellation.runId === run.id && cancellation.companyId === run.companyId &&
    typeof run.nativeIssueId === "string" && cancellation.issueId === run.nativeIssueId &&
    cancellation.scope === "run" && cancellation.reasonCode === "cancellation_run_only" &&
    cancellation.dispatchState !== "acknowledged" && cancellation.dispatched === false &&
    (cancellation.acknowledgementAuditId === undefined || cancellation.acknowledgementAuditId === null);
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
