// Fork: the last cold attachment owns the Runner files, but a rejected
// attachment never admitted a pack. Only the exact inherited provider writer
// can supply its saved model and pack receipt. Never search by model or digest.
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpointHeader, NATIVE_CHECKPOINT_HEADER_INSPECTION_MAX_BYTES } from "./native-runner-checkpoint.js";
import { workedAfter } from "./native-run-order.fork.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { suspendedModelRefusal } from "./startup-refusal-follower.js";

const identityFields = ["runId", "normalizedSessionId", "runnerInstanceId", "environmentLeaseId", "turnId", "itemId"] as const;

export async function piModelRefusalOwners(db: Db, binding: {
  companyId: string; agentId: string; issueId: string; runId: string;
}, refusedRunId: string, expected?: Record<string, unknown>) {
  const { companyId, agentId, issueId, runId } = binding;
  const journal = await suspendedModelRefusal(db, { companyId, issueId, runId: refusedRunId });
  if (!journal) return null;
  const attachment = inspectDurablePrpCheckpointHeader(journal.records.get("header") ?? "");
  if (!attachment || attachment.runId !== refusedRunId ||
      (expected && identityFields.some(key => attachment[key] !== expected[key]))) return null;
  const [current] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId),
    eq(heartbeatRuns.nativeSessionId, attachment.normalizedSessionId), eq(heartbeatRuns.id, runId)));
  if (!current) return null;
  // The refused run and its writer are before this run unless they worked after a turn of its own, whichever was made first.
  const before = await workedAfter(db, { companyId, runId, otherRunId: refusedRunId, ownTurn: true }) ? current.createdAt : new Date();
  const selection = { companyId, agentId, issueId, normalizedSessionId: attachment.normalizedSessionId,
    currentRunId: runId, beforeCreatedAt: before };
  const physical = await findNativeSessionResumeRun(db, { ...selection, includeProgressBarrier: true });
  if (physical?.id !== attachment.runId) return null;
  const writer = await findNativeSessionResumeRun(db, selection);
  // The last turn owns the session however it ended: the person's next message also goes on after a failed or a stopped one.
  if (!writer || writer.id === attachment.runId || !["succeeded", "failed", "cancelled"].includes(writer.status)
      || writer.supersededByFreshContinuation) return null;
  const header = await loadNativeRunnerCheckpointHeader(db, { companyId, issueId, runId: writer.id });
  const prior = header && Buffer.byteLength(header) <= NATIVE_CHECKPOINT_HEADER_INSPECTION_MAX_BYTES
    ? inspectDurablePrpCheckpointHeader(header) : null;
  if (!prior || prior.runId !== writer.id || prior.runnerInstanceId !== attachment.runnerInstanceId ||
      prior.environmentLeaseId !== attachment.environmentLeaseId ||
      prior.normalizedSessionId !== attachment.normalizedSessionId) return null;
  return { writer: { ...prior }, saved: writer.runnerProfileJson, checkpoint: journal };
}
