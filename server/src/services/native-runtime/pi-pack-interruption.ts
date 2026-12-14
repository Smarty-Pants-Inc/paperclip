import { isDeepStrictEqual } from "node:util";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, eq, isNotNull, isNull } from "drizzle-orm";
import type { DurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { piPackSelected, type PiPackDecision } from "./pi-pack-readmission.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";

/** Additional proof for an interrupted cold Pi handover. The caller has
 * already required the inherited checkpoint, no result or provider progress,
 * and an uncompacted journal ending in a completed suspension. */
export async function interruptedPackHandover(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "nativeIssueId" | "runnerProfileJson" | "resultJson">, inherited: string, journal: DurablePrpCheckpoint) {
  const decision = run.runnerProfileJson?.nativePiPackReadmission as (PiPackDecision & { state: string }) | undefined;
  if (!run.nativeIssueId || run.resultJson?.firstTurnDispatchCommitted || decision?.schema !== "paperclip.pi-pack-successor.v1"
      || !["pending", "interrupted"].includes(decision.state) || decision.targetRun !== run.id
      || decision.source?.runId !== inherited || decision.source.runnerInstanceId !== journal.recoveryEvidence.runnerInstanceId
      || decision.source.normalizedSessionId !== journal.recoveryEvidence.normalizedSessionId || !decision.grant?.threadId
      || (run.runnerProfileJson?.sessionCheckpoint as { providerSessionId?: unknown })?.providerSessionId !== decision.grant.threadId
      || journal.predecessor !== null || journal.workCommandIds.length !== 1) return false;
  // Cold run.attach is in workCommandIds. Only that exact completed handover
  // may be present; never a turn, tool, cancellation or fresh session.open.
  const commands = [...journal.records].filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value));
  const [attach] = commands.filter(command => command.type === "run.attach");
  if (attach?.commandId !== journal.workCommandIds[0] || attach.status !== "completed" ||
      !isDeepStrictEqual(attach.payload?.piPackReadmission, { ...decision.grant, source: decision.source, targetRun: run.id }) ||
      commands.some(command => command !== attach && !["session.snapshot", "runner.drain", "runner.suspend"].includes(command.type))) return false;
  const [target] = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(
      eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.nativeIssueId, run.nativeIssueId),
      eq(heartbeatRuns.nativeSessionId, decision.source.normalizedSessionId), eq(heartbeatRuns.runnerInstanceId, decision.source.runnerInstanceId),
      eq(heartbeatRuns.status, "failed"), isNotNull(heartbeatRuns.finishedAt), isNull(heartbeatRuns.sessionIdAfter),
      eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, run.nativeIssueId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, "native_pack_switch_interrupted"),
      isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId)));
  if (!target) return false;
  const [source] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(
      eq(heartbeatRuns.id, inherited), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, target.agentId),
      eq(heartbeatRuns.nativeIssueId, run.nativeIssueId), eq(heartbeatRuns.nativeSessionId, decision.source.normalizedSessionId),
      eq(heartbeatRuns.runnerInstanceId, decision.source.runnerInstanceId), eq(heartbeatRuns.status, "succeeded"),
      eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, run.nativeIssueId),
      eq(nativeRunFinalizations.phase, "committed"), isNotNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner)));
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, run.companyId),
    eq(environmentLeases.issueId, run.nativeIssueId), eq(environmentLeases.heartbeatRunId, run.id)));
  return !!source && leases.length === 1 && hasRemoteTerminationReceipt(leases[0])
    && piPackSelected(providerPackPathForEnvironment(leases[0].environmentId));
}
