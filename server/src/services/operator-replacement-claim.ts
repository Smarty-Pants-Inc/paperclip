import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, environments, heartbeatRuns, type Db, type issues } from "@paperclipai/db";
import { currentControllerProcessStamp } from "./controller-process-identity.js";
import { qualifyingReplacementComment } from "./operator-replacement-admission.js";
import { lockReplacementLease, openReplacement, readOperatorReplacement, writeOperatorReplacement,
  type OperatorReplacement } from "./operator-replacement.js";
import { inspectReplacementSource, lockReplacementSource, noCompetingReplacementWork } from "./operator-replacement-source.js";
import type { prepareHeartbeatSession } from "./heartbeat/session-preparation.js";

export async function pendingReplacement(db: Db, companyId: string, issueId: string, runId: string) {
  const [source] = await db.select({ move: environmentLeases.operatorReplacement }).from(environmentLeases)
    .where(and(openReplacement, eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId)));
  const move = readOperatorReplacement(source?.move);
  if (move?.phase !== "requested") return null;
  if (!await qualifyingReplacementComment(db, { move, runId })) {
    await rejectPendingReplacement(db, move, "ineligible_dispatch");
    return null;
  }
  return move;
}

export async function rejectPendingReplacement(db: Db, move: OperatorReplacement, reason: string) {
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const { lease } = await lockReplacementSource(tx, move);
    const current = readOperatorReplacement(lease.operatorReplacement);
    if (current?.phase === "requested" && current.requestId === move.requestId) {
      await writeOperatorReplacement(tx, lease, { ...current, phase: "blocked", reason });
    }
  });
}

/** After the ordinary session decision, outside the reservation transaction.
 * A refused move is not a refused user turn. No part of this starts a worker. */
export async function prepareReplacementClaim(db: Db, move: OperatorReplacement | null, input: {
  runId: string; environmentId?: string | null; session: Awaited<ReturnType<typeof prepareHeartbeatSession>>;
  env: Record<string, string | undefined>; fresh: boolean;
}) {
  if (!move) return undefined;
  const { session } = input;
  // Name the first failed check: a refusal consumes the source.
  let reason: string | null = input.fresh ? "session_fresh"
    : input.environmentId !== move.environmentId ? "session_environment"
    : session.resetTaskSession ? "session_reset"
    : !session.taskSessionCredentialCompatible ? "session_credential"
    : session.taskResumeSessionId !== move.sessionId ? "session_resume_id"
    : session.taskSessionForRun?.lastRunId !== move.sourceRunId ? "session_last_run"
    : !await qualifyingReplacementComment(db, { move, runId: input.runId, configured: true }) ? "comment_not_ordinary" : null;
  if (!reason) {
    reason = "controller_evidence_unavailable";
    try {
      const { inspectReplacementController } = await import("./native-runtime/native-session-executor.js");
      const evidence = await inspectReplacementController(db, move, input.env);
      if (!("refused" in evidence)) return { move, ...evidence };
      reason = evidence.refused;
    } catch (error) {
      // A missing archive, unreadable root or invalid mandatory manifest is
      // never a reason to select a different artifact or reset the session.
      const code = error instanceof Error ? /^[a-z][a-z0-9_]{0,80}/.exec(error.message)?.[0] : undefined;
      reason = code ? `controller_error_${code}` : "controller_evidence_unavailable";
    }
  }
  await rejectPendingReplacement(db, move, reason);
  return undefined;
}
export type ReplacementPreparation = NonNullable<Awaited<ReturnType<typeof prepareReplacementClaim>>>;

export function preparingReplacementOwner(move: OperatorReplacement, runId: string) {
  return sql`exists (select 1 from heartbeat_runs owner where owner.id = ${runId} and owner.company_id = ${move.companyId}
    and owner.agent_id = ${move.agentId} and owner.status = 'running' and owner.runtime_mode = 'legacy'
    and owner.execution_stage = 'preparing' and owner.controller_boot_id = ${move.controllerBootId}
    and owner.controller_process = ${JSON.stringify(currentControllerProcessStamp())}::jsonb
    and owner.controller_lease_expires_at > clock_timestamp()
    and owner.result_json->'startupCancellation' is null and owner.result_json->'nativeCancellation' is null)`;
}

/** Called with company and issue locked, BEFORE locking run/workspace. */
export async function lockPreparingReplacement(tx: Db, input: {
  companyId: string; issueId: string; environmentId: string; runId: string; workspaceId: string | null;
}) {
  const [open] = await tx.select({ move: environmentLeases.operatorReplacement }).from(environmentLeases)
    .where(and(openReplacement, eq(environmentLeases.companyId, input.companyId),
      sql`(${environmentLeases.issueId} = ${input.issueId} or ${environmentLeases.executionWorkspaceId} = ${input.workspaceId})`));
  const move = readOperatorReplacement(open?.move);
  if (!move || move.phase !== "requested") return null;
  await tx.select({ id: environments.id }).from(environments).where(eq(environments.id, move.environmentId)).for("update");
  await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    inArray(heartbeatRuns.id, [move.sourceRunId, input.runId]))).orderBy(heartbeatRuns.id).for("update");
  return move;
}

/** Under the same transaction that changes writerRunId. The final statement
 * re-scans visible work: a different wake is not input for this move. */
export async function claimReservedReplacement(tx: Db, input: {
  pending: OperatorReplacement; prepared?: ReplacementPreparation; task: typeof issues.$inferSelect;
  workspaceId: string; environmentId: string; epoch: number; runId: string; changed: boolean;
}) {
  const { pending, prepared, task, runId } = input;
  const lease = await lockReplacementLease(tx, pending.companyId, pending.sourceLeaseId);
  const move = readOperatorReplacement(lease.operatorReplacement);
  if (move?.phase !== "requested" || move.requestId !== pending.requestId) return;
  const reject = (reason: string) => writeOperatorReplacement(tx, lease, { ...move, phase: "blocked", reason });
  if (input.changed || !prepared || move.requestId !== prepared.move.requestId || move.issueId !== task.id
    || move.workspaceId !== input.workspaceId || move.environmentId !== input.environmentId || move.epoch + 1 !== input.epoch) {
    await reject("workspace_changed");
    return;
  }
  const facts = await inspectReplacementSource(tx, { task, lease, actorId: move.actorId, runId });
  if ("reason" in facts) { await reject(facts.reason); return; }
  const comment = await qualifyingReplacementComment(tx, { move, runId, configured: true });
  if (!comment) { await reject("pending_input_changed"); return; }
  const { binding, previous, target, sourceAck } = prepared;
  const guard = and(preparingReplacementOwner(move, runId), noCompetingReplacementWork(move, runId));
  try {
    await writeOperatorReplacement(tx, lease, { ...move, ...comment, phase: "claimed", runId,
      binding, previous, target, sourceAck, epoch: input.epoch }, guard);
  } catch (error) {
    if (!(error instanceof Error) || error.message !== "operator_replacement_generation_changed") throw error;
    await reject("changed_before_reservation");
  }
}
