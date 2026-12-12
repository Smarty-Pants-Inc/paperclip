import { and, eq, sql } from "drizzle-orm";
import { activityLog, environmentLeases, issues, type Db } from "@paperclipai/db";
import { conflict, notFound } from "../errors.js";
import type { AuthorizationActor } from "./authorization.js";
import { assertCanonicalIssueAccessForActor } from "./headless-common.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { openReplacement, operatorReplacementSetting, publicReplacementReceipt, readOperatorReplacement,
  replacementLeaseFields, writeOperatorReplacement } from "./operator-replacement.js";
import { inspectReplacementSource, lockReplacementSource, noCompetingReplacementWork,
  type SourceIdentity } from "./operator-replacement-source.js";
import { IsolatedRepositorySourceBusy, withIndependentWorkspaceSourceLocks } from "./workspace-source-lock.js";

type Request = { issueId: string; expectedGeneration: string; expectedPackDigest: string; requestId: string };
type Intent = { kind: "inspect" } | { kind: "request"; body: Request } | { kind: "cancel"; requestId: string };

/** The original author sees the notice while the actual passive input receipt
 * still holds this comment. Starting the next run is not delivery. */
export async function replacementMessageSaved(db: Db, issue: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "assigneeAgentId" | "conversationAgentId" | "conversationSessionGeneration">, userId: string) {
  if (!issue.assigneeAgentId) return false;
  const [saved] = await db.execute(sql`select 1 from agent_wakeup_requests w
    join environment_leases l on l.company_id = w.company_id and l.issue_id = ${issue.id}
      and l.operator_replacement->>'runId' = w.payload->>'preDispatchSourceRunId'
      and l.operator_replacement->>'phase' = 'blocked' and l.operator_replacement->'noTurn' is not null
      and l.operator_replacement->>'actorId' = ${userId} and l.operator_replacement->>'agentId' = w.agent_id::text
    join issue_comments c on c.company_id = l.company_id and c.issue_id = l.issue_id and c.deleted_at is null
      and c.id::text = l.operator_replacement->>'commentId' and c.author_user_id = ${userId}
    where w.company_id = ${issue.companyId} and w.agent_id = ${issue.assigneeAgentId}
      and w.status = 'deferred_issue_execution' and w.run_id is null and w.payload->>'issueId' = ${issue.id}
      and w.idempotency_key = 'continuous-unanswered:' || (w.payload->>'preDispatchSourceRunId')
      and w.payload->'preDispatchInputOnly' = 'true'::jsonb and w.payload#>'{_paperclipWakeContext,wakeCommentIds}' ? c.id::text
      ${issue.conversationAgentId ? sql`and w.payload#>'{_paperclipWakeContext,conversationSessionGeneration}' = to_jsonb(${issue.conversationSessionGeneration}::integer)` : sql``}
    limit 1`);
  return Boolean(saved);
}

/** Never accept a new request by displacing the global slot's current owner.
 * Release only an expired, still unclaimed intent, under its own parents, in
 * the SAME transaction as acceptance. A refused POST rolls both writes back. */
async function clearExpiredSingleton(tx: Db, leaseId: string) {
  const [existing] = await tx.select({ id: environmentLeases.id, receipt: environmentLeases.operatorReplacement })
    .from(environmentLeases).where(openReplacement).limit(1);
  if (!existing || existing.id === leaseId) return;
  const move = readOperatorReplacement(existing.receipt);
  if (move?.phase !== "requested") throw conflict("operator_replacement_busy");
  const { lease } = await lockReplacementSource(tx, move);
  const locked = readOperatorReplacement(lease.operatorReplacement);
  if (locked?.phase !== "requested" || locked.requestId !== move.requestId) throw conflict("operator_replacement_busy");
  await writeOperatorReplacement(tx, lease, { ...locked, phase: "blocked", reason: "expired" },
    sql`${environmentLeases.expiresAt} <= clock_timestamp()`);
}

async function replay(tx: Db, source: SourceIdentity, actorId: string, body: Request) {
  const [row] = await tx.select().from(activityLog).where(eq(activityLog.id, body.requestId));
  if (!row) return null;
  if (row.action !== "environment_lease.replacement_requested" || row.entityType !== "environment_lease"
    || row.entityId !== source.sourceLeaseId || row.companyId !== source.companyId || row.actorType !== "user"
    || row.actorId !== actorId || row.details?.inputHash !== nativeSha256(body)) throw conflict("operator_replacement_id_conflict");
  return { status: 200, body: { requestId: body.requestId, issueId: source.issueId, sourceLeaseId: source.sourceLeaseId,
    phase: "requested", recoveryPending: false, publicationPending: false } };
}

export async function operatorReplacementRequest(db: Db, actor: AuthorizationActor, leaseId: string, intent: Intent) {
  const actorId = actor.userId;
  if (!actorId || actor.type !== "board" || actor.source !== "session" || !actor.isInstanceAdmin) throw notFound();
  const [row] = await db.select(replacementLeaseFields).from(environmentLeases).where(eq(environmentLeases.id, leaseId));
  if (!row?.issueId || !row.environmentId || !row.executionWorkspaceId || !row.heartbeatRunId
    || (intent.kind === "request" && row.issueId !== intent.body.issueId)) throw notFound();
  const previous = readOperatorReplacement(row.operatorReplacement);
  if (operatorReplacementSetting?.leaseId !== leaseId && previous?.actorId !== actorId) throw notFound();
  const source = { companyId: row.companyId, issueId: row.issueId, environmentId: row.environmentId,
    workspaceId: row.executionWorkspaceId, sourceRunId: row.heartbeatRunId, sourceLeaseId: row.id };
  const run = async (tx: Db) => {
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, source.companyId), eq(issues.id, source.issueId)));
    if (!issue) throw notFound();
    await assertCanonicalIssueAccessForActor(tx, actor, issue, intent.kind === "inspect" ? "issue:read" : "issue:comment");
    if (intent.kind === "request") {
      const original = await replay(tx, source, actorId, intent.body);
      if (original) return original;
      await clearExpiredSingleton(tx, leaseId);
    }
    const { task, lease } = await lockReplacementSource(tx, source);
    const current = readOperatorReplacement(lease.operatorReplacement);
    if (intent.kind === "cancel") {
      if (current?.actorId !== actorId || current.requestId !== intent.requestId) throw notFound();
      if (current.phase !== "requested") throw conflict("operator_replacement_not_cancellable");
      const cancelled = { ...current, phase: "blocked" as const, reason: "cancelled" };
      await writeOperatorReplacement(tx, lease, cancelled);
      return { status: 200, body: publicReplacementReceipt(cancelled) };
    }
    if (intent.kind === "request" && current) {
      const original = await replay(tx, source, actorId, intent.body);
      if (original) return original;
      throw conflict("operator_replacement_source_consumed");
    }
    const result = await inspectReplacementSource(tx, { task, lease, actorId });
    if (intent.kind === "inspect") {
      return { status: 200, body: { issueId: task.id, generation: "candidate" in result ? result.candidate.generation : null,
        expectedPackDigest: operatorReplacementSetting?.leaseId === leaseId ? operatorReplacementSetting.packDigest : null,
        eligible: "candidate" in result, reason: "reason" in result ? result.reason : null,
        receipt: current && current.actorId === actorId ? publicReplacementReceipt(current) : null } };
    }
    if ("reason" in result) throw conflict(`operator_replacement_${result.reason}`);
    const { candidate } = result;
    if (candidate.generation !== intent.body.expectedGeneration || candidate.packDigest !== intent.body.expectedPackDigest) {
      throw conflict("operator_replacement_generation_changed");
    }
    const requested = { ...candidate, requestId: intent.body.requestId };
    await writeOperatorReplacement(tx, lease, requested, noCompetingReplacementWork(source));
    return { status: 202, body: publicReplacementReceipt(requested) };
  };
  try {
    return await withIndependentWorkspaceSourceLocks(db, { companyId: row.companyId, issueIds: [source.issueId] },
      tx => run(tx as unknown as Db), true);
  } catch (error) {
    const pg = error as { code?: string; cause?: { code?: string } };
    if (error instanceof IsolatedRepositorySourceBusy || (pg.cause?.code ?? pg.code) === "23505") {
      throw conflict("operator_replacement_busy");
    }
    throw error;
  }
}
