import { createHash } from "node:crypto";
import { and, desc, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { isAgentDirectoryPreparationWait } from "./pre-dispatch-execution-evidence.js";
import { isPreDispatchExecutionWaitVerified } from "./pre-dispatch-execution-wait.js";

type Run = typeof heartbeatRuns.$inferSelect;

/** The server ended this run before any provider work and gave its request back: it waits for a run of its own again. */
export async function isUnstartedAttempt(tx: Db, run: Run): Promise<boolean> {
  const recovery = parseObject(run.resultJson?.executionRecovery);
  return run.errorCode === "workspace_busy"
    ? recovery.kind === "workspace_wait" && recovery.providerWorkStarted === false
    : isAgentDirectoryPreparationWait(run)
      || run.resultJson?.heldByPerson === true // The task was set aside first (person-set-aside.fork.ts).
      || (run.errorCode === "execution_reconciliation_required" && await isPreDispatchExecutionWaitVerified(tx, run));
}

/** A person's permission to go on after an ended run names the run that was made for the message. When that run ends
 * unstarted, its saved request makes another one. The permission goes with the request, in the transaction that makes the
 * new run, once that run's receipts are bound to it: it never names two runs, and never leaves a run that started, or one
 * whose request the new run doesn't answer. It is recorded for the message as it is now: its writer can have changed it while it waited.
 * When they took it back, the permission ends, and the new run only knows after which run it comes. */
export async function carryPermissionToNextRun(tx: Db, input: { companyId: string; issueId: string; runId: string }): Promise<void> {
  const [run] = await tx.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const explicit = parseObject(run?.contextSnapshot?.explicitUserContinuation);
  if (!run || typeof explicit.previousRunId !== "string") return;
  const permission = sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'`;
  const permitted = and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.status, "resolved"), sql`${permission}->>'previousRunId' = ${explicit.previousRunId}`,
    sql`${permission}->>'commentId' is not distinct from ${typeof explicit.commentId === "string" ? explicit.commentId : null}::text`);
  const [earlier] = await tx.select({ run: heartbeatRuns }).from(issueRecoveryActions).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, issueRecoveryActions.companyId), sql`${heartbeatRuns.id}::text = ${permission}->>'runId'`,
    eq(heartbeatRuns.agentId, run.agentId), sql`exists (select 1 from ${agentWakeupRequests}
      where ${agentWakeupRequests.id}::text = coalesce(${heartbeatRuns.resultJson}->>'returnedRequestId', ${heartbeatRuns.wakeupRequestId}::text)
      and ${agentWakeupRequests.companyId} = ${input.companyId} and ${agentWakeupRequests.runId} = ${run.id})`,
    eq(heartbeatRuns.status, "cancelled"), sql`${heartbeatRuns.id} <> ${run.id}`,
  )).where(permitted).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  if (!earlier || !await isUnstartedAttempt(tx, earlier.run)) return;
  const [comment] = typeof explicit.commentId === "string" ? await tx.select({ body: issueComments.body, updatedAt: issueComments.updatedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, input.companyId), sql`${issueComments.id}::text = ${explicit.commentId}`, isNull(issueComments.deletedAt))) : [];
  if (typeof explicit.commentId === "string" && !comment) {
    await tx.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'explicitUserContinuation'` })
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, run.id)));
    return;
  }
  const from = earlier.run.id, to = sql`to_jsonb(${run.id}::text)`;
  const renewed = JSON.stringify(comment ? { commentUpdatedAt: comment.updatedAt.toISOString(), commentBodyHash: createHash("sha256").update(comment.body).digest("hex") } : {});
  const freshAttempt = sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,freshAttemptRunId}' = ${from}`;
  const moved = sql`jsonb_set(${issueRecoveryActions.evidence}, '{explicitUserContinuation}', ${permission} || jsonb_build_object('runId', ${run.id}::text) || ${renewed}::jsonb)`;
  await tx.update(issueRecoveryActions).set({ updatedAt: new Date(),
    evidence: sql`case when ${freshAttempt} then jsonb_set(${moved}, '{systemRecovery,freshAttemptRunId}', ${to}) else ${moved} end`,
  }).where(and(permitted, sql`${permission}->>'runId' = ${from}`));
  // A message the person sent out of the queue has its own receipt beside it, which names the run as well.
  if (typeof explicit.queuedCommentInterruptId === "string") await tx.update(agentWakeupRequests).set({ runId: run.id, updatedAt: new Date(),
    payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{queuedCommentInterrupt,continuation,runId}', ${to}, false)`,
  }).where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.runId, from),
    eq(agentWakeupRequests.status, "coalesced"), sql`${agentWakeupRequests.id}::text = ${explicit.queuedCommentInterruptId}`));
}
