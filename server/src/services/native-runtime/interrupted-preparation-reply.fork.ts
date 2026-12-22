import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests as wakes, completionContracts as contracts, heartbeatRuns as runs, issueComments as comments,
  nativeRunResults as results, type Db, type issues } from "@paperclipai/db";
import { agentRunWritesRevoked } from "../../agent-run-cancellation.js";
import { INTERRUPTED_PREPARATION_RETRY_MAX_ATTEMPTS, INTERRUPTED_PREPARATION_RETRY_REASON } from "../execution-recovery-attempt.js";
import { resolveHeartbeatRunResponse } from "../heartbeat-run-summary.js";
import { directHumanCommentCondition } from "../issue-participation.js";
import { NATIVE_ACCEPTED_OUTCOME_KEY, nativeSuccessfulTerminalCondition } from "./native-accepted-outcome.js";
import { directBoardWake, readBoundBoardFinal } from "./native-board-response-wait.js";
import { lockNativeGovernanceSources, pendingNativeGovernance } from "./native-governance.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

/** Reply only. The caller holds the coordinator and issue locks. The system
 * retry never inherits the user's identity, Board wait or replay authority. */
export async function readInterruptedPreparationReply(tx: Db, issue: typeof issues.$inferSelect, input: {
  runId: string; agentId: string; resultId: string; attempt: number;
}) {
  const { companyId, id: issueId } = issue;
  const { runId, agentId, attempt } = input;
  if (issue.conversationAgentId || issue.hiddenAt || issue.assigneeAgentId !== agentId || issue.assigneeUserId ||
      issue.originKind === "chat_channel" || issue.status !== "in_progress" ||
      (issue.executionRunId && issue.executionRunId !== runId) || (issue.checkoutRunId && issue.checkoutRunId !== runId) ||
      attempt < 1 || attempt > INTERRUPTED_PREPARATION_RETRY_MAX_ATTEMPTS) return null;

  // Every edge is proven in both directions: the actual run and its bound
  // wake name the same parent and attempt. Strict descent also excludes cycles.
  let id = runId;
  let sessionId: string | null = null;
  let contractId: string | null = null;
  let contractSha: string | null = null;
  for (let n = attempt; n >= 0; n--) {
    const [run] = await tx.select({ status: runs.status, resultJson: runs.resultJson,
      parent: runs.retryOfRunId, request: runs.wakeupRequestId, reason: runs.scheduledRetryReason,
      session: runs.nativeSessionId, contract: runs.completionContractId, digest: runs.completionContractSha256,
    }).from(runs).where(and(
      eq(runs.id, id), eq(runs.companyId, companyId), eq(runs.agentId, agentId), eq(runs.issueId, issueId),
      eq(runs.runtimeMode, "native"), eq(runs.nativeIssueId, issueId), eq(runs.scheduledRetryAttempt, n),
    )).for("share", { noWait: true });
    if (!run?.request || agentRunWritesRevoked(run) || nativeRunHasStopRequest(run.resultJson) ||
        run.resultJson?.personStop || run.resultJson?.pauseTurnStop || run.resultJson?.treeHoldTurnStop ||
        // A stalled turn's last words are not the reply that was asked for.
        run.resultJson?.stallTurnStop ||
        run.resultJson?.startupCancellation) return null;
    if (n === attempt) {
      if (run.status !== "running" && run.status !== "succeeded") return null;
      sessionId = run.session;
      contractId = run.contract;
      contractSha = run.digest;
    } else {
      const recovery = run.resultJson?.executionRecovery as Record<string, unknown> | undefined;
      if (run.status !== "failed" || recovery?.kind !== "bootstrap" || recovery.providerWorkStarted !== false) return null;
    }
    if (n > 0) {
      if (!run.parent || run.reason !== INTERRUPTED_PREPARATION_RETRY_REASON) return null;
      const [wake] = await tx.select({ payload: wakes.payload }).from(wakes).where(and(
        eq(wakes.id, run.request), eq(wakes.runId, id), eq(wakes.agentId, agentId), eq(wakes.companyId, companyId),
        eq(wakes.source, "automation"), eq(wakes.requestedByActorType, "system"), isNull(wakes.requestedByActorId),
      )).for("share", { noWait: true });
      if (wake?.payload?.issueId !== issueId || wake.payload.retryOfRunId !== run.parent ||
          wake.payload.retryReason !== run.reason || wake.payload.scheduledRetryAttempt !== n) return null;
      id = run.parent;
      continue;
    }
    if (run.parent || run.reason) return null;
    const [source] = await tx.select({ actor: wakes.requestedByActorId, payload: wakes.payload }).from(wakes)
      .where(directBoardWake({ companyId, issueId, agentId, runId: id }, run.request)).for("share", { noWait: true });
    if (!source?.actor || source.payload?.issueId !== issueId || typeof source.payload.commentId !== "string") return null;
    const [question] = await tx.select({ id: comments.id }).from(comments).where(and(
      eq(comments.companyId, companyId), eq(comments.issueId, issueId), sql`${comments.id}::text = ${source.payload.commentId}`,
      eq(comments.authorType, "user"), eq(comments.authorUserId, source.actor), directHumanCommentCondition(),
      isNull(comments.deletedAt), isNull(comments.sourceTrust),
      eq(comments.updatedAt, comments.createdAt), sql`btrim(${comments.body}) <> ''`,
      sql`${comments.createdAt} <= (select started_at from heartbeat_runs where id = ${id})`,
      sql`not exists (select 1 from issue_comments newer where newer.company_id = ${companyId} and newer.issue_id = ${issueId}
        and newer.author_type = 'user' and newer.created_by_run_id is null and newer.deleted_at is null
        and (newer.created_at, newer.id) > (${comments.createdAt}, ${comments.id}))`,
    )).for("share", { noWait: true });
    if (!question) return null;
  }
  if (!sessionId || !contractId || !contractSha) return null;
  const binding = { companyId, issueId, agentId, runId };
  await lockNativeGovernanceSources({ db: tx, companyId, issueId });
  if (await pendingNativeGovernance({ db: tx, ...binding, executionState: issue.executionState })) return null;
  const [accepted] = await tx.select({ turnId: results.turnId }).from(results).innerJoin(contracts, and(
    eq(contracts.id, results.completionContractId), eq(contracts.companyId, companyId),
    eq(contracts.issueId, issueId), eq(contracts.canonicalSha256, contractSha),
  )).where(and(
    eq(results.id, input.resultId), eq(results.runId, runId), eq(results.companyId, companyId), eq(results.issueId, issueId),
    eq(results.completionContractId, contractId), eq(results.schemaStatus, "accepted"),
    // Only done reports can have an accepted override. Never let one authorize a yielded reply.
    sql`not (${results.resultJson} ? ${NATIVE_ACCEPTED_OUTCOME_KEY})`,
    nativeSuccessfulTerminalCondition(results.resultJson),
    sql`${results.resultJson} @> '{"result":{"schema":"paperclip.run_result.v1","reportedWorkDisposition":"yielded",
      "continuation":{"kind":"response_wake"}},"terminal":{"reportedWorkDisposition":"yielded"}}'::jsonb`,
    sql`jsonb_typeof(${results.resultJson}#>'{result,continuation,idempotencyKey}') = 'string'`,
    sql`btrim(${results.resultJson}#>>'{result,continuation,idempotencyKey}') <> ''`,
    sql`${results.resultJson}#>'{result,attentionRequests}' = '[]'::jsonb`,
  )).for("share", { noWait: true });
  if (!accepted?.turnId) return null;
  const finalAgentMessage = await readBoundBoardFinal(tx, binding, sessionId, accepted.turnId);
  // Give the resolver no summary to fall back to. Only final prose can qualify.
  const reply = resolveHeartbeatRunResponse({ resultJson: null, finalAgentMessage });
  if (reply.decision.chosenSource !== "final_agent_message" || !reply.sourceText || !reply.text) return null;
  return { source: { agentId }, replyText: reply.text, sourceReplyText: reply.sourceText };
}
