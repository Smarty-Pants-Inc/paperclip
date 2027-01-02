import { instancePublicOrigin, mayContainInventedHostLink, relativizeInventedHostLinks } from "../agent-invented-host-links.js";
import { redactCurrentUserText } from "../../log-redaction.js";
import { instanceSettingsService } from "../instance-settings.js";
import { redactNativeReplyText } from "../../redaction.js";
import { withoutRefusedMentions } from "../agent-interaction-policy.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { directHumanCommentCondition } from "../issue-participation.js";
import { and, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests,
  approvals,
  companies,
  completionContracts,
  heartbeatRuns,
  heartbeatRunEvents,
  issueApprovals,
  issueComments,
  issueRecoveryActions,
  issues,
  issueThreadInteractions,
  nativeRunFinalizations,
  nativeRunResults,
  statusDecisions,
  statusDecisionEffects,
  type Db,
} from "@paperclipai/db";
import { extractAgentMentionIds } from "@paperclipai/shared";
import { acceptedFirstTurnCommentIdsSql, acceptedResultCitesCommentSql, readAndCitedCommentSql } from "../queued-comment-delivery.js";
import { nativeSha256 } from "./canonical.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { acknowledgedSteering } from "./native-steered-chat-replies.js";
import { NATIVE_RESPONSE_WAKE_WAITING_REASON } from "./status-arbiter.js";
import { isConversation } from "../agent-conversations.js";
import { completedPlanProposalIds, findHeartbeatRunCompletionComment, readCompletedAssistantMessageCandidate, resolveHeartbeatRunResponse, selectHeartbeatRunFinalAgentMessage } from "../heartbeat-run-summary.js";

const flat = (text: string) => text.replace(/\s+/g, " ").trim();

type Binding = {
  companyId: string;
  issueId: string;
  runId: string;
  agentId: string;
};
function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

const COMMENT_WAKE_REASONS = ["issue_commented", "issue_reopened_via_comment"];

/** Match only the wake directly admitted for this run, not copied wake context.
 * A wake that waited first is still that wake: promotion replaces its reason, and
 * its own saved context keeps the comment reason. A message saved back to the
 * task's queue (a handed-back one) has the source "issue". */
export function directBoardWake(binding: Binding, requestId: string | typeof heartbeatRuns.wakeupRequestId) {
  return and(
    eq(agentWakeupRequests.id, requestId),
    eq(agentWakeupRequests.companyId, binding.companyId),
    eq(agentWakeupRequests.agentId, binding.agentId),
    eq(agentWakeupRequests.runId, binding.runId),
    inArray(agentWakeupRequests.source, ["automation", "issue"]),
    or(
      inArray(agentWakeupRequests.reason, COMMENT_WAKE_REASONS),
      and(
        eq(agentWakeupRequests.reason, "issue_execution_promoted"),
        inArray(sql`${agentWakeupRequests.payload}->'_paperclipWakeContext'->>'wakeReason'`, COMMENT_WAKE_REASONS),
      ),
    ),
    eq(agentWakeupRequests.requestedByActorType, "user"),
  );
}

/** A server-issued decision receipt, never a caller/context-supplied grant. */
export interface NativeBoardResponseWaitSource extends Binding {
  schema: "paperclip.native_board_response_wait.v1";
  wakeupRequestId: string;
  sourceCommentId: string;
  sourceUserId: string;
  sourceSha256: string;
  resultId: string;
  resultSha256: string;
  contractId: string;
  contractSha256: string;
}

export type NativeBoardResponseWaitOrigin = Omit<
  NativeBoardResponseWaitSource,
  "schema" | "sourceSha256"
> & {
  schema: "paperclip.native_board_response_wait_origin.v1";
};

/**
 * Denial-only provenance: an accepted response to a direct user comment asks
 * for the next response, not an automatic replay. It remains passive if its
 * source was edited/deleted/superseded. This never authorizes presentation or
 * a new run; those still need current source/assignment checks.
 */
export async function readNativeBoardResponseWaitOrigin(
  db: Db,
  binding: Binding,
  locked = false,
): Promise<NativeBoardResponseWaitOrigin | null> {
  const query = db
    .select({
      run: heartbeatRuns,
      wake: agentWakeupRequests,
      result: nativeRunResults,
      contract: completionContracts,
    })
    .from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, directBoardWake(binding, heartbeatRuns.wakeupRequestId))
    .innerJoin(
      nativeRunFinalizations,
      and(
        eq(nativeRunFinalizations.runId, binding.runId),
        eq(nativeRunFinalizations.companyId, binding.companyId),
        eq(nativeRunFinalizations.issueId, binding.issueId),
      ),
    )
    .innerJoin(
      nativeRunResults,
      and(
        eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.runId, binding.runId),
        eq(nativeRunResults.companyId, binding.companyId),
        eq(nativeRunResults.issueId, binding.issueId),
        eq(
          nativeRunResults.completionContractId,
          heartbeatRuns.completionContractId,
        ),
        eq(nativeRunResults.schemaStatus, "accepted"),
      ),
    )
    .innerJoin(
      completionContracts,
      and(
        eq(completionContracts.id, heartbeatRuns.completionContractId),
        eq(completionContracts.companyId, binding.companyId),
        eq(completionContracts.issueId, binding.issueId),
      ),
    )
    .where(
      and(
        eq(heartbeatRuns.id, binding.runId),
        eq(heartbeatRuns.companyId, binding.companyId),
        eq(heartbeatRuns.agentId, binding.agentId),
        eq(heartbeatRuns.nativeIssueId, binding.issueId),
        eq(heartbeatRuns.runtimeMode, "native"),
      ),
    )
    .limit(1);
  const [row] = await (locked ? query.for("share", { noWait: true }) : query);
  if (
    !row ||
    !row.wake.requestedByActorId ||
    row.contract.canonicalSha256 !== row.run.completionContractSha256
  )
    return null;
  const payload = record(row.wake.payload);
  if (
    payload.issueId !== binding.issueId ||
    typeof payload.commentId !== "string" ||
    !/^[a-f0-9-]{36}$/i.test(payload.commentId)
  )
    return null;
  const result = record(record(row.result.resultJson).result);
  const terminal = record(record(row.result.resultJson).terminal);
  const continuation = record(result.continuation);
  if (
    result.schema !== "paperclip.run_result.v1" ||
    result.reportedWorkDisposition !== "yielded" ||
    continuation.kind !== "response_wake" ||
    typeof continuation.idempotencyKey !== "string" ||
    !continuation.idempotencyKey.trim() ||
    terminal.runTerminalState !== "succeeded" ||
    terminal.turnTerminalState !== "completed" ||
    terminal.reportedWorkDisposition !== "yielded" ||
    !Array.isArray(result.attentionRequests) ||
    result.attentionRequests.length !== 0
  )
    return null;
  return {
    schema: "paperclip.native_board_response_wait_origin.v1",
    companyId: binding.companyId,
    issueId: binding.issueId,
    runId: binding.runId,
    agentId: binding.agentId,
    wakeupRequestId: row.wake.id,
    sourceCommentId: payload.commentId,
    sourceUserId: row.wake.requestedByActorId,
    resultId: row.result.id,
    resultSha256: row.result.canonicalSha256,
    contractId: row.contract.id,
    contractSha256: row.contract.canonicalSha256,
  };
}

/**
 * Only an unchanged, directly admitted Board comment can make response_wake a
 * passive wait. Context snapshots, model prose and automatic retry ancestry do
 * not grant this exception. In the committer the issue is already locked; use
 * NOWAIT for child rows to avoid reversing a concurrent wake/comment lock order.
 */
export async function readNativeBoardResponseWaitSource(
  db: Db,
  binding: Binding,
  locked = false,
): Promise<{ source: NativeBoardResponseWaitSource; summary: string; parts: string[] } | null> {
  const runQuery = db
    .select()
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.id, binding.runId),
        eq(heartbeatRuns.companyId, binding.companyId),
        eq(heartbeatRuns.agentId, binding.agentId),
        eq(heartbeatRuns.nativeIssueId, binding.issueId),
        eq(heartbeatRuns.runtimeMode, "native"),
      ),
    )
    .limit(1);
  const [run] = await (locked
    ? runQuery.for("share", { noWait: true })
    : runQuery);
  if (!run?.wakeupRequestId || !run.completionContractId || !run.startedAt)
    return null;
  const wakeQuery = db
    .select()
    .from(agentWakeupRequests)
    .where(directBoardWake(binding, run.wakeupRequestId))
    .limit(1);
  const [wake] = await (locked
    ? wakeQuery.for("share", { noWait: true })
    : wakeQuery);
  const payload = record(wake?.payload);
  if (
    !wake?.requestedByActorId ||
    payload.issueId !== binding.issueId ||
    typeof payload.commentId !== "string" ||
    !/^[a-f0-9-]{36}$/i.test(payload.commentId)
  )
    return null;
  if (!(await isAnswerableTask(db, binding))) return null;
  const commentQuery = db
    .select()
    .from(issueComments)
    .where(
      and(
        eq(issueComments.id, payload.commentId),
        eq(issueComments.authorUserId, wake.requestedByActorId),
        unchangedPersonComment(binding),
        sql`${issueComments.createdAt} <= (select started_at from heartbeat_runs where id = ${run.id})`,
      ),
    )
    .limit(1);
  const [comment] = await (locked
    ? commentQuery.for("share", { noWait: true })
    : commentQuery);
  if (!comment?.body.trim()) return null;
  if (await hasNewerCauseOrGate(db, binding, comment.id)) return null;
  const reply = await readAcceptedReply(db, binding, run);
  if (!reply) return null;
  const { accepted } = reply;
  return {
    source: {
      schema: "paperclip.native_board_response_wait.v1",
      companyId: binding.companyId,
      issueId: binding.issueId,
      runId: binding.runId,
      agentId: binding.agentId,
      wakeupRequestId: wake.id,
      sourceCommentId: comment.id,
      sourceUserId: wake.requestedByActorId,
      sourceSha256: nativeSha256({
        id: comment.id,
        userId: comment.authorUserId,
        body: comment.body,
      }),
      resultId: accepted.result.id,
      resultSha256: accepted.result.canonicalSha256,
      contractId: accepted.contract.id,
      contractSha256: accepted.contract.canonicalSha256,
    },
    summary: reply.summary,
    parts: reply.parts,
  };
}

/** The task still waits on this agent's answer: its own, at work, with no execution stage pending. */
async function isAnswerableTask(db: Db, binding: Binding): Promise<boolean> {
  const [issue] = await db
    .select()
    .from(issues)
    .where(
      and(
        eq(issues.id, binding.issueId),
        eq(issues.companyId, binding.companyId),
        eq(issues.assigneeAgentId, binding.agentId),
        eq(issues.status, "in_progress"),
        isNull(issues.hiddenAt),
      ),
    )
    .limit(1);
  return !!issue && record(issue.executionState).status !== "pending";
}

/** A live comment of this task that a person wrote and nobody has changed. */
function unchangedPersonComment(binding: Binding) {
  return and(
    eq(issueComments.companyId, binding.companyId),
    eq(issueComments.issueId, binding.issueId),
    eq(issueComments.authorType, "user"),
    isNull(issueComments.authorAgentId),
    isNull(issueComments.createdByRunId),
    isNull(issueComments.deletedAt),
    isNull(issueComments.sourceTrust),
    // Compare in PostgreSQL, preserving timestamp precision across JS reads.
    sql`${issueComments.updatedAt} = ${issueComments.createdAt}`,
  );
}

/** A newer message of a person, or a card or approval the task waits on, comes before this answer. */
async function hasNewerCauseOrGate(db: Db, binding: Binding, commentId: string): Promise<boolean> {
  const [newer, interaction, approval] = await Promise.all([
    db
      .select({ id: issueComments.id })
      .from(issueComments)
      .where(
        and(
          eq(issueComments.companyId, binding.companyId),
          eq(issueComments.issueId, binding.issueId),
          eq(issueComments.authorType, "user"),
          isNull(issueComments.createdByRunId),
          isNull(issueComments.deletedAt),
          sql`(${issueComments.createdAt}, ${issueComments.id}) > (select created_at, id from issue_comments where id = ${commentId})`,
        ),
      )
      .limit(1),
    db
      .select({ id: issueThreadInteractions.id })
      .from(issueThreadInteractions)
      .where(
        and(
          eq(issueThreadInteractions.companyId, binding.companyId),
          eq(issueThreadInteractions.issueId, binding.issueId),
          eq(issueThreadInteractions.status, "pending"),
          activeIssueInteractionCondition({ runId: binding.runId }),
        ),
      )
      .limit(1),
    db
      .select({ id: approvals.id })
      .from(issueApprovals)
      .innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
      .where(
        and(
          eq(issueApprovals.companyId, binding.companyId),
          eq(issueApprovals.issueId, binding.issueId),
          eq(approvals.companyId, binding.companyId),
          inArray(approvals.status, ["pending", "revision_requested"]),
        ),
      )
      .limit(1),
  ]);
  return Boolean(newer.length || interaction.length || approval.length);
}

/** The answer in the run's accepted result, when that result says it waits for a reply. */
async function readAcceptedReply(db: Db, binding: Binding, run: typeof heartbeatRuns.$inferSelect) {
  if (!run.completionContractId) return null;
  const [accepted] = await db
    .select({ result: nativeRunResults, contract: completionContracts })
    .from(nativeRunFinalizations)
    .innerJoin(
      nativeRunResults,
      and(
        eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.companyId, binding.companyId),
        eq(nativeRunResults.issueId, binding.issueId),
        eq(nativeRunResults.runId, binding.runId),
        eq(nativeRunResults.completionContractId, run.completionContractId),
        eq(nativeRunResults.schemaStatus, "accepted"),
      ),
    )
    .innerJoin(
      completionContracts,
      and(
        eq(completionContracts.id, run.completionContractId),
        eq(completionContracts.companyId, binding.companyId),
        eq(completionContracts.issueId, binding.issueId),
      ),
    )
    .where(
      and(
        eq(nativeRunFinalizations.runId, run.id),
        eq(nativeRunFinalizations.companyId, binding.companyId),
        eq(nativeRunFinalizations.issueId, binding.issueId),
      ),
    )
    .limit(1);
  if (
    !accepted ||
    accepted.contract.canonicalSha256 !== run.completionContractSha256
  )
    return null;
  const envelope = record(accepted.result.resultJson);
  const result = record(envelope.result);
  const terminal = record(envelope.terminal);
  const continuation = record(result.continuation);
  if (
    result.schema !== "paperclip.run_result.v1" ||
    result.reportedWorkDisposition !== "yielded" ||
    continuation.kind !== "response_wake" ||
    typeof continuation.idempotencyKey !== "string" ||
    !continuation.idempotencyKey.trim() ||
    terminal.runTerminalState !== "succeeded" ||
    terminal.turnTerminalState !== "completed" ||
    terminal.reportedWorkDisposition !== "yielded" ||
    !Array.isArray(result.attentionRequests) ||
    result.attentionRequests.length !== 0 ||
    typeof result.summary !== "string" ||
    !result.summary.trim()
  )
    return null;
  // Presentation only: completed prose never changes the receipt or its authority.
  const final = accepted.result.turnId
    ? await readFinalMessage(db, binding, run.nativeSessionId, accepted.result.turnId) : null;
  const summary = result.summary.trim();
  return { accepted, final, summary, parts: final ? closingParts(final.text, summary) : [summary] };
}

/** The final carries the answer; a question asked only in the summary must not be lost. */
const closingParts = (final: string, summary: string) =>
  // Pad both ends after folding whitespace so "11:30 UTC?" cannot stand for "1:30 UTC?".
  ` ${flat(final)} `.includes(` ${flat(summary)} `) ? [final] : [final, summary];

async function readFinalMessage(db: Db, binding: Binding, sessionId: string | null, turnId: string | null) {
  const rows = await db.select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, binding.companyId),
      eq(heartbeatRunEvents.runId, binding.runId),
      eq(heartbeatRunEvents.agentId, binding.agentId),
      eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'runId' = ${binding.runId}`,
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'normalizedSessionId' = ${sessionId}`,
      turnId ? sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${turnId}` : undefined,
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' = 'agentMessage'`,
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,channel}' = 'final'`,
    )).orderBy(desc(heartbeatRunEvents.seq)).limit(200);
  const proposedItemIds = completedPlanProposalIds(await db.select({ payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, binding.companyId),
      eq(heartbeatRunEvents.runId, binding.runId),
      eq(heartbeatRunEvents.eventType, "plan.proposed"),
    )).limit(200));
  return selectHeartbeatRunFinalAgentMessage({
    candidates: rows.flatMap(row => {
      const candidate = readCompletedAssistantMessageCandidate({ seq: row.seq, prpEvent: record(row.payload).prpEvent, proposedItemIds });
      return candidate && !candidate.bounded ? [candidate] : [];
    }),
  });
}

/** The event up to which input counts as received before the answer: the turn's final message. Without one the answer is the
 * closing summary, which the agent wrote when it handed in its report (run.result.proposed), or else with the accepted result.
 * Input that came between the report and the end of the turn is not answered by it. */
async function answerSeq(db: Db, binding: Binding, turnId: string | null, final: { seq: number } | null): Promise<number | undefined> {
  if (final || !turnId) return final?.seq;
  const [report] = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, binding.companyId), eq(heartbeatRunEvents.runId, binding.runId),
    inArray(heartbeatRunEvents.eventType, ["run.result.proposed", "run.result.accepted"]),
    sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${turnId}`,
  )).orderBy(desc(sql`${heartbeatRunEvents.eventType} = 'run.result.proposed'`), desc(heartbeatRunEvents.seq)).limit(1);
  return report?.seq;
}

/** The final message of one turn, or null when the turn is not known. */
export async function readBoundBoardFinal(db: Db, binding: Binding, sessionId: string | null, turnId: string | null) {
  return turnId ? readFinalMessage(db, binding, sessionId, turnId) : null;
}

/** The body addComment stores for an agent's comment: links on an invented host relativized and the current user's
 * name censored as configured (issues.ts addComment). */
async function storedAgentCommentBody(db: Db, companyId: string, body: string): Promise<string> {
  const linked = mayContainInventedHostLink(body)
    ? relativizeInventedHostLinks(body, {
      companyPrefix: await db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, companyId))
        .then(rows => rows[0]?.issuePrefix ?? null),
      ownOrigin: instancePublicOrigin(),
    })
    : body;
  return redactCurrentUserText(linked, { enabled: (await instanceSettingsService(db).getGeneral({ db })).censorUsernameInLogs });
}

/** Compare without rewriting either post. A fence or an indented paragraph can contain code:
 * keep leading whitespace throughout that answer rather than guess where the code ends. */
function boardReplyForComparison(body: string): string {
  const mayContainCode = /```|~~~|(?:^|\n[ \t]*\r?\n)(?: {4}| {0,3}\t)/.test(body);
  if (mayContainCode) return body.trimEnd().split(/\r?\n/).map(line => line.trimEnd()).join("\n");
  return body.trim().split(/\r?\n/).map(line => line.trim()).join("\n");
}

type RunComments = {
  comments: Array<{ id: string; body: string; presentation: unknown }>;
  resultJson: Record<string, unknown> | null;
};

/** One of these runs shows this text: as a whole, in one piece and on lines of its own, as written or as the server masks
 * it. In doubt it does not. A progress note is no reply (findHeartbeatRunCompletionComment) unless it is the same text. */
async function isPosted(db: Db, binding: Binding, runs: RunComments[], text: string) {
  for (const form of new Set([text, redactNativeReplyText(text)])) {
    const stored = await storedAgentCommentBody(db, binding.companyId, form);
    if (runs.some(({ comments, resultJson }) => comments.some(comment => comment.body === stored) ||
      findHeartbeatRunCompletionComment(comments.filter(comment => `\n${comment.body}\n`.includes(`\n${stored.trim()}\n`)), resultJson)))
      return true;
  }
  return false;
}

async function missingParts(db: Db, binding: Binding, replies: RunComments[], parts: string[]) {
  const missing: string[] = [];
  for (const part of parts) if (!await isPosted(db, binding, replies, part)) missing.push(part);
  return missing;
}

/** What this run has posted on the task itself. */
const ownComments = (db: Db, binding: Binding, commentId?: string) =>
  db.select({ id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation,
    afterMessage: commentId ? sql<boolean>`${issueComments.createdAt} > (select created_at from issue_comments where id = ${commentId})` : sql<boolean>`true` })
    .from(issueComments).where(and(
      eq(issueComments.companyId, binding.companyId), eq(issueComments.issueId, binding.issueId),
      eq(issueComments.createdByRunId, binding.runId), eq(issueComments.authorType, "agent"),
      eq(issueComments.authorAgentId, binding.agentId), isNull(issueComments.deletedAt),
    ));

/** What the server adds to the task for this reply, or null. It never cuts inside a text: the final and the summary are
 * each left out as a whole, or shown as written. Compare as written, after the same storage transforms, and never bind
 * unmasked prose into SQL. */
export async function unpostedBoardReply(db: Db, binding: Binding, { parts, source, carried }:
  { parts: string[]; source: { sourceCommentId: string }; carried?: boolean }) {
  const comments = await ownComments(db, binding, source.sourceCommentId);
  // The agent posted this same text itself: that comment is the reply, as for addComment.
  const whole = boardReplyForComparison(await storedAgentCommentBody(db, binding.companyId, parts.join("\n\n")));
  if (comments.some(comment => boardReplyForComparison(comment.body) === whole)) return null;
  // Replies the person already sees: what earlier runs that got the same message posted, and what this run posted since.
  // A run that a comment starts shows its own closing text whole, whatever else it posted.
  const replies = await earlierReplies(db, binding, source.sourceCommentId);
  if (carried) {
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId)));
    replies.push({ comments: comments.filter(comment => comment.afterMessage), resultJson: run?.resultJson ?? null });
  }
  const missing = await missingParts(db, binding, replies, parts);
  return missing.length ? redactNativeReplyText(missing.join("\n\n")) : null;
}

/** The run's opening held this message: its own wake input lists what the model gets, without the messages that were
 * left out. The ids a run was asked to carry (wakeCommentIds) are not that list. An automatic wake that joins the
 * running run drops the list (mergeCoalescedContextSnapshot); then a carried message must stand in the history that the
 * opening was built with. Saved input (parkedInputTaken) keeps its proof in the first-turn receipt. */
const inOpeningSql = (commentId: string | typeof issueComments.id) => {
  const context = heartbeatRuns.contextSnapshot;
  const id = sql`jsonb_build_object('id', ${commentId}::text)`;
  return sql`(jsonb_path_exists(${context}, '$.paperclipWake.comments[*] ? (@.id == $id)', ${id})
    or (${context} #> '{paperclipWake,comments}' is null
      and ${context}->'wakeCommentIds' ? ${commentId}::text
      and not coalesce(${context} #> '{parkedInputTaken,commentIds}' ? ${commentId}::text, false)
      and jsonb_path_exists(${context}, '$.executionContinuation.messages[*] ? (@.id == $id)', ${id})))`;
};

/** Acknowledgment reserves a steer. Its sourced user item shows when it entered this turn. `beforeSeq`: see answerSeq. */
async function receivedMessage(db: Db, binding: Binding, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "resultJson" | "nativeSessionId" | "responsibleUserId">, turnId: string | null, beforeSeq?: number, onlyId?: string) {
  if (!run.responsibleUserId) return null;
  const steers = acknowledgedSteering(run.resultJson)
    .filter(ack => ack.turnId === turnId && beforeSeq !== undefined && ack.seq < beforeSeq);
  const [message] = await db.select({ id: issueComments.id, body: issueComments.body, updatedAt: issueComments.updatedAt,
    // Keep outside messages in delivery order and in earlierReplies, even though we never carry their answers onto the task.
    direct: directHumanCommentCondition(),
    eligible: sql<boolean>`${unchangedPersonComment(binding)} and ${issueComments.authorUserId} = ${run.responsibleUserId}
      and btrim(${issueComments.body}) <> '/new' and ${issueComments.conversationSessionGeneration} is null` })
    .from(issueComments).innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, binding.companyId),
      eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.agentId, binding.agentId),
    )).where(and(
      eq(issueComments.companyId, binding.companyId), eq(issueComments.issueId, binding.issueId),
      eq(issueComments.authorType, "user"), onlyId ? eq(issueComments.id, onlyId) : undefined,
      sql`(${heartbeatRuns.contextSnapshot}->>'antigravitySwarmCommentId' is null or
        ${heartbeatRuns.contextSnapshot}->>'antigravitySwarmCommentId' = ${issueComments.id}::text)`,
      or(
        sql`(${acceptedFirstTurnCommentIdsSql(heartbeatRuns)}) ? ${issueComments.id}::text`,
        // The first-turn receipt leaves out what the opening already held. A turn accepted after this revision took it.
        // A turn that was lost with its sandbox may have told the server only that it was submitted.
        and(inOpeningSql(issueComments.id), sql`exists (select 1 from ${heartbeatRunEvents} accepted
          where accepted.company_id = ${binding.companyId} and accepted.run_id = ${run.id}
            and accepted.event_type in ('turn.submitted', 'turn.accepted', 'turn.started')
            and accepted.created_at >= date_trunc('milliseconds', ${issueComments.updatedAt}))`),
        readAndCitedCommentSql(heartbeatRuns, beforeSeq),
        // Cited, and deleted since the read: never answered (eligible), but it still comes before an older message.
        and(isNotNull(issueComments.deletedAt), acceptedResultCitesCommentSql(heartbeatRuns.companyId, heartbeatRuns.id)),
        steers.length ? and(inArray(issueComments.id, steers.map(ack => ack.id)),
          sql`exists (select 1 from ${heartbeatRunEvents} entered
            where entered.company_id = ${binding.companyId} and entered.run_id = ${run.id}
              and entered.agent_id = ${binding.agentId} and entered.source_event_id is not null
              and entered.event_type = 'item.started' and entered.seq < ${beforeSeq}
              and entered.created_at >= date_trunc('milliseconds', ${issueComments.updatedAt})
              and entered.payload #>> '{prpEvent,runId}' = ${run.id}
              and entered.payload #>> '{prpEvent,normalizedSessionId}' = ${run.nativeSessionId}
              and entered.payload #>> '{prpEvent,turnId}' = ${turnId}
              and entered.payload #>> '{prpEvent,payload,kind}' = 'userMessage'
              and entered.payload #>> '{prpEvent,itemId}' = ${turnId} || ':input:' || ${issueComments.id}::text)`) : undefined,
      ),
    )).orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1);
  // Only absence of input permits a search along the saved links. Changed or deleted input stops it.
  if (!message) return undefined;
  return message.eligible && message.body.trim() ? message : null;
}

type Message = NonNullable<Awaited<ReturnType<typeof receivedMessage>>>;

/** Paperclip itself held this run back before any provider work, until the account's usage limit resets
 * (heartbeat/provider-limit-wait.ts). The saved cause decides, not the words of the error. */
const heldAtUsageLimitSql = sql`(${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.errorCode} = 'provider_limit_wait'
  and coalesce(${heartbeatRuns.resultJson} @> ${JSON.stringify({
    executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: false },
    cancellation: { source: "control_plane", expected: true, initiator: { type: "system" } },
  })}::jsonb, false))`;

/** A run of this agent on this task, outside a chat. With `failedFor`: only if it failed for this person, or was held at
 * a usage limit, and nobody stopped it. With `askedAgain`, a Stop or a pause before this person's own Retry doesn't count.
 * A run that ended before its provider started names the task only in its context. */
async function readAttempt(db: Db, binding: Binding, runId: string, failedFor?: string, askedAgain = false) {
  const context = heartbeatRuns.contextSnapshot;
  const [run] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    wakeupRequestId: heartbeatRuns.wakeupRequestId, retryOfRunId: heartbeatRuns.retryOfRunId,
    responsibleUserId: heartbeatRuns.responsibleUserId, nativeSessionId: heartbeatRuns.nativeSessionId,
    contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('previousRunId', ${context}->'previousRunId',
      'nativeStatusWakeIntentId', ${context}->'nativeStatusWakeIntentId',
      'retryNowRequestedByActorType', ${context}->'retryNowRequestedByActorType',
      'retryNowRequestedByActorId', ${context}->'retryNowRequestedByActorId')`,
    retryNowRequested: sql<boolean>`${context} ?| array['retryNowRequestedAt','retryNowRequestedByActorType','retryNowRequestedByActorId']`,
    delivered: sql<Record<string, string> | null>`${heartbeatRuns.runnerProfileJson}->'nativeDeliveredContinuationMessages'`,
  }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, binding.companyId), eq(issues.id, binding.issueId), isNull(issues.conversationAgentId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${context}->>'issueId') = ${binding.issueId}`,
      failedFor === undefined ? undefined : and(
        eq(heartbeatRuns.responsibleUserId, failedFor), isNotNull(heartbeatRuns.finishedAt),
        askedAgain ? ne(heartbeatRuns.status, "succeeded") : and(
          sql`not coalesce(${heartbeatRuns.resultJson} ?| array['personStop','personStopHeld','startupCancellation','cancelledByUserId'], false)`,
          or(and(eq(heartbeatRuns.status, "failed"), sql`not coalesce(${heartbeatRuns.resultJson} ? 'cancellation', false)`),
            heldAtUsageLimitSql)))));
  return run;
}
type Attempt = NonNullable<Awaited<ReturnType<typeof readAttempt>>>;

/** The run that this one continues, or null. The wake that started this run is the link: an automatic attempt copies the
 * context of the run before it, so a Retry id in the context alone can belong to that run. `askedAgain`: this person
 * pressed Retry on it. */
async function continuedRun(db: Db, { companyId, issueId, agentId }: Binding, run: Attempt): Promise<{ id: string; askedAgain?: boolean } | null> {
  if (!run.wakeupRequestId) return null;
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.runId, run.id)));
  if (!wake) return null;
  // A person's Retry, or the one that Paperclip presses for that person.
  const retryId = wake.idempotencyKey?.match(/^task-retry-dispatch:([0-9a-f-]{36})$/i)?.[1];
  if (retryId) {
    const [receipt] = await db.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.id, retryId), eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.runId, run.id),
        eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.reason, "task_retry"),
        eq(agentWakeupRequests.requestedByActorType, "user"),
        eq(agentWakeupRequests.requestedByActorId, String(run.responsibleUserId)),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    const { readTaskRetryIntent } = await import("../task-retry.js");
    const intent = readTaskRetryIntent(receipt?.payload);
    if (!receipt || !intent || intent.generationId !== receipt.id || intent.actorId !== run.responsibleUserId ||
      intent.sourceRunId !== run.contextSnapshot.previousRunId || intent.canonicalIntentId ||
      intent.chatActionId || intent.queuedChatRequestId || intent.acceptedConfirmationOrigin) return null;
    // Only the dispatched request counts. A colleague joining the person's Retry (including the one
    // Paperclip requests at a usage reset) started no work and does not change who gets the answer.
    if (intent.initiatedBy && intent.initiatedBy !== "provider_limit_reset") return null;
    return { id: intent.sourceRunId, askedAgain: !intent.initiatedBy };
  }
  if (wake.requestedByActorType !== "system") return null;
  // An automatic attempt that names the failed run, for example after "model at capacity".
  const payload = record(wake.payload);
  if (run.retryOfRunId && payload.retryOfRunId === run.retryOfRunId) {
    // Retry now keeps the system wake. Check each step: a later click can replace a copied actor.
    const { retryNowRequestedByActorType, retryNowRequestedByActorId } = run.contextSnapshot;
    if ((run.retryNowRequested || "retryNowRequestedAt" in payload) &&
      (retryNowRequestedByActorType !== "user" || retryNowRequestedByActorId !== run.responsibleUserId)) return null;
    return { id: run.retryOfRunId };
  }
  // A recovery after a run that was cut off: the settled hold that this wake delivers names that run.
  const holdId = wake.idempotencyKey?.match(/^execution-reconciliation:([0-9a-f-]{36})$/i)?.[1];
  if (holdId) {
    const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.id, holdId), eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.evidence}#>>'{executionReconciliation,runId}' = ${run.retryOfRunId}`));
    return hold && run.retryOfRunId ? { id: run.retryOfRunId } : null;
  }
  // The one automatic attempt after a failed turn: the decision on that turn delivered it.
  if (!await isFailedTurnContinuationRun(db, run, issueId)) return null;
  const [failed] = await db.select({ id: statusDecisions.runId }).from(statusDecisions)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.decisionId, statusDecisions.id),
      eq(statusDecisionEffects.companyId, companyId), eq(statusDecisionEffects.issueId, issueId),
      eq(statusDecisionEffects.effectKind, "schedule_retry"), eq(statusDecisionEffects.deliveryState, "delivered"),
      eq(statusDecisionEffects.targetType, "agent_wakeup_request"),
      eq(statusDecisionEffects.targetId, String(run.contextSnapshot.nativeStatusWakeIntentId))))
    .where(and(eq(statusDecisions.companyId, companyId), eq(statusDecisions.issueId, issueId),
      eq(statusDecisions.applicationState, "applied")));
  return failed?.id ? { id: failed.id } : null;
}

/** A longer chain of failed attempts stays quiet, whether or not its first run got a message. */
const MAX_CONTINUED_RUNS = 32;

/** The message that a run without input of its own answers. A Retry or an automatic attempt continues a failed run:
 * follow the saved links back to the run that really got a message, never to the task's latest one. Never requeue work:
 * this run's prompt must already hold the same whole revision. `known` keeps what earlier searches found.
 * As receivedMessage: undefined without a message, null if the message no longer counts. */
async function continuedMessage(db: Db, binding: Binding, runId: string, known = new Map<string, Message | null | undefined>()) {
  const run = await readAttempt(db, binding, runId);
  if (!run?.responsibleUserId || !run.delivered) return undefined;
  const passed: string[] = [];
  let current = run;
  let message: Message | null | undefined;
  while (message === undefined) {
    const link = await continuedRun(db, binding, current);
    if (link && passed.length === MAX_CONTINUED_RUNS) return null;
    const previous = link && !passed.includes(link.id)
      ? await readAttempt(db, binding, link.id, run.responsibleUserId, link.askedAgain) : undefined;
    if (!previous) break;
    const searched = known.has(previous.id);
    message = searched ? known.get(previous.id)
      : await receivedMessage(db, binding, { ...previous, resultJson: null }, null);
    passed.push(previous.id);
    if (searched) break;
    current = previous;
  }
  for (const id of passed) known.set(id, message);
  return message && run.delivered[message.id] !== message.updatedAt.toISOString() ? undefined : message;
}

/** What the earlier runs that got this message posted after it. */
async function earlierReplies(db: Db, binding: Binding, commentId: string): Promise<RunComments[]> {
  const previous = await db.select({
    id: heartbeatRuns.id, nativeSessionId: heartbeatRuns.nativeSessionId, responsibleUserId: heartbeatRuns.responsibleUserId,
    resultJson: sql<Record<string, unknown>>`jsonb_build_object(
      'queuedSteeringAcknowledgements', ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements',
      'semanticToolReceipts', ${heartbeatRuns.resultJson}->'semanticToolReceipts')`,
    turnId: nativeRunResults.turnId,
    comment: { id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation },
  }).from(heartbeatRuns)
    .innerJoin(issueComments, and(eq(issueComments.createdByRunId, heartbeatRuns.id),
      eq(issueComments.companyId, binding.companyId), eq(issueComments.issueId, binding.issueId),
      eq(issueComments.authorType, "agent"), eq(issueComments.authorAgentId, binding.agentId), isNull(issueComments.deletedAt),
      sql`${issueComments.createdAt} > (select created_at from issue_comments where id = ${commentId})`))
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.issueId, binding.issueId)))
    .leftJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
      eq(nativeRunResults.runId, heartbeatRuns.id), eq(nativeRunResults.companyId, binding.companyId),
      eq(nativeRunResults.issueId, binding.issueId), eq(nativeRunResults.schemaStatus, "accepted")))
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(heartbeatRuns.nativeIssueId, binding.issueId), ne(heartbeatRuns.id, binding.runId),
      isNotNull(heartbeatRuns.finishedAt), or(
        sql`${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput'->'commentIds' ? ${commentId}`,
        inOpeningSql(commentId),
        and(or(isNotNull(heartbeatRuns.retryOfRunId),
          sql`${heartbeatRuns.contextSnapshot} ?| array['taskRetryRequestId','nativeStatusWakeIntentId']`),
          sql`${heartbeatRuns.runnerProfileJson}->'nativeDeliveredContinuationMessages' ? ${commentId}`),
        sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements' ? ${commentId}`,
        sql`exists (select 1 from ${heartbeatRunEvents} history where history.run_id = ${heartbeatRuns.id}
          and history.company_id = ${binding.companyId} and history.event_type = 'task_history.read'
          and history.payload->'comments' ? ${commentId})`,
      )));
  // A run can have many progress comments. Resolve its final and delivery at most once.
  const byRun = new Map<string, typeof previous>();
  for (const row of previous) {
    const group = byRun.get(row.id);
    if (group) group.push(row);
    else byRun.set(row.id, [row]);
  }
  const replies: RunComments[] = [];
  const known = new Map<string, Message | null | undefined>();
  for (const [prior, ...rest] of byRun.values()) {
    const priorBinding = { ...binding, runId: prior.id };
    const final = await readFinalMessage(db, priorBinding, prior.nativeSessionId, prior.turnId);
    const received = await receivedMessage(db, binding, prior, prior.turnId, await answerSeq(db, priorBinding, prior.turnId, final), commentId);
    if (received || (received === undefined && (await continuedMessage(db, binding, prior.id, known))?.id === commentId))
      replies.push({ comments: [prior.comment, ...rest.map(row => row.comment)], resultJson: prior.resultJson });
  }
  return replies;
}

/** The response of a finished run, on the live path and in recovery. A Board answer without a comment of this run is not
 * always a missing one: the decision "board_response_waiting" posted all that was missing (unpostedBoardReply). When an
 * earlier card, an approval or a newer message was in the way, the decision posted nothing. Then the same rule holds
 * here: the final and the summary, each left out only when a reply on the task shows it as a whole. That is a comment of
 * this run, or of an earlier run that got the same message. Any other comment of this run does not stand for the answer.
 * With nothing left the run adds nothing, like any other yielded wait.
 * A mention that an agent's switch refuses is the plain name in every such answer, as in the one that the decision posted.
 * The task's page pairs that comment with the run's final message by the event recorded here. */
export async function resolveRunResponse(db: Db, binding: Binding, reasonCode: unknown,
  input: Parameters<typeof resolveHeartbeatRunResponse>[0]): Promise<ReturnType<typeof resolveHeartbeatRunResponse>> {
  const postable = async (texts: string[]) => texts.some(text => extractAgentMentionIds(text).length)
    ? await withoutRefusedMentions(db, { companyId: binding.companyId, issueId: binding.issueId, actorAgentId: binding.agentId }, texts) ?? texts : texts;
  if (input.finalAgentMessage && (input.boardResponseTurnFinished || reasonCode === NATIVE_RESPONSE_WAKE_WAITING_REASON)) {
    const [text] = await postable([input.finalAgentMessage.text]);
    input = { ...input, finalAgentMessage: { ...input.finalAgentMessage, text: text! } };
  }
  const resolved = resolveHeartbeatRunResponse(input);
  if (!input.boardResponseTurnFinished) return resolved;
  const nothing = () => resolved.decision.commentAction === "create"
    ? resolveHeartbeatRunResponse({ ...input, boardResponseTurnFinished: false }) : resolved;
  if (reasonCode === "board_response_waiting") return nothing();
  // The closing text as if this run had posted nothing. Without a final message the resolver takes the summary alone.
  const alone = { ...input, existingComment: null, runComments: null };
  const answer = resolveHeartbeatRunResponse(alone), closing = resolveHeartbeatRunResponse({ ...alone, finalAgentMessage: null });
  if (answer.decision.commentAction !== "create" || !answer.sourceText) return resolved;
  const [answerText, closingText] = await postable([answer.sourceText, closing.sourceText ?? ""]) as [string, string];
  const parts = answer.decision.chosenSource === "final_agent_message" && closing.decision.chosenSource === "semantic_result_summary" &&
    closingText ? closingParts(answerText, closingText) : [answerText];
  const origin = await readNativeBoardResponseWaitOrigin(db, binding);
  const missing = await missingParts(db, binding, [
    { comments: await ownComments(db, binding), resultJson: input.resultJson ?? null },
    ...(origin ? await earlierReplies(db, binding, origin.sourceCommentId) : []),
  ], parts);
  if (!missing.length) return nothing();
  const sourceText = missing.join("\n\n");
  // The decision names the final message only when the comment holds it.
  return { ...(missing[0] === parts[0] ? answer : closing), sourceText, text: redactNativeReplyText(sourceText) };
}

/** Presentation only: a delivered message grants no wait, continuation or recovery authority. "quiet": the turn's message no
 * longer counts or came from an outside chat, or something newer is in the way. Then no other rule may answer an older
 * message in its place. Null: nothing was found. That includes an opening message that was edited or deleted during the
 * turn, so a rule that looks further has to check its own message for that. */
export async function readNativeCarriedMessageReply(db: Db, binding: Binding) {
  const [run] = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
    eq(heartbeatRuns.runtimeMode, "native"),
  ));
  if (!run || !(await isAnswerableTask(db, binding))) return null;
  const reply = await readAcceptedReply(db, binding, run);
  if (!reply) return null;
  const { turnId } = reply.accepted.result;
  const received = await receivedMessage(db, binding, run, turnId, await answerSeq(db, binding, turnId, reply.final));
  const comment = received === undefined ? await continuedMessage(db, binding, run.id) : received;
  if (comment === undefined) return null;
  if (!comment?.direct || await hasNewerCauseOrGate(db, binding, comment.id)) return "quiet";
  return { parts: reply.parts, source: { sourceCommentId: comment.id }, carried: true };
}

/** Recovery suppresses only this exact applied passive wait, never another run. */
export async function hasCommittedNativeBoardResponseWait(
  db: Db,
  binding: Binding,
): Promise<boolean> {
  const [decision] = await db
    .select({
      decision: statusDecisions,
      resultJson: nativeRunResults.resultJson,
      conversationAgentId: issues.conversationAgentId,
      conversationUserId: issues.conversationUserId,
    })
    .from(nativeRunFinalizations)
    .innerJoin(
      nativeRunResults,
      and(
        eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.companyId, binding.companyId),
        eq(nativeRunResults.issueId, binding.issueId),
        eq(nativeRunResults.runId, binding.runId),
        eq(nativeRunResults.schemaStatus, "accepted"),
      ),
    )
    .innerJoin(
      statusDecisions,
      and(
        eq(statusDecisions.id, nativeRunFinalizations.decisionId),
        eq(statusDecisions.assessmentId, nativeRunFinalizations.assessmentId),
        eq(statusDecisions.companyId, binding.companyId),
        eq(statusDecisions.issueId, binding.issueId),
        eq(statusDecisions.runId, binding.runId),
        eq(statusDecisions.applicationState, "applied"),
        inArray(statusDecisions.reasonCode, [
          "board_response_waiting",
          "board_response_wait_superseded",
        ]),
      ),
    )
    .innerJoin(
      issues,
      and(
        eq(issues.id, binding.issueId),
        eq(issues.companyId, binding.companyId),
        eq(issues.assigneeAgentId, binding.agentId),
        eq(issues.status, "in_progress"),
      ),
    )
    .where(
      and(
        eq(nativeRunFinalizations.companyId, binding.companyId),
        eq(nativeRunFinalizations.issueId, binding.issueId),
        eq(nativeRunFinalizations.runId, binding.runId),
        eq(nativeRunFinalizations.phase, "committed"),
      ),
    )
    .limit(1);
  if (!decision) return false;
  const origin = await readNativeBoardResponseWaitOrigin(db, binding);
  // A new comment cannot grant a replay of the old response. New independent
  // wakes are admitted normally and their new run ID is not this receipt.
  const bound =
    origin !== null &&
    nativeSha256(
      record(decision.decision.decisionJson).boardResponseWaitOrigin,
    ) === nativeSha256(origin);
  if (!bound) return false;
  const claim = record(record(decision.resultJson).result).completionClaim;
  const remainingWork = record(claim).remainingWork;
  if (
    !isConversation(decision) &&
    decision.decision.reasonCode === "board_response_waiting" &&
    Array.isArray(remainingWork) &&
    remainingWork.some((entry) => record(entry).blocksCompletion === true)
  ) {
    // Old policy accepted contradictory waits. Let normal recovery handle the
    // still-current work, but never replay a response to an obsolete comment.
    return (await readNativeBoardResponseWaitSource(db, binding)) === null;
  }
  return true;
}
