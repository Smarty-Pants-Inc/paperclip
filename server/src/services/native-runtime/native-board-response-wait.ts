import { instancePublicOrigin, mayContainInventedHostLink, relativizeInventedHostLinks } from "../agent-invented-host-links.js";
import { redactCurrentUserText } from "../../log-redaction.js";
import { instanceSettingsService } from "../instance-settings.js";
import { redactNativeReplyText } from "../../redaction.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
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
  issues,
  issueThreadInteractions,
  nativeRunFinalizations,
  nativeRunResults,
  statusDecisions,
  type Db,
} from "@paperclipai/db";
import { acceptedFirstTurnCommentIdsSql, readAndCitedCommentSql } from "../queued-comment-delivery.js";
import { nativeSha256 } from "./canonical.js";
import { acknowledgedSteering } from "./native-steered-chat-replies.js";
import { isConversation } from "../agent-conversations.js";
import { completedPlanProposalIds, findHeartbeatRunCompletionComment, holdsWholeLines, readCompletedAssistantMessageCandidate, selectHeartbeatRunFinalAgentMessage } from "../heartbeat-run-summary.js";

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
  return { accepted, final, summary, parts: replyParts(final?.text, summary) };
}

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

/** Keep a question asked only in the summary separate from the final it accompanies. */
function replyParts(final: string | undefined, summary: string) {
  if (!final) return [summary];
  if (flat(final).includes(flat(summary))) return [final];
  if (holdsWholeLines(summary, final)) {
    // Strip only the repeated block, preserving the original formatting of the rest.
    const lines = summary.split(/\r?\n/);
    const positions = lines.flatMap((line, i) => line.trim() ? [i] : []);
    const block = final.split(/\r?\n/).filter(line => line.trim()).map(flat);
    const start = positions.findIndex((_, at) => block.every((line, i) => line === flat(lines[positions[at + i]] ?? "")));
    if (start >= 0) lines.splice(positions[start], positions[start + block.length - 1] - positions[start] + 1);
    summary = lines.join("\n").trim();
  }
  return summary ? [final, summary] : [final];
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

type RunComments = {
  comments: Array<{ id: string; body: string; presentation: unknown }>;
  resultJson: Record<string, unknown> | null;
};

/** An identical comment is reused, as addComment does. A longer one stands for the answer only if it is not a
 * progress note (findHeartbeatRunCompletionComment). */
function isPosted({ comments, resultJson }: RunComments, stored: string) {
  return comments.some(comment => comment.body === stored) ||
    !!findHeartbeatRunCompletionComment(comments.filter(comment => holdsWholeLines(comment.body, stored)), resultJson);
}

/** An earlier run posted this text: in the original words itself, or masked by the server. */
async function isPostedEarlier(db: Db, binding: Binding, earlier: RunComments[], text: string) {
  for (const form of new Set([text, redactNativeReplyText(text)])) {
    const stored = await storedAgentCommentBody(db, binding.companyId, form);
    if (earlier.some(run => isPosted(run, stored))) return true;
  }
  return false;
}

/** Compare as written, after the same storage transforms. Never bind unmasked prose into SQL.
 * `source` names the message that started the run: what an earlier run already answered to it is not repeated. */
export async function unpostedBoardReply(db: Db, binding: Binding,
  { parts, source }: { parts: string[]; source?: { sourceCommentId: string } }) {
  const comments = await db.select({ id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation })
    .from(issueComments).where(and(
      eq(issueComments.companyId, binding.companyId), eq(issueComments.issueId, binding.issueId),
      eq(issueComments.createdByRunId, binding.runId), eq(issueComments.authorType, "agent"),
      eq(issueComments.authorAgentId, binding.agentId), isNull(issueComments.deletedAt),
    ));
  const earlier = source ? await earlierAnswers(db, binding, source.sourceCommentId) : [];
  const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId)));
  const missing: string[] = [];
  for (const part of parts) {
    const stored = await storedAgentCommentBody(db, binding.companyId, part);
    if (!isPosted({ comments, resultJson: run?.resultJson ?? null }, stored) &&
      !await isPostedEarlier(db, binding, earlier, part)) missing.push(part);
  }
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

/** Acknowledgment reserves a steer. Its sourced user item shows when it entered this turn. */
async function receivedMessage(db: Db, binding: Binding, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "resultJson" | "nativeSessionId" | "responsibleUserId">, turnId: string | null, finalSeq?: number, onlyId?: string) {
  if (!run.responsibleUserId) return null;
  const steers = acknowledgedSteering(run.resultJson)
    .filter(ack => ack.turnId === turnId && finalSeq !== undefined && ack.seq < finalSeq);
  const [message] = await db.select({ id: issueComments.id, body: issueComments.body,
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
        and(inOpeningSql(issueComments.id), sql`exists (select 1 from ${heartbeatRunEvents} accepted
          where accepted.company_id = ${binding.companyId} and accepted.run_id = ${run.id}
            and accepted.event_type in ('turn.accepted', 'turn.started')
            and accepted.created_at >= date_trunc('milliseconds', ${issueComments.updatedAt}))`),
        readAndCitedCommentSql(heartbeatRuns, finalSeq),
        steers.length ? and(inArray(issueComments.id, steers.map(ack => ack.id)),
          sql`exists (select 1 from ${heartbeatRunEvents} entered
            where entered.company_id = ${binding.companyId} and entered.run_id = ${run.id}
              and entered.agent_id = ${binding.agentId} and entered.source_event_id is not null
              and entered.event_type = 'item.started' and entered.seq < ${finalSeq}
              and entered.created_at >= date_trunc('milliseconds', ${issueComments.updatedAt})
              and entered.payload #>> '{prpEvent,runId}' = ${run.id}
              and entered.payload #>> '{prpEvent,normalizedSessionId}' = ${run.nativeSessionId}
              and entered.payload #>> '{prpEvent,turnId}' = ${turnId}
              and entered.payload #>> '{prpEvent,payload,kind}' = 'userMessage'
              and entered.payload #>> '{prpEvent,itemId}' = ${turnId} || ':input:' || ${issueComments.id}::text)`) : undefined,
      ),
    )).orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1);
  // Do not fall back to an older question if the latest received one changed or disappeared.
  return message?.eligible && message.body.trim() ? message : null;
}

/** The earlier runs that got this message and whose own answer is still on the Board, with their comments. */
async function earlierAnswers(db: Db, binding: Binding, commentId: string): Promise<RunComments[]> {
  const previous = await db.select({
    id: heartbeatRuns.id, nativeSessionId: heartbeatRuns.nativeSessionId, responsibleUserId: heartbeatRuns.responsibleUserId,
    resultJson: sql<Record<string, unknown>>`jsonb_build_object(
      'queuedSteeringAcknowledgements', ${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements',
      'semanticToolReceipts', ${heartbeatRuns.resultJson}->'semanticToolReceipts')`,
    turnId: nativeRunResults.turnId,
    summary: sql<string | null>`case when ${heartbeatRuns.status} = 'succeeded'
      then ${nativeRunResults.resultJson} #>> '{result,summary}' end`,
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
  const answers: RunComments[] = [];
  for (const [prior, ...rest] of byRun.values()) {
    const run = { comments: [prior.comment, ...rest.map(row => row.comment)], resultJson: prior.resultJson };
    const final = await readFinalMessage(db, { ...binding, runId: prior.id }, prior.nativeSessionId, prior.turnId);
    const answer = final?.text ?? prior.summary;
    if (!answer || !await receivedMessage(db, binding, prior, prior.turnId, final?.seq, commentId)) continue;
    if (await isPostedEarlier(db, binding, [run], answer)) answers.push(run);
  }
  return answers;
}

/** Presentation only: a delivered message grants no wait, continuation or recovery authority. */
export async function readNativeCarriedMessageReply(db: Db, binding: Binding) {
  const [run] = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
    eq(heartbeatRuns.runtimeMode, "native"),
  ));
  if (!run || !(await isAnswerableTask(db, binding))) return null;
  const reply = await readAcceptedReply(db, binding, run);
  if (!reply) return null;
  const comment = await receivedMessage(db, binding, run, reply.accepted.result.turnId, reply.final?.seq);
  if (!comment || await hasNewerCauseOrGate(db, binding, comment.id)) return null;
  // A message that an earlier run answered is not answered again, whatever this run says.
  if ((await earlierAnswers(db, binding, comment.id)).length) return null;
  return { parts: reply.parts };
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
