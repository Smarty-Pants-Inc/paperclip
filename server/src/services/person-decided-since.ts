import { and, eq, exists, gt, gte, inArray, isNotNull, isNull, lt, ne, notExists, notInArray, or, sql, type SQL } from "drizzle-orm";
import { alias, type PgColumn } from "drizzle-orm/pg-core";
import {
  activityLog,
  approvalComments,
  approvals,
  companySecretProposals,
  decisions,
  heartbeatRunEvents,
  heartbeatRuns,
  issueApprovals,
  issueComments,
  issueExecutionDecisions,
  issueQuestionResponseDeliveries,
  issues,
  issueThreadInteractions,
  toolActionRequests,
  type Db,
} from "@paperclipai/db";

type AskedCard = { kind: string; status: string; dismissedAt: Date | null; resolvedByUserId: string | null; outcome: string | null;
  answerIsHere: boolean; itemDecided: boolean; closedWithWords: boolean; reopened: boolean; expiredByThem: boolean; closedByMessage: boolean };

/**
 * Whether a card that a turn asked on leaves the person's message of that turn standing. Their decision on the card is their
 * newer word: accepted, rejected or answered, it belongs to that card alone, and a confirmation that they closed was no yes. A
 * question that they skipped or closed without a word says nothing, and neither does a card that expired or that the agent or
 * the server withdrew. A close that is not recorded as one of these leaves nothing standing. A card that expired by something
 * the person did to it is their word too (`expiredByThem`): the server saves so their click on a card whose document had
 * changed, and their answer in words on the card's task. Only when that was a message of this turn itself (`closedByMessage`) is
 * it nothing new. What another member did to it, and a task that was closed with the card on it, says nothing.
 * The turn that asked and still runs (`sameTurn`) goes on after a plain yes, and after an answer once it has it (`answerIsHere`):
 * an answer in words can be a No too, and so can what they ticked on a list, decided on one item of a card (`itemDecided`) or
 * wrote when they closed it (`closedWithWords`). A card to connect an app opens again when the app is called again after their
 * No, and then only their name on it says that they had answered (`reopened`).
 */
function leavesMessageStanding(card: AskedCard, sameTurn: boolean): boolean {
  if (card.itemDecided || card.closedWithWords || card.reopened) return false;
  if (card.status === "pending" && !card.dismissedAt) return true;
  if (card.expiredByThem) return card.closedByMessage;
  if (card.kind === "ask_user_questions") {
    return card.status === "answered" ? sameTurn && card.answerIsHere : ["pending", "cancelled", "expired"].includes(card.status);
  }
  if (card.dismissedAt) return false;
  if (card.status === "accepted") return sameTurn && (card.kind === "request_confirmation" || card.answerIsHere);
  return card.status === "expired" || (card.status === "cancelled" && !card.resolvedByUserId && Boolean(card.outcome));
}

/**
 * Whether the person has decided or written, after one of these messages, on something that their own agent has asked them: an
 * approval, a card, a standalone decision, a task that it gave to review, a tool call or a secret that waits for a yes. It does
 * not matter which turn asked, as long as the question was still open at the message or came later. Two more count for a turn of
 * the message itself: a permission prompt that was declined, whatever it was for, and a comment that the turn wrote on a task,
 * because it can ask there too. Everything that the person did there ends the message, except what is named here as leaving it
 * standing:
 * - a plain yes. To a turn that asked before the message, or to the one that asks and still runs. A turn that the same message
 *   comes back to later starts after that yes, so there the yes was the newer word. A turn had the message when it began with it,
 *   or when the run's record says that it took, held or gave back the message (steered-wake-release.ts, and runReceived in
 *   conversation-owed-input.ts); an approval, and a card that the headless routes made, keep no run, so their time says it.
 * - an answer that the running turn has (leavesMessageStanding).
 * - a question that they skipped or closed without a word, and a task that they closed with the card on it. A confirmation, an
 *   approval or a decision that they closed was no yes, and a choice on a decision never is one that the server could tell. Nor
 *   is an approved review a plain yes: it needs a note, and the turn has not read that.
 *
 * What they wrote counts whatever it says: on such an approval, on a task that it is linked to, on the task of such a card or
 * decision, on a task under review, or under the comment of such a turn. A comment wakes nobody there, so the turn does not know
 * of it. The chat itself is left out: its newest message has a rule of its own (wroteAgain in owner-primary-agent-answers.ts).
 * Any sign-in under the person's name counts, it only refuses; an agent's or somebody else's comment does not, nor a deleted
 * one, and an edited one counts from its last change. An approval that the agent or a review sends in again loses the fields of
 * the first answer, so that answer is read from the activity log.
 *
 * Returns where the person decided or wrote, for the agent to read it there, or null.
 */
export async function decidedSince(
  db: Db,
  input: { companyId: string; agentId: string; personUserId: string },
  issueId: string,
  run: { id: string; startedAt: Date | null; createdAt: Date },
  ids: string[],
): Promise<string | null> {
  const turnStart = sql`${(run.startedAt ?? run.createdAt).toISOString()}::timestamptz`;
  const messages = and(inArray(issueComments.id, ids), eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId));
  // Not older than the message: equal times refuse. JavaScript wrote some of these times, so they carry milliseconds only.
  const sinceMessage = (at: SQL | PgColumn) => sql`${at} >= date_trunc('milliseconds', ${issueComments.createdAt})`;
  /** Still open at the message, or asked later: what was settled before it is an old matter. */
  const openAtMessage = (settledAt: SQL | PgColumn) => sql`(${settledAt} is null or ${sinceMessage(settledAt)})`;
  const hasWords = (text: SQL) => sql`coalesce(btrim(${text}), '') <> ''`;
  const words = alias(issueComments, "words");
  const wordsAt = sql`date_trunc('milliseconds', greatest(${words.createdAt}, ${words.updatedAt}))`;
  const theirWords = and(eq(words.companyId, input.companyId), ne(words.issueId, issueId), eq(words.authorUserId, input.personUserId),
    isNull(words.authorAgentId), isNull(words.derivedAuthorAgentId), isNull(words.deletedAt));
  /** The person's own comment on this task, after the message and after the agent asked. */
  const wroteOn = (task: PgColumn | SQL, asked: PgColumn) => exists(db.select({ id: words.id }).from(words).where(and(
    theirWords, sql`${words.issueId} = ${task}`, sinceMessage(wordsAt), sql`${wordsAt} >= date_trunc('milliseconds', ${asked})`)));

  const onRecord = and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "approval"),
    sql`${activityLog.entityId} = ${approvals.id}::text`);
  const askedAt = sql`greatest(${approvals.createdAt}, (${db.select({ at: sql`max(${activityLog.createdAt})` }).from(activityLog)
    .where(and(onRecord, eq(activityLog.action, "approval.resubmitted"), eq(activityLog.agentId, input.agentId)))}))`;
  const [approval] = await db
    .select({ id: approvals.id })
    .from(approvals)
    .innerJoin(issueComments, messages)
    .where(and(
      eq(approvals.companyId, input.companyId),
      eq(approvals.requestedByAgentId, input.agentId),
      or(
        and(
          eq(approvals.decidedByUserId, input.personUserId),
          ne(approvals.status, "pending"),
          sinceMessage(approvals.decidedAt),
          or(ne(approvals.status, "approved"), hasWords(sql`${approvals.decisionNote}`),
            and(gt(askedAt, issueComments.createdAt), sql`${askedAt} < ${turnStart}`)),
        ),
        exists(db.select({ id: activityLog.id }).from(activityLog).where(and(onRecord,
          inArray(activityLog.action, ["approval.revision_requested", "approval.rejected"]),
          eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), sinceMessage(activityLog.createdAt)))),
        and(openAtMessage(approvals.decidedAt), or(
          exists(db.select({ id: approvalComments.id }).from(approvalComments).where(and(eq(approvalComments.companyId, input.companyId),
            eq(approvalComments.approvalId, approvals.id), eq(approvalComments.authorUserId, input.personUserId), isNull(approvalComments.authorAgentId),
            sinceMessage(sql`date_trunc('milliseconds', greatest(${approvalComments.createdAt}, ${approvalComments.updatedAt}))`)))),
          exists(db.select({ id: issueApprovals.issueId }).from(issueApprovals).where(and(eq(issueApprovals.companyId, input.companyId),
            eq(issueApprovals.approvalId, approvals.id), wroteOn(issueApprovals.issueId, approvals.createdAt)))),
        )),
      ),
    ))
    .limit(1);
  if (approval) return `approval ${approval.id}`;

  const [decision] = await db
    .select({ id: decisions.id })
    .from(decisions)
    .innerJoin(issueComments, messages)
    .where(and(
      eq(decisions.companyId, input.companyId),
      eq(decisions.originAgentId, input.agentId),
      or(
        and(eq(decisions.decidedByUserId, input.personUserId), sinceMessage(decisions.decidedAt)),
        and(openAtMessage(decisions.decidedAt), wroteOn(decisions.originIssueId, decisions.createdAt)),
      ),
    ))
    .limit(1);
  if (decision) return `decision ${decision.id}`;

  const hadMessage = or(
    eq(heartbeatRuns.id, run.id),
    sql`${heartbeatRuns.contextSnapshot} ->> 'wakeCommentId' = ${issueComments.id}::text`,
    sql`${heartbeatRuns.contextSnapshot} -> 'wakeCommentIds' ? ${issueComments.id}::text`,
    sql`${heartbeatRuns.contextSnapshot} -> 'carriedQuestionCommentIds' ? ${issueComments.id}::text`,
    sql`${heartbeatRuns.contextSnapshot} #> '{firstTurnQueuedInput,commentIds}' ? ${issueComments.id}::text`,
    sql`${heartbeatRuns.resultJson} #> '{continuedSessionInput,commentIds}' ? ${issueComments.id}::text`,
    sql`${heartbeatRuns.resultJson} -> 'queuedSteeringAcknowledgements' ? ${issueComments.id}::text`,
    sql`${heartbeatRuns.resultJson} -> 'cardHolds' ? ${issueComments.id}::text`,
    sql`${heartbeatRuns.resultJson} -> 'steeredWakeReleases' ? ${issueComments.id}::text`,
  );
  /** This turn, and every other one that had one of the messages and was not over by then. */
  const turns = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(issueComments, messages).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    or(isNull(heartbeatRuns.finishedAt), sinceMessage(heartbeatRuns.finishedAt)), hadMessage));
  // The press is on record before the runner has it (activity), and an answer from elsewhere only as the runner's event.
  const prompt = sql`coalesce(${heartbeatRunEvents.payload} #> '{prpEvent,payload}', ${heartbeatRunEvents.payload})`;
  const declined = (of: SQL) => sql`(coalesce(${of} ->> 'requestKind', 'permission_approval') like '%approval' and ${of} ->> 'action' not like 'accept%')`;
  const [refusedPrompt] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, input.companyId), inArray(heartbeatRunEvents.runId, turns),
    eq(heartbeatRunEvents.eventType, "runtime_request.resolved"), declined(prompt))).limit(1);
  const [refusedPress] = refusedPrompt ? [refusedPrompt] : await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "heartbeat_run"),
    inArray(activityLog.entityId, db.select({ id: sql<string>`had.id::text` }).from(turns.as("had"))),
    eq(activityLog.action, "heartbeat.runtime_request_resolution_queued"), eq(activityLog.actorId, input.personUserId),
    declined(sql`${activityLog.details}`))).limit(1);
  if (refusedPress) return "a permission prompt of this turn";

  // The other tasks on which the person has written, moved something or decided a review since the first of the messages. They are
  // few, and what the agent did on all the others is not read: that is its whole history. Each query still makes its own test.
  // The time goes in as a value, so that the database can use its index on it.
  const [first] = await db.select({ at: sql`date_trunc('milliseconds', min(${issueComments.createdAt}))`.mapWith(issueComments.createdAt) })
    .from(issueComments).where(messages);
  if (!first?.at) return null;
  const firstMessage = sql`${first.at.toISOString()}::timestamptz`;
  const wroteOnTasks = (await db.selectDistinct({ id: words.issueId }).from(words).where(and(theirWords, gte(wordsAt, firstMessage)))).map(({ id }) => id);
  const actedOnTasks = [
    ...await db.selectDistinct({ id: activityLog.entityId }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
      eq(activityLog.entityType, "issue"), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId),
      gte(activityLog.createdAt, firstMessage), isNotNull(sql`${activityLog.details} ->> 'status'`))),
    ...await db.selectDistinct({ id: issueExecutionDecisions.issueId }).from(issueExecutionDecisions).where(and(
      eq(issueExecutionDecisions.companyId, input.companyId), eq(issueExecutionDecisions.actorUserId, input.personUserId),
      gte(issueExecutionDecisions.createdAt, firstMessage))),
  ].map(({ id }) => id);

  const askedInWords = alias(issueComments, "asked_in_words");
  const [replied] = wroteOnTasks.length === 0 ? [] : await db
    .select({ id: issues.id, task: issues.identifier })
    .from(askedInWords)
    .innerJoin(issues, and(eq(issues.id, askedInWords.issueId), eq(issues.companyId, askedInWords.companyId)))
    .innerJoin(issueComments, messages)
    .where(and(eq(askedInWords.companyId, input.companyId), eq(askedInWords.authorAgentId, input.agentId), inArray(askedInWords.issueId, wroteOnTasks),
      inArray(askedInWords.createdByRunId, turns), wroteOn(askedInWords.issueId, askedInWords.createdAt)))
    .limit(1);
  if (replied) return `task ${replied.task ?? replied.id}`;

  // Both have a card as a rule, and then that card says it. Without one, only their own row does.
  const [toolCall] = await db.select({ id: toolActionRequests.id }).from(toolActionRequests).innerJoin(issueComments, messages).where(and(
    eq(toolActionRequests.companyId, input.companyId), eq(toolActionRequests.requestedByAgentId, input.agentId),
    eq(toolActionRequests.decidedByUserId, input.personUserId), inArray(toolActionRequests.status, ["rejected", "cancelled"]),
    sinceMessage(toolActionRequests.decidedAt))).limit(1);
  if (toolCall) return `tool request ${toolCall.id}`;
  const [secret] = await db.select({ id: companySecretProposals.id }).from(companySecretProposals).innerJoin(issueComments, messages).where(and(
    eq(companySecretProposals.companyId, input.companyId), eq(companySecretProposals.proposedByAgentId, input.agentId),
    eq(companySecretProposals.resolvedByUserId, input.personUserId), notInArray(companySecretProposals.status, ["pending", "approved"]),
    sinceMessage(companySecretProposals.resolvedAt))).limit(1);
  if (secret) return `secret proposal ${secret.id}`;

  // A task that the agent gave to review: decided on, sent back, or written on. An approval counts too, because it always
  // carries words that the person typed.
  const givenToReview = alias(activityLog, "given_to_review");
  const moved = alias(activityLog, "moved");
  const ofThatTask = and(eq(moved.companyId, input.companyId), eq(moved.entityType, "issue"), eq(moved.entityId, givenToReview.entityId),
    isNotNull(sql`${moved.details} ->> 'status'`), gt(moved.createdAt, givenToReview.createdAt));
  const touchedTasks = [...wroteOnTasks, ...actedOnTasks];
  const [review] = touchedTasks.length === 0 ? [] : await db
    .select({ id: issues.id, task: issues.identifier })
    .from(givenToReview)
    .innerJoin(issues, and(sql`${issues.id}::text = ${givenToReview.entityId}`, eq(issues.companyId, input.companyId), ne(issues.id, issueId)))
    .innerJoin(issueComments, messages)
    .where(and(
      eq(givenToReview.companyId, input.companyId),
      eq(givenToReview.entityType, "issue"),
      inArray(givenToReview.entityId, touchedTasks),
      eq(givenToReview.agentId, input.agentId),
      eq(givenToReview.actorType, "agent"),
      sql`${givenToReview.details} ->> 'status' = 'in_review'`,
      notExists(db.select({ id: moved.id }).from(moved).where(and(ofThatTask, sql`${moved.details} ->> 'status' <> 'in_review'`,
        lt(moved.createdAt, issueComments.createdAt)))),
      or(
        exists(db.select({ id: moved.id }).from(moved).where(and(ofThatTask, eq(moved.actorType, "user"), eq(moved.actorId, input.personUserId),
          notInArray(sql`${moved.details} ->> 'status'`, ["in_review", "done", "cancelled"]), sinceMessage(moved.createdAt)))),
        exists(db.select({ id: issueExecutionDecisions.id }).from(issueExecutionDecisions).where(and(eq(issueExecutionDecisions.companyId, input.companyId),
          eq(issueExecutionDecisions.issueId, issues.id), eq(issueExecutionDecisions.actorUserId, input.personUserId),
          sinceMessage(issueExecutionDecisions.createdAt), gt(issueExecutionDecisions.createdAt, givenToReview.createdAt)))),
        wroteOn(issues.id, givenToReview.createdAt),
      ),
    ))
    .limit(1);
  if (review) return `task ${review.task ?? review.id}`;

  // When the person last decided an item of a card with many, which stays open until every item is decided.
  const itemAt = sql`(case when ${issueThreadInteractions.kind} = 'request_item_verdicts' then (
    select max((item ->> 'resolvedAt')::timestamptz) from jsonb_array_elements(case when jsonb_typeof(${issueThreadInteractions.result} -> 'items') = 'array'
      then ${issueThreadInteractions.result} -> 'items' else '[]'::jsonb end) item
    where item ->> 'resolvedByUserId' = ${input.personUserId} and item ->> 'resolvedForUserId' is null) end)`;
  const reopened = sql`coalesce(${issueThreadInteractions.status} = 'pending' and ${issueThreadInteractions.resolvedByUserId} = ${input.personUserId}, false)`;
  // Null for a card that is open and that they have not touched, so it is never read as decided.
  const decidedAt = sql`(case when ${reopened} then ${issueThreadInteractions.updatedAt}
    when ${issueThreadInteractions.status} = 'pending' and ${issueThreadInteractions.dismissedAt} is null then ${itemAt}
    else coalesce(greatest(${itemAt}, ${issueThreadInteractions.dismissedAt},
      case when ${itemAt} is null or ${issueThreadInteractions.resolvedByUserId} is not null then ${issueThreadInteractions.resolvedAt} end), 'infinity') end)`;
  const ofTheAgent = and(eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.createdByAgentId, input.agentId));
  const [written] = wroteOnTasks.length === 0 ? [] : await db
    .select({ id: issues.id, task: issues.identifier })
    .from(issueThreadInteractions)
    .innerJoin(issues, and(eq(issues.id, issueThreadInteractions.issueId), eq(issues.companyId, issueThreadInteractions.companyId)))
    .innerJoin(issueComments, messages)
    .where(and(ofTheAgent, inArray(issueThreadInteractions.issueId, wroteOnTasks), openAtMessage(sql`coalesce(${issueThreadInteractions.dismissedAt}, ${issueThreadInteractions.resolvedAt})`),
      wroteOn(issueThreadInteractions.issueId, issueThreadInteractions.createdAt)))
    .limit(1);
  if (written) return `task ${written.task ?? written.id}`;

  const theirs = sql`(${issueThreadInteractions.resolvedByUserId} = ${input.personUserId} or ${issueThreadInteractions.dismissedByUserId} = ${input.personUserId})`;
  const cards = await db
    .select({
      id: issueThreadInteractions.id,
      sourceRunId: issueThreadInteractions.sourceRunId,
      kind: issueThreadInteractions.kind,
      status: issueThreadInteractions.status,
      dismissedAt: issueThreadInteractions.dismissedAt,
      resolvedByUserId: issueThreadInteractions.resolvedByUserId,
      outcome: sql<string | null>`${issueThreadInteractions.result} ->> 'outcome'`,
      answerIsHere: sql<boolean>`${issueQuestionResponseDeliveries.id} is not null`,
      itemDecided: sql<boolean>`${itemAt} is not null`,
      closedWithWords: sql<boolean>`coalesce(${theirs} and ${issueThreadInteractions.status} in ('accepted', 'cancelled')
        and ${hasWords(sql`coalesce(${issueThreadInteractions.result} ->> 'reason', ${issueThreadInteractions.result} ->> 'cancellationReason')`)}, false)`,
      reopened: sql<boolean>`${reopened}`,
      expiredByThem: sql<boolean>`coalesce(${issueThreadInteractions.status} = 'expired' and ${issueThreadInteractions.resolvedByUserId} = ${input.personUserId}
        and ${issueThreadInteractions.result} ->> 'outcome' is distinct from 'issue_closed', false)`,
      closedByMessage: sql<boolean>`coalesce(${issueThreadInteractions.result} ->> 'commentId' = any(${sql.param(ids)}::text[]), false)`,
      theirs: sql<boolean>`coalesce(${theirs}, false)`,
      madeInThisTurn: sql<boolean>`${issueThreadInteractions.createdAt} >= ${turnStart}`,
    })
    .from(issueThreadInteractions)
    .leftJoin(issueQuestionResponseDeliveries, and(
      eq(issueQuestionResponseDeliveries.interactionId, issueThreadInteractions.id),
      eq(issueQuestionResponseDeliveries.companyId, issueThreadInteractions.companyId),
      eq(issueQuestionResponseDeliveries.status, "delivered"),
      eq(issueQuestionResponseDeliveries.targetRunId, run.id),
    ))
    // On whatever task it stands: a turn can ask elsewhere than in the chat.
    .where(and(ofTheAgent, gte(decidedAt, firstMessage)));
  const decided = cards.filter((card) => !leavesMessageStanding(card, card.sourceRunId ? card.sourceRunId === run.id : card.madeInThisTurn));
  if (decided.length === 0) return null;
  // Their own No counts from any turn. A plain yes, an answer that this turn has, and what another member decided count only from
  // a turn that had the message.
  const saidYes = (card: (typeof cards)[number]) => !card.itemDecided && !card.closedWithWords && !card.reopened &&
    ((card.status === "accepted" && card.kind === "request_confirmation") || (["accepted", "answered"].includes(card.status) && card.answerIsHere));
  const ownNo = decided.filter((card) => (card.theirs || card.itemDecided) && !saidYes(card)).map(({ id }) => id);
  const [row] = await db
    .select({ issueId: issues.id, task: issues.identifier })
    .from(issueThreadInteractions)
    .innerJoin(issues, and(eq(issues.id, issueThreadInteractions.issueId), eq(issues.companyId, issueThreadInteractions.companyId)))
    .innerJoin(issueComments, and(messages, sinceMessage(decidedAt)))
    .leftJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, issueThreadInteractions.sourceRunId),
      eq(heartbeatRuns.companyId, issueThreadInteractions.companyId),
      eq(heartbeatRuns.agentId, input.agentId),
    ))
    .where(and(ofTheAgent, inArray(issueThreadInteractions.id, decided.map(({ id }) => id)), or(
      ownNo.length ? inArray(issueThreadInteractions.id, ownNo) : undefined,
      hadMessage,
      and(isNull(issueThreadInteractions.sourceRunId), gt(issueThreadInteractions.createdAt, issueComments.createdAt)),
    )))
    .limit(1);
  if (!row) return null;
  return row.issueId === issueId ? "a card in this chat" : `a card on task ${row.task ?? row.issueId}`;
}
