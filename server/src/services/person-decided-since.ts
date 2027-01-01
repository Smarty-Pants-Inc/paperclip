import { and, eq, exists, gt, gte, inArray as drizzleInArray, is, isNotNull, isNull, lt, ne, not, notExists, notInArray, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { alias, PgColumn } from "drizzle-orm/pg-core";
import {
  activityLog,
  approvalComments,
  approvals,
  companySecretProposals,
  decisions,
  decisionTargetIssues,
  documentAnnotationComments,
  documentRevisions,
  documents,
  heartbeatRunEvents,
  heartbeatRuns,
  issueApprovals,
  issueComments,
  issueExecutionDecisions,
  issueQuestionResponseDeliveries,
  issues,
  issueThreadInteractions,
  issueTreeHoldMembers,
  issueTreeHolds,
  recordRequirements,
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

/** What `decidedSince` returns for a task that is gone: there is nothing to read there any more. */
export const DELETED_TASK = "a task that was deleted since";

const UUID_RE = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

type Entry = { action: PgColumn; details: PgColumn };

/**
 * Whether by this entry of the activity log the agent wrote something on a task other than a comment or a card, or handed it over.
 * A plugin that does it for the agent names the changes under `patch`.
 */
function agentWrote(entry: Entry): SQL {
  return sql`(${entry.action} in ('issue.assigned', 'issue.handed_off', 'issue.reassigned', 'issue.attachment_added', 'issue.work_product_created',
      'issue.work_product_updated')
    or (${entry.action} like 'issue.document%' and ${entry.action} <> 'issue.document_annotation_remapped')
    or (${entry.action} = 'issue.updated' and not coalesce(${entry.details} ? 'interactionId', false)
      and (${entry.details} ?| array['title', 'description', 'assigneeUserId', 'assigneeAgentId']
        or ${entry.details} -> 'patch' ?| array['title', 'description', 'assigneeUserId', 'assigneeAgentId']
        or (not ${entry.details} ? '_previous' and ${entry.details} ->> 'status' = ${entry.details} ->> 'previousStatus'))))`;
}

/** By opening a Markdown file the person makes, or brings up to date, the document that they read it in. */
const openedFile = (entry: Entry): SQL => sql`coalesce(${entry.action} like 'issue.document%' and ${entry.details} -> 'artifactReviewDocument' = 'true'::jsonb, false)`;

/**
 * What the person can do on a task that says nothing about a question there; everything else that the activity log has under their
 * name does, also an action that is added later. Reading and sorting say nothing. A card has a rule of its own, with the change of
 * the task that comes with its decision (that entry names the card), and so has a comment, which counts by its last change. Closed
 * as done without a word is a plain yes. A file that they open says nothing either, nor does an open browser panel that fits itself.
 */
function saysNothing(entry: Entry): SQL {
  return sql`coalesce(${entry.action} in ('issue.read_marked', 'issue.read_unmarked', 'issue.inbox_archived', 'issue.inbox_unarchived',
      'issue.attachment.read', 'issue.break_glass_read', 'issue.tree_control_previewed', 'issue.document_annotation_remapped', 'issue.completed', 'browser.resized', 'browser.viewing') or ${openedFile(entry)}
    or ${entry.action} like 'issue.file_resource%' or ${entry.action} like 'issue.thread_interaction%' or ${entry.action} like 'issue.interaction%'
    or ${entry.action} like 'issue.comment%' or ${entry.action} like 'issue.queued_comment%'
    or (${entry.action} = 'issue.updated' and (${entry.details} ? 'interactionId' or (${entry.details} ->> 'status' = 'done'
      and not ${entry.details} ?| array['title', 'description', 'assigneeUserId', 'assigneeAgentId']))), false)`;
}

/**
 * Whether by this entry the person put words on a task other than a comment: into its text, a document or a file, with a vote, or as
 * the reason of a pause or a cancel.
 */
function putWords(entry: Entry): SQL {
  return sql`((${entry.action} = 'issue.updated' and ${entry.details} ?| array['title', 'description']) or ${entry.action} = 'issue.attachment_added'
    or (${entry.action} like 'issue.tree_hold_%' and coalesce(btrim(${entry.details} ->> 'reason'), '') <> '')
    or (${entry.action} like 'issue.document%' and ${entry.action} <> 'issue.document_annotation_remapped' and not ${openedFile(entry)})
    or (${entry.action} = 'issue.feedback_vote_saved' and (${entry.details} ->> 'vote' is distinct from 'up' or ${entry.details} ->> 'hasReason' = 'true')))`;
}

// Keep the decision predicates below unchanged. Drizzle otherwise expands each
// touched id into its own bind (and spreads the whole list onto the JS stack).
// Bind long lists once, with the column's type, also for text ids of gone tasks.
const inArray: typeof drizzleInArray = (column: SQLWrapper, values: readonly unknown[] | SQLWrapper) => {
  if (Array.isArray(values) && values.length > 512 && is(column, PgColumn) && values.every(id => typeof id === "string")) {
    if (column.getSQLType() === "uuid") return sql`${column} = any(${sql.param(values)}::uuid[])`;
    if (column.getSQLType() === "text") return sql`${column} = any(${sql.param(values)}::text[])`;
  }
  return drizzleInArray(column, values);
};

/**
 * Whether the person has decided or written, after one of these messages, on something that their own agent has asked them: an
 * approval, a card, a standalone decision, a task that it gave to review, a tool call or a secret that waits for a yes, a task
 * that it made for them or handed to them, a document that it wrote. It does not matter which turn asked, as long as the question
 * was still open at the message or came later. More counts for a turn of the message itself: a permission prompt that was
 * declined, whatever it was for, and anything that the turn wrote on a task, as a comment, in its text or in a file, or under
 * somebody else's approval, because it can ask there too. Everything that the person did there ends the message, except what is named here as leaving it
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
 * decision, on a task under review, where such a turn wrote, on a task that the agent made for them, or on its document. Where
 * the question stands in a task, whatever else they do there counts too (`saysNothing` names what does not), also a cancel or a
 * pause that reaches it from a task above. None of it wakes anybody, so the turn does not know of it. Of the chat itself only
 * votes, documents and work products are read here: the newest message has a rule of its own (currentMessage in owner-primary-agent-answers.ts). Any
 * sign-in under the person's name counts, it only refuses; an agent's or somebody else's comment does not, nor a deleted one,
 * and an edited one counts from its last change. An approval that the agent or a review sends in again loses the fields of the
 * first answer, so that answer is read from the activity log. So is a task that was deleted: whoever did it, it ends the message
 * if the agent had been there, since the person may have answered there and the server cannot tell any more.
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
  // As a value and not as a query, so that the database can use its index on the time.
  const [first] = await db.select({ at: sql`date_trunc('milliseconds', min(${issueComments.createdAt}))`.mapWith(issueComments.createdAt) })
    .from(issueComments).where(messages);
  if (!first?.at) return null;
  const firstMessage = sql`${first.at.toISOString()}::timestamptz`;
  // Not older than the message: equal times refuse. JavaScript wrote some of these times, so they carry milliseconds only.
  const sinceMessage = (at: SQL | PgColumn) => sql`${at} >= date_trunc('milliseconds', ${issueComments.createdAt})`;
  /** Still open at the message, or asked later: what was settled before it is an old matter. */
  const openAtMessage = (settledAt: SQL | PgColumn) => sql`(${settledAt} is null or ${sinceMessage(settledAt)})`;
  const hasWords = (text: SQL) => sql`coalesce(btrim(${text}), '') <> ''`;
  const words = alias(issueComments, "words");
  const agentsVersion = alias(documentRevisions, "agents_version");
  const wordsAt = sql`date_trunc('milliseconds', greatest(${words.createdAt}, ${words.updatedAt}))`;
  const theirWords = and(eq(words.companyId, input.companyId), ne(words.issueId, issueId), eq(words.authorUserId, input.personUserId),
    isNull(words.authorAgentId), isNull(words.derivedAuthorAgentId), isNull(words.deletedAt));
  /** The person's own comment on this task, after the message and after the agent asked. */
  const wroteOn = (task: PgColumn | SQL, asked: PgColumn | SQL) => exists(db.select({ id: words.id }).from(words).where(and(
    theirWords, sql`${words.issueId} = ${task}`, sinceMessage(wordsAt), sql`${wordsAt} >= date_trunc('milliseconds', ${asked})`)));

  /** Whether the agent wrote this document, or a version of it, by then. */
  const writtenByAgent = (documentId: PgColumn, by: PgColumn) => or(
    exists(db.select({ id: documents.id }).from(documents).where(and(eq(documents.companyId, input.companyId), sql`${documents.id} = ${documentId}`,
      eq(documents.createdByAgentId, input.agentId)))),
    exists(db.select({ id: agentsVersion.id }).from(agentsVersion).where(and(eq(agentsVersion.companyId, input.companyId),
      sql`${agentsVersion.documentId} = ${documentId}`, eq(agentsVersion.createdByAgentId, input.agentId), sql`${agentsVersion.createdAt} <= ${by}`))));

  const onRecord = and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "approval"),
    sql`${activityLog.entityId} = ${approvals.id}::text`);
  // An agent can take the link between an approval and a task away. What they wrote on that task is about the approval all the same.
  // Read once and not for each approval: the log is long, and these entries are few.
  const unlinked = (await db.select({ issueId: activityLog.entityId, approvalId: sql<string | null>`${activityLog.details} ->> 'approvalId'` }).from(activityLog)
    .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.action, "issue.approval_unlinked"),
      gte(activityLog.createdAt, firstMessage)))).filter(({ issueId: task, approvalId }) => UUID_RE.test(task) && UUID_RE.test(approvalId ?? ""));
  // A record's review keeps one approval, and on it the name of the first who asked, also when this agent asks for it too. Only the
  // log says that. Read once as well, and only for reviews that are open or were settled since. Which review it is stands in the
  // approval too, for when somebody has taken the requirement off the record.
  const askedReview = alias(activityLog, "asked_review");
  const reviews = (await db.select({ id: approvals.id }).from(approvals)
    .leftJoin(recordRequirements, and(eq(recordRequirements.approvalId, approvals.id), eq(recordRequirements.companyId, approvals.companyId)))
    .where(and(eq(approvals.companyId, input.companyId), or(isNull(approvals.decidedAt), gte(approvals.decidedAt, firstMessage)),
      exists(db.select({ id: askedReview.id }).from(askedReview).where(and(eq(askedReview.companyId, input.companyId), eq(askedReview.entityType, "record"),
        sql`${askedReview.entityId} = coalesce(${recordRequirements.recordId}::text, ${approvals.payload} ->> 'recordId')`,
        eq(askedReview.agentId, input.agentId), eq(askedReview.action, "coordination.record_review_requested"),
        sql`${askedReview.details} -> 'recordRequirementIds' ? coalesce(${recordRequirements.id}::text, ${approvals.payload} ->> 'recordRequirementId')`))))))
    .map(({ id }) => id);
  /** An approval that the agent asked for. */
  const askedFor = or(eq(approvals.requestedByAgentId, input.agentId), reviews.length > 0 ? inArray(approvals.id, reviews) : undefined);
  const askedAt = sql`greatest(${approvals.createdAt}, (${db.select({ at: sql`max(${activityLog.createdAt})` }).from(activityLog)
    .where(and(onRecord, eq(activityLog.action, "approval.resubmitted"), eq(activityLog.agentId, input.agentId)))}))`;
  // It can ask in a comment under any other approval too. That comment keeps no run, so its time says that it belongs to the message.
  const wroteUnder = await db.select({ id: approvalComments.approvalId, at: sql`min(${approvalComments.createdAt})`.mapWith(approvalComments.createdAt) })
    .from(approvalComments).where(and(eq(approvalComments.companyId, input.companyId), eq(approvalComments.authorAgentId, input.agentId),
      gte(approvalComments.createdAt, firstMessage))).groupBy(approvalComments.approvalId);
  // Both lists go into the queries as rows: one condition for all of them, however many approvals the agent wrote under.
  const askedUnder = wroteUnder.map(({ id }) => id);
  const underRows = sql`unnest(${sql.param(askedUnder)}::uuid[], ${sql.param(wroteUnder.map(({ at }) => at.toISOString()))}::text[]) as asked_under(approval, at)`;
  const underAt = sql`asked_under.at::timestamptz`;
  const goneLinks = sql`unnest(${sql.param(unlinked.map((row) => row.issueId))}::uuid[], ${sql.param(unlinked.map((row) => row.approvalId))}::uuid[]) as gone_link(task, approval)`;
  /** What the person did on an approval that ends the message. `wrote`: when the agent wrote under it, if that is how it asked there. */
  const answeredApproval = (wrote?: SQL) => {
    const since = (at: SQL | PgColumn) => wrote ? and(sinceMessage(at), sql`${at} >= ${wrote}`) : sinceMessage(at);
    const asked = wrote ?? askedAt, onItsTask = wrote ?? approvals.createdAt;
    return or(
      and(
        eq(approvals.decidedByUserId, input.personUserId),
        ne(approvals.status, "pending"),
        since(approvals.decidedAt),
        or(ne(approvals.status, "approved"), hasWords(sql`${approvals.decisionNote}`),
          and(gt(asked, issueComments.createdAt), sql`${asked} < ${turnStart}`)),
      ),
      // Asked for again, it has lost the note of a yes, and the log does not keep it: that yes may have been a No in words.
      exists(db.select({ id: activityLog.id }).from(activityLog).where(and(onRecord,
        or(inArray(activityLog.action, ["approval.revision_requested", "approval.rejected"]),
          and(eq(activityLog.action, "approval.approved"), eq(approvals.status, "pending"))),
        eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), since(activityLog.createdAt)))),
      // A record's page keeps the decision in its own entry, also when the review is asked for again.
      inArray(approvals.id, db.select({ id: recordRequirements.approvalId }).from(activityLog).innerJoin(recordRequirements, and(
        eq(recordRequirements.companyId, activityLog.companyId), sql`${recordRequirements.id}::text = ${activityLog.entityId}`)).where(and(
        eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "record_requirement"), eq(activityLog.action, "coordination.record_review_decided"),
        eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, wrote ?? firstMessage),
        isNotNull(recordRequirements.approvalId),
        or(sql`${activityLog.details} ->> 'decision' is distinct from 'approved'`, hasWords(sql`${activityLog.details} ->> 'note'`))))),
      and(wrote ? undefined : openAtMessage(approvals.decidedAt), or(
        exists(db.select({ id: approvalComments.id }).from(approvalComments).where(and(eq(approvalComments.companyId, input.companyId),
          eq(approvalComments.approvalId, approvals.id), eq(approvalComments.authorUserId, input.personUserId), isNull(approvalComments.authorAgentId),
          since(sql`date_trunc('milliseconds', greatest(${approvalComments.createdAt}, ${approvalComments.updatedAt}))`)))),
        exists(db.select({ id: issueApprovals.issueId }).from(issueApprovals).where(and(eq(issueApprovals.companyId, input.companyId),
          eq(issueApprovals.approvalId, approvals.id), wroteOn(issueApprovals.issueId, onItsTask)))),
        unlinked.length === 0 ? undefined : sql`exists (select 1 from ${goneLinks} where gone_link.approval = ${approvals.id} and ${wroteOn(sql`gone_link.task`, onItsTask)})`,
      )),
    );
  };
  const [approval] = [
    ...await db.select({ id: approvals.id }).from(approvals).innerJoin(issueComments, messages)
      .where(and(eq(approvals.companyId, input.companyId), askedFor, answeredApproval())).limit(1),
    ...askedUnder.length === 0 ? [] : await db.select({ id: approvals.id }).from(approvals).innerJoin(issueComments, messages)
      .innerJoin(underRows, sql`asked_under.approval = ${approvals.id}`)
      .where(and(eq(approvals.companyId, input.companyId), inArray(approvals.id, askedUnder), answeredApproval(underAt))).limit(1),
  ];
  if (approval) return `approval ${approval.id}`;

  // A decision on a record's page also where no open approval stands behind it: another agent is the reviewer, the review was
  // approved before the message, or the requirement is off the record by now.
  const [recordReview] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
    eq(activityLog.entityType, "record_requirement"), eq(activityLog.action, "coordination.record_review_decided"),
    eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, firstMessage),
    or(sql`${activityLog.details} ->> 'decision' is distinct from 'approved'`, hasWords(sql`${activityLog.details} ->> 'note'`)),
    exists(db.select({ id: askedReview.id }).from(askedReview).where(and(eq(askedReview.companyId, input.companyId), eq(askedReview.entityType, "record"),
      sql`${askedReview.entityId} = ${activityLog.details} ->> 'recordId'`, eq(askedReview.agentId, input.agentId),
      eq(askedReview.action, "coordination.record_review_requested"), sql`${askedReview.details} -> 'recordRequirementIds' ? ${activityLog.entityId}`))))).limit(1);
  // They can also settle it on the record itself: waive the requirement, call it not applicable, or take it off. The requirement names
  // them only until somebody clears that again, which their agent may do, so their own entry for the record counts as well. It counts
  // for a requirement that the agent asked about, and only when that review was not over before the message.
  const settledByThem = recordReview ? [] : [...new Set([
    ...(await db.select({ id: recordRequirements.id }).from(recordRequirements).where(and(eq(recordRequirements.companyId, input.companyId),
      eq(recordRequirements.resolvedByUserId, input.personUserId), isNotNull(recordRequirements.overrideOutcome),
      gte(recordRequirements.resolvedAt, firstMessage)))).map(({ id }) => id),
    ...(await db.select({ ids: sql<unknown>`${activityLog.details} -> 'settledRecordRequirementIds'` }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
      eq(activityLog.entityType, "record"), eq(activityLog.action, "coordination.record_requirements_updated"), eq(activityLog.actorType, "user"),
      eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, firstMessage)))).flatMap(({ ids: named }) => Array.isArray(named) ? named.map(String) : []),
  ])].filter((id) => UUID_RE.test(id));
  const overBefore = alias(activityLog, "over_before");
  const [settled] = recordReview ? [recordReview] : settledByThem.length === 0 ? [] : await db.select({ id: askedReview.id }).from(askedReview)
    .innerJoin(sql`unnest(${sql.param(settledByThem)}::text[]) as settled(id)`, sql`${askedReview.details} -> 'recordRequirementIds' ? settled.id`)
    .where(and(eq(askedReview.companyId, input.companyId), eq(askedReview.entityType, "record"), eq(askedReview.agentId, input.agentId),
      eq(askedReview.action, "coordination.record_review_requested"),
      not(exists(db.select({ id: overBefore.id }).from(overBefore).where(and(eq(overBefore.companyId, input.companyId), eq(overBefore.entityType, "record_requirement"),
        sql`${overBefore.entityId} = settled.id`, eq(overBefore.action, "coordination.record_review_decided"), gte(overBefore.createdAt, askedReview.createdAt),
        lt(overBefore.createdAt, firstMessage))))),
      not(exists(db.select({ id: approvals.id }).from(approvals).where(and(eq(approvals.companyId, input.companyId),
        sql`${approvals.payload} ->> 'recordRequirementId' = settled.id`, gte(approvals.decidedAt, askedReview.createdAt), lt(approvals.decidedAt, firstMessage))))))).limit(1);
  if (settled) return "a record's review";

  // Words that they gave when they put a card, an approval or a decision away in their Inbox, or handed it on. It stays open.
  const askedOrWroteUnder = or(askedFor, askedUnder.length === 0 ? undefined : inArray(approvals.id, askedUnder));
  // Their ids are read first: compared as text, the database could not use its index on them.
  const putAwayIds = (await db.selectDistinct({ id: sql<string | null>`${activityLog.details} ->> 'sourceId'` }).from(activityLog)
    .where(and(eq(activityLog.companyId, input.companyId), inArray(activityLog.action, ["attention.closed", "attention.transferred", "decision_queue_item.removed"]),
      eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, firstMessage),
      hasWords(sql`${activityLog.details} ->> 'reason'`)))).map(({ id }) => id ?? "").filter((id) => UUID_RE.test(id));
  const [putAway] = putAwayIds.length === 0 ? [] : [
    ...await db.select({ id: approvals.id }).from(approvals)
      .where(and(eq(approvals.companyId, input.companyId), inArray(approvals.id, putAwayIds), askedOrWroteUnder)).limit(1),
    ...await db.select({ id: decisions.id }).from(decisions)
      .where(and(eq(decisions.companyId, input.companyId), inArray(decisions.id, putAwayIds), eq(decisions.originAgentId, input.agentId))).limit(1),
    ...await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, input.companyId),
      inArray(issueThreadInteractions.id, putAwayIds), eq(issueThreadInteractions.createdByAgentId, input.agentId))).limit(1),
  ];
  if (putAway) return "a request in their Inbox";

  /** What a decision is about: the task that it was asked on, which is the chat itself for one asked there, and every task that its choices would change. */
  const aboutTask = (test: (task: PgColumn) => SQL | undefined) => or(test(decisions.originIssueId),
    exists(db.select({ id: decisionTargetIssues.issueId }).from(decisionTargetIssues).where(and(eq(decisionTargetIssues.companyId, input.companyId),
      eq(decisionTargetIssues.decisionId, decisions.id), test(decisionTargetIssues.issueId)))));
  // One that expired, or that the agent took back, has no time of a decision. Its last change says when it was over.
  const decisionOver = sql`case when ${decisions.status} = 'open' then null else coalesce(${decisions.decidedAt}, ${decisions.updatedAt}) end`;
  const [decision] = await db
    .select({ id: decisions.id })
    .from(decisions)
    .innerJoin(issueComments, messages)
    .where(and(
      eq(decisions.companyId, input.companyId),
      eq(decisions.originAgentId, input.agentId),
      or(
        and(eq(decisions.decidedByUserId, input.personUserId), sinceMessage(decisions.decidedAt)),
        and(openAtMessage(decisionOver), aboutTask((task) => wroteOn(task, decisions.createdAt))),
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
  // A comment on a task in a channel, and what comes from the command line, keeps no run. There its time says that it belongs to the message.
  const byTheseTurns = (runId: PgColumn, at: PgColumn) => or(inArray(runId, turns), and(isNull(runId), sinceMessage(at)));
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
  const wroteOnTasks = (await db.selectDistinct({ id: words.issueId }).from(words).where(and(theirWords, gte(wordsAt, firstMessage)))).map(({ id }) => id);
  const actedOnTasks = [
    ...await db.selectDistinct({ id: activityLog.entityId }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
      eq(activityLog.entityType, "issue"), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId),
      gte(activityLog.createdAt, firstMessage), or(isNotNull(sql`${activityLog.details} ->> 'status'`), not(saysNothing(activityLog))))),
    ...await db.selectDistinct({ id: issueExecutionDecisions.issueId }).from(issueExecutionDecisions).where(and(
      eq(issueExecutionDecisions.companyId, input.companyId), eq(issueExecutionDecisions.actorUserId, input.personUserId),
      gte(issueExecutionDecisions.createdAt, firstMessage))),
  ].map(({ id }) => id);

  // A document that the agent wrote, on whatever task: their note on it, or their own change of it.
  const [noted] = await db.select({ issueId: documentAnnotationComments.issueId }).from(documentAnnotationComments)
    .innerJoin(issueComments, messages).where(and(eq(documentAnnotationComments.companyId, input.companyId),
      eq(documentAnnotationComments.authorUserId, input.personUserId), isNull(documentAnnotationComments.authorAgentId),
      sinceMessage(sql`date_trunc('milliseconds', greatest(${documentAnnotationComments.createdAt}, ${documentAnnotationComments.updatedAt}))`),
      writtenByAgent(documentAnnotationComments.documentId, documentAnnotationComments.createdAt))).limit(1);
  const [changed] = noted ? [noted] : await db.select({ issueId: sql<string | null>`null` }).from(documentRevisions)
    .innerJoin(issueComments, messages).where(and(eq(documentRevisions.companyId, input.companyId),
      eq(documentRevisions.createdByUserId, input.personUserId), isNull(documentRevisions.createdByAgentId),
      gte(documentRevisions.createdAt, firstMessage), sinceMessage(documentRevisions.createdAt),
      writtenByAgent(documentRevisions.documentId, documentRevisions.createdAt))).limit(1);
  if (changed) return "a document that you wrote";

  // In the chat itself, besides their messages: a vote against a message, or one with a reason, what they do there on a document, and a
  // piece of work that they send back, or take away after a turn of the message handed it in. Opening its file says nothing. A piece
  // that they put there or changed themselves also brings its document up to date, and that does count.
  const handedIn = alias(activityLog, "handed_in"), theirPiece = alias(activityLog, "their_piece");
  const [inChat] = await db.select({ id: activityLog.id }).from(activityLog).innerJoin(issueComments, messages).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
    eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), sinceMessage(activityLog.createdAt), or(
      and(eq(activityLog.action, "issue.feedback_vote_saved"),
        sql`(${activityLog.details} ->> 'vote' is distinct from 'up' or ${activityLog.details} ->> 'hasReason' = 'true')`),
      and(eq(activityLog.action, "issue.work_product_updated"),
        sql`'changes_requested' in (${activityLog.details} ->> 'reviewState', ${activityLog.details} ->> 'status')`),
      and(eq(activityLog.action, "issue.work_product_deleted"), exists(db.select({ id: handedIn.id }).from(handedIn).where(and(eq(handedIn.companyId, input.companyId),
        eq(handedIn.entityType, "issue"), sql`${handedIn.entityId} = ${activityLog.entityId}`, eq(handedIn.action, "issue.work_product_created"),
        eq(handedIn.agentId, input.agentId), sql`${handedIn.details} ->> 'workProductId' = ${activityLog.details} ->> 'workProductId'`,
        byTheseTurns(handedIn.runId, handedIn.createdAt))))),
      and(sql`${activityLog.action} like 'issue.document%'`, ne(activityLog.action, "issue.document_annotation_remapped"),
        or(not(openedFile(activityLog)), exists(db.select({ id: theirPiece.id }).from(theirPiece).where(and(eq(theirPiece.companyId, input.companyId),
          eq(theirPiece.entityType, "issue"), sql`${theirPiece.entityId} = ${activityLog.entityId}`, eq(theirPiece.actorType, "user"), eq(theirPiece.actorId, input.personUserId),
          inArray(theirPiece.action, ["issue.work_product_created", "issue.work_product_updated"]), sinceMessage(theirPiece.createdAt),
          sql`${theirPiece.details} ->> 'workProductId' = ${activityLog.details} ->> 'workProductId'`)))))))).limit(1);
  if (inChat) return "a message or a document in this chat";

  // A deleted task takes its text, its comments and its cards with it, and the person's No there too. Their own agent can delete it.
  // Only the log still says that the agent was there, or had an approval linked to it, and not for certain what the person did. The
  // deletion itself is logged a little after it, so a task that they had touched and that is not there any more counts as well.
  const touched = await db.selectDistinct({ id: activityLog.entityId, deleted: sql<boolean>`${activityLog.action} = 'issue.deleted'` }).from(activityLog)
    .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), gte(activityLog.createdAt, firstMessage),
      or(eq(activityLog.action, "issue.deleted"), and(eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId)))));
  const stillThere = new Set(touched.length === 0 ? [] : (await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId),
    inArray(issues.id, touched.map(({ id }) => id).filter((id) => UUID_RE.test(id)))))).map(({ id }) => id));
  const gone = touched.filter(({ id, deleted }) => deleted || !stillThere.has(id)).map(({ id }) => id);
  // The approval of a hire names its tasks in the hire's own entry, and somebody else can link an approval to a task later.
  const [wasThere] = gone.length === 0 ? [] : await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId), or(
    and(eq(activityLog.agentId, input.agentId), or(
      and(eq(activityLog.entityType, "issue"), inArray(activityLog.entityId, gone)),
      and(inArray(activityLog.entityType, ["approval", "agent"]), sql`${activityLog.details} -> 'issueIds' ?| ${sql.param(gone)}::text[]`))),
    askedUnder.length === 0 ? undefined : and(eq(activityLog.entityType, "approval"), inArray(activityLog.entityId, askedUnder),
      sql`${activityLog.details} -> 'issueIds' ?| ${sql.param(gone)}::text[]`),
    and(eq(activityLog.entityType, "issue"), inArray(activityLog.entityId, gone), eq(activityLog.action, "issue.approval_linked"),
      exists(db.select({ id: approvals.id }).from(approvals).where(and(eq(approvals.companyId, input.companyId),
        askedOrWroteUnder,
        sql`${approvals.id}::text = ${activityLog.details} ->> 'approvalId'`))))))).limit(1);
  // A task that a decision was only about goes with its link to it, but the decision still names it.
  const [decisionOnIt] = wasThere || gone.length === 0 ? [] : await db.select({ id: decisions.id }).from(decisions).where(and(eq(decisions.companyId, input.companyId),
    eq(decisions.originAgentId, input.agentId), or(eq(decisions.status, "open"), gte(sql`coalesce(${decisions.decidedAt}, ${decisions.updatedAt})`, firstMessage)),
    sql`${decisions.targetSnapshots} ?| ${sql.param(gone)}::text[]`)).limit(1);
  if (wasThere || decisionOnIt) return DELETED_TASK;

  const askedInWords = alias(issueComments, "asked_in_words");
  const [replied] = wroteOnTasks.length === 0 ? [] : await db
    .select({ id: issues.id, task: issues.identifier })
    .from(askedInWords)
    .innerJoin(issues, and(eq(issues.id, askedInWords.issueId), eq(issues.companyId, askedInWords.companyId)))
    .innerJoin(issueComments, messages)
    .where(and(eq(askedInWords.companyId, input.companyId), eq(askedInWords.authorAgentId, input.agentId), inArray(askedInWords.issueId, wroteOnTasks),
      byTheseTurns(askedInWords.createdByRunId, askedInWords.createdAt), wroteOn(askedInWords.issueId, askedInWords.createdAt)))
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

  // A task that a turn of the message made or wrote on, and one that the agent made for them or handed to them and that was still
  // open: the question can stand in its title, its text or a file.
  // A cancel or a pause of a task reaches every task under it, and the log names only the one on top. The hold names them all. One
  // that stood still already is skipped, but words given with the hold are for it too.
  const theirHold = (more?: SQL) => db.select({ id: issueTreeHoldMembers.issueId }).from(issueTreeHolds)
    .innerJoin(issueTreeHoldMembers, and(eq(issueTreeHoldMembers.holdId, issueTreeHolds.id), eq(issueTreeHoldMembers.companyId, issueTreeHolds.companyId)))
    .where(and(eq(issueTreeHolds.companyId, input.companyId), eq(issueTreeHolds.createdByUserId, input.personUserId), inArray(issueTreeHolds.mode, ["cancel", "pause"]),
      gte(issueTreeHolds.createdAt, firstMessage), or(eq(issueTreeHoldMembers.skipped, false), hasWords(sql`${issueTreeHolds.reason}`)), more));
  const ownTasks = [...new Set([...wroteOnTasks, ...actedOnTasks])].filter((id) => UUID_RE.test(id));
  const touchedTasks = [...new Set([...ownTasks, ...(await theirHold()).map(({ id }) => id)])];
  const given = alias(activityLog, "given");
  const askedThere = alias(issueComments, "asked_there");
  const askedCard = alias(issueThreadInteractions, "asked_card");
  const did = alias(activityLog, "did");
  /** What they wrote or did on this task, after the message and after the agent's part. */
  const answeredOn = (asked: PgColumn) => or(wroteOn(issues.id, asked), exists(db.select({ id: did.id }).from(did).where(and(
    eq(did.companyId, input.companyId), eq(did.entityType, "issue"), sql`${did.entityId} = ${issues.id}::text`,
    eq(did.actorType, "user"), eq(did.actorId, input.personUserId), not(saysNothing(did)), sinceMessage(did.createdAt), gte(did.createdAt, asked)))),
    exists(theirHold(and(sql`${issueTreeHoldMembers.issueId} = ${issues.id}`, sinceMessage(issueTreeHolds.createdAt), gte(issueTreeHolds.createdAt, asked)))));
  const leftThem = alias(activityLog, "left_them");
  // A choice of a decision can hand a task on, and no entry on the task says whose it was. The decision itself keeps that.
  const handedOn = touchedTasks.length === 0 ? [] : (await db.select({ before: decisions.targetSnapshots }).from(decisions)
    .where(and(eq(decisions.companyId, input.companyId), gte(decisions.decidedAt, firstMessage))))
    .flatMap(({ before }) => Object.entries(before ?? {})).filter(([id, task]) => UUID_RE.test(id)
      && (task as { assigneeUserId?: unknown } | null)?.assigneeUserId === input.personUserId).map(([id]) => id);
  /** It was theirs at the message: they have it now, or it left them since, by whomever. Handing it back is an answer too. */
  const openForThem = and(openAtMessage(sql`coalesce(${issues.completedAt}, ${issues.cancelledAt})`), or(eq(issues.assigneeUserId, input.personUserId),
    handedOn.length === 0 ? undefined : inArray(issues.id, handedOn),
    exists(db.select({ id: leftThem.id }).from(leftThem).where(and(eq(leftThem.companyId, input.companyId), eq(leftThem.entityType, "issue"),
      sql`${leftThem.entityId} = ${issues.id}::text`, sinceMessage(leftThem.createdAt),
      sql`coalesce(${leftThem.details} #>> '{_previous,assigneeUserId}', ${leftThem.details} ->> 'previousAssigneeUserId') = ${input.personUserId}`)))));
  /** A card, a decision or an approval of the agent's on this task that was still open at the message, or an approval under which it asked. */
  const standsOnIt = (by: PgColumn) => or(
    exists(db.select({ id: askedCard.id }).from(askedCard).where(and(eq(askedCard.companyId, input.companyId), sql`${askedCard.issueId} = ${issues.id}`,
      eq(askedCard.createdByAgentId, input.agentId), openAtMessage(askedCard.resolvedAt), sql`${askedCard.createdAt} <= ${by}`))),
    exists(db.select({ id: decisions.id }).from(decisions).where(and(eq(decisions.companyId, input.companyId), aboutTask((task) => sql`${task} = ${issues.id}`),
      eq(decisions.originAgentId, input.agentId), openAtMessage(decisionOver), sql`${decisions.createdAt} <= ${by}`))),
    exists(db.select({ id: approvals.id }).from(approvals).where(and(eq(approvals.companyId, input.companyId),
      or(and(askedFor, openAtMessage(approvals.decidedAt), sql`${approvals.createdAt} <= ${by}`),
        askedUnder.length === 0 ? undefined : sql`exists (select 1 from ${underRows} where asked_under.approval = ${approvals.id} and ${underAt} <= ${by})`),
      or(
        exists(db.select({ id: issueApprovals.issueId }).from(issueApprovals).where(and(eq(issueApprovals.companyId, input.companyId),
          eq(issueApprovals.approvalId, approvals.id), sql`${issueApprovals.issueId} = ${issues.id}`))),
        unlinked.length === 0 ? undefined : sql`exists (select 1 from ${goneLinks} where gone_link.approval = ${approvals.id} and gone_link.task = ${issues.id})`)))));
  const [onTask] = touchedTasks.length === 0 ? [] : await db
    .select({ id: issues.id, task: issues.identifier })
    .from(issues)
    .innerJoin(issueComments, messages)
    .where(and(eq(issues.companyId, input.companyId), inArray(issues.id, touchedTasks), ne(issues.id, issueId), or(
      and(eq(issues.createdByAgentId, input.agentId), or(sinceMessage(issues.createdAt), openForThem), answeredOn(issues.createdAt)),
      exists(db.select({ id: given.id }).from(given).where(and(eq(given.companyId, input.companyId), eq(given.entityType, "issue"),
        sql`${given.entityId} = ${issues.id}::text`, eq(given.agentId, input.agentId), agentWrote(given), answeredOn(given.createdAt),
        or(byTheseTurns(given.runId, given.createdAt), openForThem)))),
      // Asked in a comment: whatever they do there answers it, not only another comment.
      exists(db.select({ id: askedThere.id }).from(askedThere).where(and(eq(askedThere.companyId, input.companyId), sql`${askedThere.issueId} = ${issues.id}`,
        eq(askedThere.authorAgentId, input.agentId), byTheseTurns(askedThere.createdByRunId, askedThere.createdAt), answeredOn(askedThere.createdAt)))),
      // Asked by a card, an approval or a decision that stands on it: their words count there wherever they put them, also as the
      // reason of a cancel or a pause, and also when the approval's link to the task was taken away afterwards.
      exists(db.select({ id: did.id }).from(did).where(and(eq(did.companyId, input.companyId), eq(did.entityType, "issue"),
        sql`${did.entityId} = ${issues.id}::text`, eq(did.actorType, "user"), eq(did.actorId, input.personUserId), sinceMessage(did.createdAt),
        putWords(did), standsOnIt(did.createdAt)))),
      exists(theirHold(and(sql`${issueTreeHoldMembers.issueId} = ${issues.id}`, sinceMessage(issueTreeHolds.createdAt), hasWords(sql`${issueTreeHolds.reason}`),
        standsOnIt(issueTreeHolds.createdAt)))),
    )))
    .limit(1);
  if (onTask) return `task ${onTask.task ?? onTask.id}`;

  // A task that the agent gave to review: decided on, sent back, or written on. An approval counts too, because it always
  // carries words that the person typed.
  const givenToReview = alias(activityLog, "given_to_review");
  const moved = alias(activityLog, "moved");
  const ofThatTask = and(eq(moved.companyId, input.companyId), eq(moved.entityType, "issue"), eq(moved.entityId, givenToReview.entityId),
    isNotNull(sql`${moved.details} ->> 'status'`), gt(moved.createdAt, givenToReview.createdAt));
  const [review] = ownTasks.length === 0 ? [] : await db
    .select({ id: issues.id, task: issues.identifier })
    .from(givenToReview)
    .innerJoin(issues, and(sql`${issues.id}::text = ${givenToReview.entityId}`, eq(issues.companyId, input.companyId), ne(issues.id, issueId)))
    .innerJoin(issueComments, messages)
    .where(and(
      eq(givenToReview.companyId, input.companyId),
      eq(givenToReview.entityType, "issue"),
      inArray(givenToReview.entityId, ownTasks),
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
