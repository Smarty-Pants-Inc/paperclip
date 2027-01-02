import { and, eq, exists, gt, gte, inArray as drizzleInArray, is, isNotNull, isNull, lt, ne, not, notExists, notInArray, notLike, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { alias, PgColumn } from "drizzle-orm/pg-core";
import {
  activityLog,
  activityPluginCallers,
  approvalComments,
  approvals,
  companySecretProposals,
  decisions,
  decisionTargetIssues,
  documentAnnotationComments,
  documentAnnotationThreads,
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
  issueWorkProducts,
  recordRequirements,
  responsibilities,
  responsibilityAreas,
  routineRevisions,
  routines,
  toolActionRequests,
  type Db,
} from "@paperclipai/db";
import { pluginCallersKeptSince } from "./activity-plugin-callers.js";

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

/** The same for a document that the agent wrote, or may have written. */
export const DELETED_DOCUMENT = "a document that was deleted since";

const UUID_RE = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

/** A text of the log as an id, so that the database can use its index on the ids; null for any other text. */
const asId = (text: SQL) => sql`(case when ${text} ~* ${UUID_RE.source}::text then (${text})::uuid end)`;

type Entry = { action: PgColumn; details: PgColumn | SQL };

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

/** Every entry by which a piece of work or a file can come from an agent. All of them name the agent as the actor, not all as `agentId`. */
const HANDS_IN = ["issue.work_product_created", "issue.attachment_added", "issue.completed", "issue.low_trust_output_promoted", "runner.propose_pull_request"];

/**
 * What the person can do with a piece of work that says nothing against it: approve it without words, mark it as merged, or sort it. Any
 * other change counts, also a state or a field that is added later, and an entry that does not name what changed.
 */
function leavesTheWork(entry: Entry): SQL {
  return sql`(${entry.action} = 'issue.work_product_updated' and coalesce(case when jsonb_typeof(${entry.details} -> 'changedKeys') = 'array'
      then (${entry.details} -> 'changedKeys') - array['status', 'reviewState', 'isPrimary', 'healthStatus'] = '[]'::jsonb end, false)
    and coalesce(${entry.details} ->> 'status', 'approved') in ('approved', 'merged') and coalesce(${entry.details} ->> 'reviewState', 'approved') = 'approved')`;
}

/** The entry of a Markdown file's preview: the server writes it under the name of whoever opens the file first, or hands it in. */
function isPreview(entry: Entry): SQL {
  return sql`coalesce(${entry.details} ->> 'artifactReviewDocument' = 'true', false)`;
}

/** What changed by an entry on a page of its own: what is different now, and on the Dashboard and on an older server the fields that it names. */
const changedBy = (entry: Entry) => sql`(case when jsonb_typeof(coalesce(${entry.details} -> 'changedKeys', ${entry.details} -> 'fields')) = 'array'
  then coalesce(${entry.details} -> 'changedKeys', ${entry.details} -> 'fields') end)`;

/**
 * What the person can do on a page of its own that says nothing against a routine, a responsibility, an area or a change of the Dashboard:
 * keep it or turn it on, sort it, read it, ask how it stands, or file something under it. Everything else counts, also an action that is
 * added later: a number, a report or a task under it can be a No. Of a change it goes by what is different now, so sending the same
 * again changes nothing; only letting go of a responsibility or an area counts each time. An entry that comes with another one leaves it
 * to that one. An older server's entry of a routine does not name what changed, and says nothing.
 */
function leavesItsPage(entry: Entry): SQL {
  const keys = changedBy(entry);
  const only = (...names: string[]) => sql`coalesce(${keys} - ${sql.param(names)}::text[] = '[]'::jsonb, false)`;
  const unless = (key: string, on: SQL) => sql`(not coalesce(${keys} ? ${key}::text, false) or coalesce(${on}, false))`;
  return sql`(${entry.action} in ('routine.created', 'routine.revision_created', 'routine.document_annotation_remapped', 'routine.document_annotation_thread_resolved',
      'routine.document_annotation_comment_reaction_added', 'routine.document_annotation_comment_reaction_removed', 'folder.item_moved',
      'responsibility.created', 'responsibility.linked', 'responsibility.database_linked', 'responsibility.metric_display_changed',
      'responsibility.status_update_requested', 'responsibility.bar_conversation_started', 'responsibility_area.created', 'responsibility_area.activated')
    or (${entry.action} in ('routine.updated', 'routine.trigger_updated', 'routine.trigger_restored', 'routine.trigger_setup_finished') and not coalesce(${entry.details} ? 'changedKeys', false))
    or (${entry.action} = 'routine.updated' and ${only("status", "priority", "folderId")} and ${unless("status", sql`${entry.details} ->> 'status' = 'active'`)})
    or (${entry.action} like 'routine.trigger_%' and ${only("enabled", "archived", "setupPending")} and ${unless("enabled", sql`${entry.details} ->> 'enabled' = 'true'`)}
      and ${unless("archived", sql`${entry.details} ->> 'archived' = 'false'`)} and ${unless("setupPending", sql`${entry.details} ->> 'setupPending' = 'false'`)})
    or (${entry.action} = 'routine.event_trigger_upserted' and ${only("enabled")} and ${unless("enabled", sql`${entry.details} ->> 'enabled' = 'true'`)})
    or (${entry.action} in ('responsibility.updated', 'responsibility_area.updated') and ${only("status", "sortOrder")}
      and coalesce(not ${entry.details} -> 'fields' ? 'status' or ${entry.details} ->> 'toStatus' = 'active', false))
    or (${entry.action} = 'responsibility.metric_updated' and ${entry.details} -> 'from' is not distinct from ${entry.details} -> 'to'))`;
}

/**
 * The entries of a Stop on a run. The first two stand on the run and don't name its task. The others come from a connected chat and name it.
 */
const STOPS = ["heartbeat.cancelled", "heartbeat.stop_requested", "chat.stop_requested", "chat.slack_session_stopped", "chat.slack_session_stop_filtered"];

type PageEntry = Pick<typeof activityLog.$inferSelect, "action" | "actorType" | "entityType" | "entityId" | "details" | "createdAt">;

/** What stands on a page of its own. A routine's trigger stands on the routine's. */
const PAGES = ["routine", "routine_trigger", "responsibility", "responsibility_area"];

const MAKES_A_PAGE = ["routine.created", "plugin.managed_routine.created", "responsibility.created", "responsibility_area.created"];

/** What changes nothing on a page of its own: it makes the page, asks or reports how it stands, opens a conversation, or comes with another entry, which decides. */
const CHANGES_NOTHING = [...MAKES_A_PAGE, "routine.revision_created", "routine.standing_check_reported", "responsibility_area.activated", "responsibility.status_reported",
  "responsibility.status_update_requested", "responsibility.bar_conversation_started"];

/**
 * What an entry changed on its page, by names that are the same whichever way it was changed: none when it changed nothing, null when it
 * does not say. What starts a routine goes by its kind, so a schedule has one name on the routine and on its trigger. How a number is
 * drawn hangs on the bar's kind, name and unit. A note on a routine's text changes nothing on the routine.
 */
function whatChanged({ action, details }: PageEntry, fields: string[] | null): string[] | null {
  if (fields?.length === 0 || CHANGES_NOTHING.includes(action) || action.startsWith("routine.document_annotation_")) return [];
  if (action.startsWith("routine.trigger_")) return [String(details?.kind ?? "webhook")];
  if (action.startsWith("routine.event_trigger_")) return ["event trigger"];
  if (action === "folder.item_moved") return ["folderId"];
  if (/^responsibility\.(database_)?(un)?linked$/.test(action)) return [`filed ${details?.targetType ?? "database"} ${details?.targetId ?? details?.databaseId}`];
  if (["responsibility.metric_updated", "responsibility.metric_display_changed"].includes(action) && details?.from === details?.to) return [];
  if (["responsibility.metric_updated", "responsibility.metric_reading_recorded"].includes(action)) return ["metricCurrent"];
  if (action === "responsibility.metric_display_changed") return ["metricKind", "metricName", "metricUnit"];
  if (action === "responsibility.standards_updated") return ["standards"];
  if (action === "responsibility.permissions_updated") return ["permissions"];
  return fields;
}

/** An entry with the id of its page, the fields that it names itself and what it changed. */
function readEntry(entry: PageEntry) {
  const { entityType, entityId, details } = entry;
  const names = details?.changedKeys ?? details?.fields;
  const fields = Array.isArray(names) ? names.map(String) : null;
  return { ...entry, page: entityType === "routine_trigger" ? String(details?.routineId) : entityId, fields, changed: whatChanged(entry, fields) };
}
type ReadEntry = ReturnType<typeof readEntry>;

const shareOne = (some: string[] | null, others: string[] | null) => Boolean(others && some?.some((name) => others.includes(name)));

/** Whether both entries name the same field, of the same trigger if it is one of a trigger. */
const sameField = (one: ReadEntry, other: ReadEntry) => shareOne(one.fields, other.fields) && (one.details?.triggerId ?? null) === (other.details?.triggerId ?? null);

/** The one trigger that an entry of a routine is about. None when the routine was changed as a whole, and its entry names no trigger. */
function triggerOf({ action, entityType, entityId, details }: PageEntry): string | null {
  if (!/^routine\.(event_)?trigger_/.test(action)) return null;
  return entityType === "routine_trigger" ? entityId : typeof details?.triggerId === "string" ? details.triggerId : null;
}

/** Whether the agent changed the routine as a whole by it, so that the version it saved says what became of each trigger. A plugin saves none in its name. */
const changedAsAWhole = ({ action, actorType }: ReadEntry) => actorType === "agent" && ["routine.updated", "routine.revision_restored"].includes(action);

/** A task or a routine also comes under a responsibility with its project. */
const comesWith = (some: string[], others: string[]) => some.some((name) => name.startsWith("filed project ")) && others.some((name) => /^filed (issue|routine) /.test(name));

/**
 * Whether the person may have changed back what a turn of their message had changed on the same page. It is only certain that they did not
 * when both entries say what changed and none of it is the same. An entry that is added later and does not say it counts until it does.
 * Each trigger of a routine stands for itself: turning one on says nothing about another, whatever the turn did with that one. A trigger
 * that the turn added was not there before, so turning it on changes nothing back. A plugin can only add some to its routine, not change one.
 * (That the person adds one is never read here: it always counts.)
 */
function mayChangeBack(turn: ReadEntry, person: ReadEntry): boolean {
  if (person.action === "routine.document_annotation_thread_resolved") {
    return turn.action === "routine.document_annotation_thread_reopened" && turn.details?.threadId === person.details?.threadId;
  }
  const [one, theirs] = [triggerOf(turn), triggerOf(person)];
  if (theirs && turn.actorType === "plugin") return false;
  if (one && theirs && (one !== theirs || turn.action === "routine.trigger_created" || turn.details?.created === true)) return false;
  const [was, is] = [turn.changed, person.changed];
  if (was?.length === 0 || is?.length === 0) return false;
  return !was || !is || shareOne(was, is) || comesWith(was, is) || comesWith(is, was);
}

/**
 * What the person can do on a task that says nothing about a question there; everything else that the activity log has under their
 * name does, also an action that is added later. Reading and sorting say nothing. A card has a rule of its own, with the change of
 * the task that comes with its decision (that entry names the card), and so has a comment, which counts by its last change. Closed
 * as done without a word is a plain yes, and so is a piece of work that they approve (leavesTheWork). A file that they open says
 * nothing either, nor does an open browser panel that fits itself.
 */
function saysNothing(entry: Entry): SQL {
  return sql`coalesce(${entry.action} in ('issue.read_marked', 'issue.read_unmarked', 'issue.inbox_archived', 'issue.inbox_unarchived',
      'issue.attachment.read', 'issue.break_glass_read', 'issue.tree_control_previewed', 'issue.document_annotation_remapped', 'issue.completed', 'browser.resized', 'browser.viewing')
    or ${entry.action} like 'issue.file_resource%' or ${entry.action} like 'issue.thread_interaction%' or ${entry.action} like 'issue.interaction%'
    or ${entry.action} like 'issue.comment%' or ${entry.action} like 'issue.queued_comment%' or ${leavesTheWork(entry)} or ${isPreview(entry)}
    or (${entry.action} = 'issue.updated' and (${entry.details} ? 'interactionId' or (${entry.details} ->> 'status' = 'done'
      and not ${entry.details} ?| array['title', 'description', 'assigneeUserId', 'assigneeAgentId']))), false)`;
}

/**
 * Whether by this entry the person put words on a task other than a comment: into its text, a document or a file, into a piece of work,
 * whoever handed it in (what leavesTheWork names says nothing there either), with a vote, or as the reason of a pause or a cancel. Taking
 * a piece away, or only its file, counts like a change of it.
 */
function putWords(entry: Entry): SQL {
  return sql`((${entry.action} = 'issue.updated' and ${entry.details} ?| array['title', 'description']) or ${entry.action} in ('issue.attachment_added', 'issue.attachment_removed')
    or (${entry.action} like 'issue.work_product%' and not ${leavesTheWork(entry)})
    or (${entry.action} like 'issue.tree_hold_%' and coalesce(btrim(${entry.details} ->> 'reason'), '') <> '')
    or (${entry.action} like 'issue.document%' and ${entry.action} <> 'issue.document_annotation_remapped' and not ${isPreview(entry)})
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
 * that it made for them or handed to them, a document that it wrote, a piece of work or a file that it handed in, a routine, a
 * responsibility or an area that it made or proposed, a change that it made on their Dashboard. It does not matter which turn asked, as
 * long as the question was still open at the message or came later. More counts for a turn of the message itself: a permission prompt
 * that was declined, whatever it was for, and anything that the turn wrote on a task, as a comment, in its text or in a file, under
 * somebody else's approval, or as a note on somebody else's document, and what it changed on a page of the person's own, because it can
 * ask there too. On the text of a routine the agent's note counts from every turn. What a plugin does on a task in the person's name counts
 * like their own. Everything that the person did there ends the message, except what is named here as leaving it standing:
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
 * pause that reaches it from a task above, and a Stop of a run of that task, whichever agent's. Where only a card, an approval or a
 * decision stands on it, their words count (`putWords`). None of it wakes anybody, so the turn does not know of it. Of the chat itself only
 * votes, documents and pieces of work are read here: the newest message has a rule of its own (currentMessage in owner-primary-agent-answers.ts). Any
 * sign-in under the person's name counts, it only refuses; an agent's or somebody else's comment does not, nor a deleted one,
 * and an edited one counts from its last change. An approval that the agent or a review sends in again loses the fields of the
 * first answer, so that answer is read from the activity log. So is a task that was deleted: whoever did it, it ends the message
 * if the agent had been there, since the person may have answered there and the server cannot tell any more. The entry of a deleted
 * document still says who had been there, so there only the person's own part counts, and that they deleted it themselves.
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
  /** What the person did on a task: under their own name, or by a plugin that works for them and not for an agent. Waking an agent changes nothing there. */
  const byThem = (entry: { actorType: PgColumn; actorId: PgColumn; action: PgColumn; details: PgColumn }) => or(
    and(eq(entry.actorType, "user"), eq(entry.actorId, input.personUserId)),
    and(eq(entry.actorType, "plugin"), sql`${entry.details} ->> 'initiatingUserId' = ${input.personUserId}`, isNull(sql`${entry.details} ->> 'initiatingAgentId'`),
      ne(entry.action, "issue.assignment_wakeup_requested")));
  /** The same entry as their own would be. A plugin keeps what it changed under `patch`. */
  const asTheirs = (entry: { actorType: PgColumn; action: PgColumn; details: PgColumn }): Entry => ({ action: entry.action,
    details: sql`(case when ${entry.actorType} = 'plugin' then coalesce(${entry.details} -> 'patch', ${entry.details}) else ${entry.details} end)` });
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

  /** The tasks that a choice would cancel together with the one above them. The link names only that one, the decision's own snapshot all. */
  const tasksBelow = sql`jsonb_each(${decisions.targetSnapshots}) as target(id, before) cross join lateral jsonb_array_elements_text(
    case when jsonb_typeof(target.before -> 'descendantIds') = 'array' then target.before -> 'descendantIds' else '[]'::jsonb end) as below(id)`;
  /** What a decision is about: the task that it was asked on, which is the chat itself for one asked there, and every task that its choices would change. */
  const aboutTask = (test: (task: PgColumn | SQL) => SQL | undefined) => or(test(decisions.originIssueId),
    exists(db.select({ id: decisionTargetIssues.issueId }).from(decisionTargetIssues).where(and(eq(decisionTargetIssues.companyId, input.companyId),
      eq(decisionTargetIssues.decisionId, decisions.id), test(decisionTargetIssues.issueId)))),
    sql`exists (select 1 from ${tasksBelow} where ${test(sql`below.id::uuid`)})`);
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

  const agentsNote = alias(documentAnnotationComments, "agents_note");
  /** Whether a turn of the message had noted on this document by then, also on one that is somebody else's. */
  const notedByTurn = (documentId: PgColumn, by: PgColumn) => exists(db.select({ id: agentsNote.id }).from(agentsNote).where(and(
    eq(agentsNote.companyId, input.companyId), sql`${agentsNote.documentId} = ${documentId}`, eq(agentsNote.authorAgentId, input.agentId),
    byTheseTurns(agentsNote.createdByRunId, agentsNote.createdAt), sql`${agentsNote.createdAt} <= ${by}`)));
  // On the text of a routine they answer the agent also in a thread where another turn had written, whoever opened it. Only their own settling
  // after the agent's note and before the message closes it.
  const inTheirThread = and(isNotNull(documentAnnotationComments.routineId), exists(db.select({ id: agentsNote.id }).from(agentsNote)
    .innerJoin(documentAnnotationThreads, and(eq(documentAnnotationThreads.id, agentsNote.threadId), eq(documentAnnotationThreads.companyId, agentsNote.companyId)))
    .where(and(eq(agentsNote.companyId, input.companyId), eq(agentsNote.threadId, documentAnnotationComments.threadId), eq(agentsNote.authorAgentId, input.agentId),
      sql`${agentsNote.createdAt} <= ${documentAnnotationComments.createdAt}`,
      sql`not coalesce(${documentAnnotationThreads.resolvedByUserId} = ${input.personUserId} and ${documentAnnotationThreads.resolvedAt} >= ${agentsNote.createdAt}
        and not ${sinceMessage(documentAnnotationThreads.resolvedAt)}, false)`))));
  // A document that the agent wrote, on whatever task or routine, or that a turn of the message noted on: their note, or their own change.
  const [noted] = await db.select({ issueId: documentAnnotationComments.issueId }).from(documentAnnotationComments)
    .innerJoin(issueComments, messages).where(and(eq(documentAnnotationComments.companyId, input.companyId),
      eq(documentAnnotationComments.authorUserId, input.personUserId), isNull(documentAnnotationComments.authorAgentId),
      sinceMessage(sql`date_trunc('milliseconds', greatest(${documentAnnotationComments.createdAt}, ${documentAnnotationComments.updatedAt}))`),
      or(writtenByAgent(documentAnnotationComments.documentId, documentAnnotationComments.createdAt),
        notedByTurn(documentAnnotationComments.documentId, documentAnnotationComments.createdAt), inTheirThread))).limit(1);
  const [changed] = noted ? [noted] : await db.select({ issueId: sql<string | null>`null` }).from(documentRevisions)
    .innerJoin(issueComments, messages).where(and(eq(documentRevisions.companyId, input.companyId),
      eq(documentRevisions.createdByUserId, input.personUserId), isNull(documentRevisions.createdByAgentId),
      gte(documentRevisions.createdAt, firstMessage), sinceMessage(documentRevisions.createdAt),
      or(writtenByAgent(documentRevisions.documentId, documentRevisions.createdAt), notedByTurn(documentRevisions.documentId, documentRevisions.createdAt)))).limit(1);
  if (changed) return "a document that you wrote or noted on";

  // A deleted document takes its notes and its versions with it. The entry of its deletion says which agents had written it and when
  // each person was last there (deleteIssueDocument). One that does not say so ends the message.
  const deletions = await db.select({ actorType: activityLog.actorType, actorId: activityLog.actorId, details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.action, "issue.document_deleted"),
      gte(activityLog.createdAt, firstMessage)));
  const deletedByOrAfterThem = deletions.some(({ actorType, actorId, details }) => {
    const { writtenByAgents, lastTouchedByUsers } = (details ?? {}) as { writtenByAgents?: Record<string, string>; lastTouchedByUsers?: { userId: string; at: string }[] };
    if (!writtenByAgents || !lastTouchedByUsers) return true;
    if (!writtenByAgents[input.agentId]) return false;
    if ((actorType === "user" && actorId === input.personUserId) || !Array.isArray(lastTouchedByUsers)) return true;
    // An id or a time that the log has blanked may be theirs, or a later one, so it counts.
    const wrote = Date.parse(writtenByAgents[input.agentId]!);
    return lastTouchedByUsers.some(({ userId, at }) => (userId === input.personUserId || userId.includes("*")) && !(Date.parse(at) < Math.max(wrote, first.at.getTime())));
  });
  // The entry comes a little after the deletion. Until it is there, a document that they had touched and that is gone counts as well.
  const logged = new Set(deletions.map(({ details }) => details?.documentId));
  const theirDocuments = deletedByOrAfterThem ? [] : (await db.selectDistinct({ id: sql<string | null>`${activityLog.details} ->> 'documentId'`, task: activityLog.entityId })
    .from(activityLog).where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.actorType, "user"),
      eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, firstMessage), sql`${activityLog.action} like 'issue.document%'`, not(isPreview(activityLog)))))
    .filter(({ id, task }) => UUID_RE.test(id ?? "") && UUID_RE.test(task) && !logged.has(id));
  const [goneUnlogged] = theirDocuments.length === 0 ? [] : await db.select({ id: issues.id }).from(issues)
    .innerJoin(sql`unnest(${sql.param(theirDocuments.map(({ id }) => id))}::uuid[], ${sql.param(theirDocuments.map(({ task }) => task))}::uuid[]) as touched(document, task)`,
      sql`touched.task = ${issues.id}`)
    .where(and(eq(issues.companyId, input.companyId), notExists(db.select({ id: documents.id }).from(documents)
      .where(and(eq(documents.companyId, input.companyId), sql`${documents.id} = touched.document`))))).limit(1);
  if (deletedByOrAfterThem || goneUnlogged) return DELETED_DOCUMENT;

  // On a page of its own: whatever they do there, except what leavesItsPage names, with a routine, a responsibility or an area that the
  // agent made or proposed, in whatever turn, or that a turn of the message changed or noted on; and undoing the agent's change of their
  // Dashboard. The entries keep all that, the rows only their last state, and a deleted one has no row any more.
  // A secret that they delete takes the setting out of each routine that had it. Only the secret's own entry names those routines.
  const lostWithSecret = sql`lateral jsonb_array_elements(case when ${activityLog.action} = 'secret.deleted' and jsonb_typeof(${activityLog.details} -> 'removedRuntimeBindings') = 'array'
    then ${activityLog.details} -> 'removedRuntimeBindings' else '[{}]'::jsonb end) as lost(binding)`;
  const ofSecret = sql`(${activityLog.action} = 'secret.deleted' and ${activityLog.entityType} = 'secret' and lost.binding ->> 'targetType' = 'routine')`;
  const kind = sql<string>`(case when ${activityLog.entityType} in ('routine_trigger', 'secret') then 'routine' else ${activityLog.entityType} end)`;
  const page = sql<string>`(case when ${activityLog.entityType} = 'secret' then lost.binding ->> 'targetId' when ${activityLog.entityType} = 'routine_trigger' then ${activityLog.details} ->> 'routineId' else ${activityLog.entityId} end)`;
  const pageId = asId(page);
  const agentsPart = alias(activityLog, "agents_part");
  const onThatPage = and(eq(agentsPart.companyId, input.companyId), sql`${agentsPart.entityId} = ${page}`,
    sql`${agentsPart.entityType} = ${kind}`);
  const made = inArray(agentsPart.action, MAKES_A_PAGE);
  // Whose tool call made a plugin write its entry stands apart from the entry (activity_plugin_callers), because others read that. It is
  // kept for a while only (activity-plugin-callers.ts). For an older message a plugin's entry that names no caller counts as the turn's.
  const callersMayBeGone = first.at <= await pluginCallersKeptSince(db, input);
  const callerOf = (entryId: PgColumn, more?: SQL) => db.select({ id: activityPluginCallers.activityId }).from(activityPluginCallers)
    .where(and(eq(activityPluginCallers.companyId, input.companyId), eq(activityPluginCallers.activityId, entryId), more));
  const byPluginFor = (more?: SQL) => and(eq(agentsPart.actorType, "plugin"), or(exists(callerOf(agentsPart.id, and(eq(activityPluginCallers.agentId, input.agentId), more))),
    callersMayBeGone ? notExists(callerOf(agentsPart.id)) : undefined));
  const byAgentItself = and(eq(agentsPart.actorType, "agent"), eq(agentsPart.actorId, input.agentId));
  const before = sql`${agentsPart.createdAt} <= ${activityLog.createdAt}`;
  /** Made by their yes to a card of the agent's. */
  const offered = sql`coalesce(${agentsPart.details} ->> 'interactionId', ${agentsPart.details} ->> 'routineSuggestionInteractionId', ${agentsPart.details} ->> 'automationProposalInteractionId')`;
  const [onItsPage] = await db.select({ kind }).from(activityLog).innerJoin(issueComments, messages).innerJoin(lostWithSecret, sql`true`).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId),
    or(ofSecret, and(inArray(activityLog.entityType, [...PAGES, "responsibility_dashboard_version"]), not(leavesItsPage(activityLog)))),
    gte(activityLog.createdAt, firstMessage), sinceMessage(activityLog.createdAt), or(
      sql`${activityLog.details} ->> 'proposedByAgentId' = ${input.agentId}`,
      sql`${activityLog.details} -> 'undoneAgentIds' ? ${input.agentId}::text`,
      exists(db.select({ id: routines.id }).from(routines).where(and(eq(routines.companyId, input.companyId), sql`${routines.id} = ${pageId}`,
        or(eq(routines.createdByAgentId, input.agentId), exists(db.select({ id: agentsNote.id }).from(agentsNote).where(and(
          eq(agentsNote.companyId, input.companyId), eq(agentsNote.routineId, routines.id), eq(agentsNote.authorAgentId, input.agentId),
          or(byTheseTurns(agentsNote.createdByRunId, agentsNote.createdAt), and(eq(activityLog.action, "routine.document_annotation_thread_reopened"),
            sql`${agentsNote.threadId}::text = ${activityLog.details} ->> 'threadId'`)), sql`${agentsNote.createdAt} <= ${activityLog.createdAt}`))))))),
      exists(db.select({ id: responsibilities.id }).from(responsibilities).where(and(eq(responsibilities.companyId, input.companyId),
        sql`${responsibilities.id} = ${pageId}`, eq(responsibilities.proposedByAgentId, input.agentId)))),
      exists(db.select({ id: responsibilityAreas.id }).from(responsibilityAreas).where(and(eq(responsibilityAreas.companyId, input.companyId),
        sql`${responsibilityAreas.id} = ${pageId}`, eq(responsibilityAreas.proposedByAgentId, input.agentId)))),
      exists(db.select({ id: agentsPart.id }).from(agentsPart).where(and(onThatPage, before, or(
        and(byAgentItself, or(made, byTheseTurns(agentsPart.runId, agentsPart.createdAt))),
        and(made, byPluginFor()), byPluginFor(byTheseTurns(activityPluginCallers.runId, agentsPart.createdAt)))))),
      exists(db.select({ id: agentsPart.id }).from(agentsPart).innerJoin(issueThreadInteractions, and(eq(issueThreadInteractions.companyId, input.companyId),
        sql`${issueThreadInteractions.id} = ${asId(offered)}`,
        eq(issueThreadInteractions.createdByAgentId, input.agentId))).where(and(onThatPage, made)))))).limit(1);

  // What a turn of the message changed on such a page they can also change back, whichever way either of them takes: then turning it on, sorting
  // it or filing something counts too (mayChangeBack). What that turn made itself was not theirs before, so there only the same field counts.
  const pageEntry = { action: activityLog.action, actorType: activityLog.actorType, entityType: activityLog.entityType, entityId: activityLog.entityId, details: activityLog.details, createdAt: activityLog.createdAt };
  // The turns are read first: as values, so that the database can use its index on the runs.
  const turnIds = onItsPage ? [] : (await turns).map(({ id }) => id);
  const inTheTurns = (runId: PgColumn, at: PgColumn = activityLog.createdAt) => or(inArray(runId, turnIds), and(isNull(runId), gte(at, firstMessage)));
  const ofTheTurns = onItsPage ? [] : [
    ...await db.select(pageEntry).from(activityLog).where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.agentId, input.agentId),
      eq(activityLog.actorType, "agent"), inArray(activityLog.entityType, PAGES), inTheTurns(activityLog.runId))),
    ...await db.select(pageEntry).from(activityLog).leftJoin(activityPluginCallers, and(eq(activityPluginCallers.companyId, input.companyId), eq(activityPluginCallers.activityId, activityLog.id)))
      .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.actorType, "plugin"), inArray(activityLog.entityType, PAGES),
        or(and(eq(activityPluginCallers.agentId, input.agentId), inTheTurns(activityPluginCallers.runId)),
          callersMayBeGone ? and(isNull(activityPluginCallers.activityId), gte(activityLog.createdAt, firstMessage)) : undefined))),
  ].map(readEntry);
  const turnsPages = [...new Set(ofTheTurns.map(({ page: id }) => id))];
  // A routine that a plugin made for the turn is the plugin's, so there any change back counts, as on one of the person's own.
  const madeByTurn = new Set(ofTheTurns.filter(({ action }) => MAKES_A_PAGE.includes(action) && action !== "plugin.managed_routine.created").map(({ page: id }) => id));
  const byThePerson = and(eq(activityLog.companyId, input.companyId), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, firstMessage));
  const afterwards = turnsPages.length === 0 ? [] : [
    ...await db.select(pageEntry).from(activityLog).where(and(byThePerson, inArray(activityLog.entityType, PAGES), inArray(activityLog.entityId, turnsPages))),
    ...(await db.select({ routineId: page, createdAt: activityLog.createdAt }).from(activityLog).innerJoin(lostWithSecret, sql`true`).where(and(byThePerson, ofSecret, inArray(page, turnsPages))))
      .map(({ routineId, createdAt }) => ({ action: "routine.updated", actorType: "user", entityType: "routine", entityId: routineId, details: { changedKeys: ["env"] }, createdAt })),
  ].map(readEntry);
  const mayBeBack = afterwards.flatMap((person) => {
    const turnsPart = ofTheTurns.filter((turn) => turn.page === person.page && turn.createdAt <= person.createdAt
      && (sameField(turn, person) || (!madeByTurn.has(person.page) && mayChangeBack(turn, person))));
    return turnsPart.length === 0 ? [] : [{ person, triggerId: turnsPart.every(changedAsAWhole) && UUID_RE.test(person.page) ? triggerOf(person) : null }];
  });
  // An entry of a routine that the turn changed as a whole does not say which of its triggers changed. The versions that the turn saved do.
  // Without one it stays open, and it counts. A trigger that wasn't in the version before is a new one, and adding it changed none.
  const ofOneTrigger = mayBeBack.filter(({ triggerId }) => triggerId);
  const certain = mayBeBack.find(({ triggerId }) => !triggerId)?.person;
  const byVersion = certain || ofOneTrigger.length === 0 ? [] : await (() => {
    const earlier = alias(routineRevisions, "earlier_version");
    const turnedOn = sql`unnest(
      ${sql.param(ofOneTrigger.map(({ person }) => person.page))}::uuid[], ${sql.param(ofOneTrigger.map(({ triggerId }) => triggerId))}::text[],
      ${sql.param(ofOneTrigger.map(({ person }) => person.createdAt.toISOString()))}::text[]::timestamptz[]
    ) with ordinality as turned_on(routine_id, trigger_id, at_time, nth)`;
    const inVersion = (snapshot: PgColumn) => sql`jsonb_path_query_first(${snapshot}, '$.triggers[*] ? (@.id == $id)', jsonb_build_object('id', turned_on.trigger_id))`;
    return db.select({ nth: sql<number>`turned_on.nth::int`, counts: sql<boolean>`bool_or(${inVersion(earlier.snapshot)} is not null and ${inVersion(routineRevisions.snapshot)} is distinct from ${inVersion(earlier.snapshot)})` })
      .from(routineRevisions).innerJoin(turnedOn, sql`turned_on.routine_id = ${routineRevisions.routineId}`)
      .innerJoin(earlier, and(eq(earlier.companyId, input.companyId), eq(earlier.routineId, routineRevisions.routineId), eq(earlier.revisionNumber, sql`${routineRevisions.revisionNumber} - 1`)))
      .where(and(eq(routineRevisions.companyId, input.companyId), eq(routineRevisions.createdByAgentId, input.agentId), inTheTurns(routineRevisions.createdByRunId, routineRevisions.createdAt),
        sql`${routineRevisions.createdAt} < turned_on.at_time + interval '1 millisecond'`)).groupBy(sql`turned_on.nth`);
  })();
  const changedBack = certain ?? ofOneTrigger.find((_, index) => byVersion.find(({ nth }) => nth === index + 1)?.counts ?? true)?.person;
  const onAPage = onItsPage?.kind ?? changedBack?.entityType;
  if (onAPage) {
    return { responsibility: "a responsibility that you proposed or changed", responsibility_area: "an area that you made or changed",
      responsibility_dashboard_version: "your change of their Dashboard" }[onAPage] ?? "a routine that you made, changed or noted on";
  }

  // On a routine the turn made, replaceSchedule changes "schedule" but switching a trigger back on changes "enabled".
  // The revisions already record exactly which schedules went from on to off. Compare those privately, without putting
  // trigger ids into the routine's activity entry or counting a different trigger that was already off.
  const enabled = afterwards.flatMap(({ action, page, fields, details, createdAt }) =>
    action.startsWith("routine.trigger_") && madeByTurn.has(page) && UUID_RE.test(page) && details?.kind === "schedule"
      && details.enabled === true && fields?.includes("enabled") && typeof details.triggerId === "string"
      ? [{ page, triggerId: details.triggerId, at: createdAt.toISOString() }] : []);
  if (enabled.length) {
    const previous = alias(routineRevisions, "previous_schedule");
    const switches = sql`unnest(
      ${sql.param(enabled.map(e => e.page))}::uuid[],
      ${sql.param(enabled.map(e => e.triggerId))}::text[],
      ${sql.param(enabled.map(e => e.at))}::text[]::timestamptz[]
    ) as switched(routine_id, trigger_id, at_time)`;
    const schedule = (on: boolean) => sql`jsonb_build_array(jsonb_build_object('id', switched.trigger_id, 'kind', 'schedule', 'enabled', ${on}::boolean))`;
    const [undone] = await db.select({ id: routineRevisions.id }).from(routineRevisions)
      .innerJoin(switches, sql`switched.routine_id = ${routineRevisions.routineId}`)
      .innerJoin(previous, and(eq(previous.companyId, input.companyId), eq(previous.routineId, routineRevisions.routineId),
        eq(previous.revisionNumber, sql`${routineRevisions.revisionNumber} - 1`)))
      .where(and(eq(routineRevisions.companyId, input.companyId), eq(routineRevisions.createdByAgentId, input.agentId),
        inTheTurns(routineRevisions.createdByRunId, routineRevisions.createdAt),
        sql`${routineRevisions.createdAt} < switched.at_time + interval '1 millisecond'`,
        sql`${previous.snapshot} -> 'triggers' @> ${schedule(true)}`, sql`${routineRevisions.snapshot} -> 'triggers' @> ${schedule(false)}`)).limit(1);
    if (undone) return "a routine that you made, changed or noted on";
  }

  // A piece of work or a file that the agent handed in, in whatever turn, in the chat or on a task: whatever they do with it, except what
  // leavesTheWork names. Taking away only the file of a piece counts like taking away the piece. The same holds for a piece of somebody
  // else's, also their own, once the agent has changed it by more than that: its text can be the question then.
  const handedIn = alias(activityLog, "handed_in");
  const byTheAgent = (key: "attachmentId" | "workProductId") => {
    const agents = and(eq(handedIn.companyId, input.companyId), eq(handedIn.entityType, "issue"), sql`${handedIn.entityId} = ${activityLog.entityId}`,
      eq(handedIn.actorType, "agent"), eq(handedIn.actorId, input.agentId));
    const piece = sql`${handedIn.details} ->> 'workProductId'`;
    return or(
      exists(db.select({ id: handedIn.id }).from(handedIn).where(and(agents, inArray(handedIn.action, HANDS_IN), sql`${handedIn.details} ->> ${key}::text = ${activityLog.details} ->> ${key}::text`))),
      exists(db.select({ id: handedIn.id }).from(handedIn).where(and(agents, eq(handedIn.action, "issue.work_product_updated"), not(leavesTheWork(handedIn)),
        sql`${handedIn.createdAt} <= ${activityLog.createdAt}`, key === "workProductId" ? sql`${piece} = ${activityLog.details} ->> 'workProductId'`
          : inArray(piece, db.select({ id: sql`${issueWorkProducts.id}::text` }).from(issueWorkProducts).where(and(eq(issueWorkProducts.companyId, input.companyId),
            sql`${issueWorkProducts.issueId} = ${asId(sql`${activityLog.entityId}`)}`, sql`${issueWorkProducts.metadata} ->> 'attachmentId' = ${activityLog.details} ->> 'attachmentId'`)))))));
  };
  const [onWork] = await db.select({ id: activityLog.id }).from(activityLog).innerJoin(issueComments, messages).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId),
    gte(activityLog.createdAt, firstMessage), sinceMessage(activityLog.createdAt), or(
      and(inArray(activityLog.action, ["issue.work_product_updated", "issue.work_product_deleted"]), not(leavesTheWork(activityLog)), byTheAgent("workProductId")),
      and(eq(activityLog.action, "issue.attachment_removed"), byTheAgent("attachmentId"))))).limit(1);
  if (onWork) return "a piece of work or a file that you handed in or changed";

  // In the chat itself, besides their messages: a vote against a message, or one with a reason, what they do there on a document, and a
  // piece of work that they send back, whoever handed it in. Opening its file says nothing. A piece that they put there or
  // changed themselves also brings its document up to date, and that does count.
  const theirPiece = alias(activityLog, "their_piece");
  const [inChat] = await db.select({ id: activityLog.id }).from(activityLog).innerJoin(issueComments, messages).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
    eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), sinceMessage(activityLog.createdAt), or(
      and(eq(activityLog.action, "issue.feedback_vote_saved"),
        sql`(${activityLog.details} ->> 'vote' is distinct from 'up' or ${activityLog.details} ->> 'hasReason' = 'true')`),
      and(eq(activityLog.action, "issue.work_product_updated"),
        sql`'changes_requested' in (${activityLog.details} ->> 'reviewState', ${activityLog.details} ->> 'status')`),
      and(sql`${activityLog.action} like 'issue.document%'`, ne(activityLog.action, "issue.document_annotation_remapped"),
        or(not(isPreview(activityLog)), exists(db.select({ id: theirPiece.id }).from(theirPiece).where(and(eq(theirPiece.companyId, input.companyId),
          eq(theirPiece.entityType, "issue"), sql`${theirPiece.entityId} = ${activityLog.entityId}`, eq(theirPiece.actorType, "user"), eq(theirPiece.actorId, input.personUserId),
          inArray(theirPiece.action, ["issue.work_product_created", "issue.work_product_updated"]), sinceMessage(theirPiece.createdAt),
          sql`${theirPiece.details} ->> 'workProductId' = ${activityLog.details} ->> 'workProductId'`)))))))).limit(1);
  if (inChat) return "a message or a document in this chat";

  // A deleted task takes its text, its comments and its cards with it, and the person's No there too. Their own agent can delete it.
  // Only the log still says that the agent was there, or had an approval linked to it, and not for certain what the person did. The
  // deletion itself is logged a little after it, so a task that they had touched and that is not there any more counts as well.
  const touched = await db.selectDistinct({ id: activityLog.entityId, deleted: sql<boolean>`${activityLog.action} = 'issue.deleted'`,
    byPlugin: sql<boolean>`${activityLog.actorType} = 'plugin'` }).from(activityLog)
    .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), gte(activityLog.createdAt, firstMessage),
      or(eq(activityLog.action, "issue.deleted"), byThem(activityLog))));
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
    or(sql`${decisions.targetSnapshots} ?| ${sql.param(gone)}::text[]`, sql`exists (select 1 from ${tasksBelow} where below.id = any(${sql.param(gone)}::text[]))`))).limit(1);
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
  const ownTasks = [...new Set([...wroteOnTasks, ...actedOnTasks, ...touched.filter(({ byPlugin }) => byPlugin).map(({ id }) => id)])].filter((id) => UUID_RE.test(id));
  // A Stop of a run, whichever agent's, says No to that run's task. Read once, because the entry on a run leaves the task to the run. A retry
  // that the server gave up because they wrote a comment says no more than that comment.
  const stops = (await db.select({ task: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot} ->> 'issueId',
      ${heartbeatRuns.contextSnapshot} ->> 'taskId', ${activityLog.details} ->> 'issueId')`, at: sql<string>`${activityLog.createdAt}::text` }).from(activityLog)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, input.companyId), eq(activityLog.entityType, "heartbeat_run"), sql`${heartbeatRuns.id} = ${asId(sql`${activityLog.entityId}`)}`))
    .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.actorType, "user"), eq(activityLog.actorId, input.personUserId), gte(activityLog.createdAt, firstMessage),
      inArray(activityLog.action, STOPS), sql`${activityLog.details} ->> 'source' is distinct from 'issue_comment_scheduled_retry_superseded'`))).filter(({ task }) => UUID_RE.test(task ?? ""));
  const stopRows = sql`unnest(${sql.param(stops.map(({ task }) => task))}::uuid[], ${sql.param(stops.map(({ at }) => at))}::text[]) as stopped(task, at)`;
  const touchedTasks = [...new Set([...ownTasks, ...(await theirHold()).map(({ id }) => id), ...stops.map(({ task }) => task!)])];
  const given = alias(activityLog, "given");
  const askedThere = alias(issueComments, "asked_there");
  const askedCard = alias(issueThreadInteractions, "asked_card");
  const did = alias(activityLog, "did");
  /** What they wrote or did on this task, or a run of it that they stopped, after the message and after the agent's part. */
  const answeredOn = (asked: PgColumn) => or(wroteOn(issues.id, asked), stops.length === 0 ? undefined : sql`exists (select 1 from ${stopRows}
      where stopped.task = ${issues.id} and ${sinceMessage(sql`stopped.at::timestamptz`)} and stopped.at::timestamptz >= ${asked})`, exists(db.select({ id: did.id }).from(did).where(and(
    eq(did.companyId, input.companyId), eq(did.entityType, "issue"), sql`${did.entityId} = ${issues.id}::text`,
    byThem(did), not(saysNothing(asTheirs(did))), sinceMessage(did.createdAt), gte(did.createdAt, asked)))),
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
        sql`${did.entityId} = ${issues.id}::text`, byThem(did), sinceMessage(did.createdAt), putWords(asTheirs(did)), standsOnIt(did.createdAt)))),
      exists(theirHold(and(sql`${issueTreeHoldMembers.issueId} = ${issues.id}`, sinceMessage(issueTreeHolds.createdAt), hasWords(sql`${issueTreeHolds.reason}`),
        standsOnIt(issueTreeHolds.createdAt)))),
    )))
    .limit(1);
  if (onTask) return `task ${onTask.task ?? onTask.id}`;

  // A task that the agent gave to review: decided on, sent back, or written on. An approval counts too, because it always
  // carries words that the person typed.
  const givenToReview = alias(activityLog, "given_to_review");
  const moved = alias(activityLog, "moved");
  const movedSince = and(eq(moved.companyId, input.companyId), eq(moved.entityType, "issue"), eq(moved.entityId, givenToReview.entityId), gt(moved.createdAt, givenToReview.createdAt));
  const theirMove = asTheirs(moved);
  // A piece of work and a note on a document have a status of their own. It doesn't end the task's review, but what they do with it counts.
  const ofTheTaskItself = and(notLike(moved.action, "issue.work_product%"), notLike(moved.action, "issue.document%"));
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
      notExists(db.select({ id: moved.id }).from(moved).where(and(movedSince, ofTheTaskItself, sql`${moved.details} ->> 'status' <> 'in_review'`,
        lt(moved.createdAt, issueComments.createdAt)))),
      or(
        exists(db.select({ id: moved.id }).from(moved).where(and(movedSince, not(leavesTheWork(theirMove)), byThem(moved),
          notInArray(sql`${theirMove.details} ->> 'status'`, ["in_review", "done", "cancelled"]), sinceMessage(moved.createdAt)))),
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
