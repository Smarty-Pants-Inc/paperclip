import { and, eq, inArray, sql } from "drizzle-orm";
import { approvals, issueApprovals, issues, issueThreadInteractions, ownerAnswerRecords, userCompanyPreferences, type Db } from "@paperclipai/db";
import type { AttentionAudience, IssueThreadInteractionKind } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";

/**
 * Whose card or approval it is, recorded when it is made, in a table of its own (`owner_answer_records`): the person, and the
 * state its task and links had then. A person's own primary agent may answer it for them only while the record names
 * them and the state is unchanged (owner-primary-agent-answers.ts), so no later change of the task, by anyone, can
 * bring another person's card to the agent.
 *
 * - The record is written once, by the server, when it makes the card or the approval, by the same fresh audience that
 *   the check reads. No caller sets it, and nothing writes it again: not the same request sent
 *   again, a resubmitted approval, a card handed over or another link.
 * - What the person's primary agent makes or resubmits gets no record, even if the person later changes agents.
 * - A change to the approval itself ends its record for good: a link added or taken away later (issue-approvals.ts), or
 *   another task named in its payload when it is sent in again (approvals.ts, `resubmit`). The state alone would not
 *   show a change that was taken back.
 * - Only two places write it: the ordinary card insert (issue-thread-interactions.ts, `create`) and
 *   POST /companies/{companyId}/approvals for a plain approval with a linked task. A card or approval that another
 *   place makes has no record, and stays the person's own.
 * - A task's part of the state is its count in `issue_owner_changes`, which a database trigger raises when the task's
 *   user assignee, project, parent, channel or responsible person really changes, for the task and for every task above
 *   it, up to the top: the person of a task above can be the one whose card it is. Who may read a task or a channel is
 *   not counted.
 */

/** The reasons, besides being the addressee, for which a card's fresh audience makes it a person's own. */
export const OWNER_PRIMARY_AGENT_AUDIENCE_REASONS = [
  "assignee",
  "conversation",
  "reviewer",
  "instigator",
  "responsible",
  "project_owner",
  "escalation_owner",
] as const;

/**
 * Interaction kinds on the first list. A confirmation that carries a governed action is never on it, and neither is a
 * question that a connected app asks through the tool gateway (refused with `app_question_his_own`). Suggested tasks
 * are not on it either: a task that the agent accepts would not take the person as the one its work runs for.
 */
export const OWNER_PRIMARY_AGENT_INTERACTION_KINDS: readonly IssueThreadInteractionKind[] = [
  "ask_user_questions",
  "request_confirmation",
  "request_checkbox_confirmation",
  "request_item_verdicts",
  "request_decision_view",
];

/** Why the fresh audience makes the card this person's own, or null when it does not. */
export function audienceIsPersonal(audience: AttentionAudience | null | undefined, userId: string) {
  if (!audience || audience.kind !== "user" || audience.userId !== userId) return null;
  if (audience.reason === "addressee") return "addressee";
  return (OWNER_PRIMARY_AGENT_AUDIENCE_REASONS as readonly string[]).includes(audience.reason) ? audience.reason : null;
}

/** The person whose own card or approval the fresh audience says it is, or null. */
async function personOf(db: Db, companyId: string, sourceKind: "issue_thread_interaction" | "approval", sourceId: string) {
  // Loaded on use: the attention feed it brings subscribes to live events as soon as it loads.
  const { resolveAttentionCardAudience } = await import("./attention-receipts.js");
  const audience = (await resolveAttentionCardAudience(db, companyId, { sourceKind, sourceId }, Date.now(), { fresh: true }))?.audience;
  return audience?.kind === "user" && audience.userId && audienceIsPersonal(audience, audience.userId) ? audience.userId : null;
}

/** The audience walks this many tasks up from a card's own task (attention.ts, MAX_INSTIGATOR_CHAIN_DEPTH). */
const MAX_TASKS_ABOVE = 50;

/**
 * Each task's part of the recorded state: the id and the count of the task and of every task above it, up to the top (no
 * row counts 0). A task that cannot be read, or whose chain goes on above what the audience walks, has none. Always a
 * plain statement of its own, after the caller's locks: with FOR UPDATE in it, a count that changed while it waited
 * would be missed.
 */
async function taskStates(db: Db, companyId: string, issueIds: string[]): Promise<Map<string, string>> {
  const chains = await db.execute<{ task: string; state: string; ends: boolean }>(sql`
    with recursive chain(task, id, parent_id, above) as (
      select id, id, parent_id, 0 from issues
        where company_id = ${companyId}::uuid and id = any(${sql.param(issueIds)}::uuid[])
      union all
      select chain.task, parent.id, parent.parent_id, chain.above + 1
        from chain join issues parent on parent.id = chain.parent_id and parent.company_id = ${companyId}::uuid
        where chain.above < ${MAX_TASKS_ABOVE}
    )
    select chain.task, string_agg(chain.id::text || ':' || coalesce(changes.change_count, 0), '>' order by chain.above) as state,
        bool_or(chain.parent_id is null) as ends
      from chain left join issue_owner_changes changes on changes.issue_id = chain.id and changes.company_id = ${companyId}::uuid
      group by chain.task`);
  return new Map([...chains].filter((chain) => chain.ends).map((chain) => [chain.task, chain.state]));
}

/** Every linked task's state with the moment of its link: taking a link away and making it again is a change. */
async function approvalLinks(db: Db, companyId: string, approvalId: string) {
  const links = await db.select({ issueId: issueApprovals.issueId, linkedAt: sql<string>`extract(epoch from ${issueApprovals.createdAt})::text` })
    .from(issueApprovals)
    .where(and(eq(issueApprovals.companyId, companyId), eq(issueApprovals.approvalId, approvalId)))
    .orderBy(issueApprovals.issueId);
  const states = links.length > 0 ? await taskStates(db, companyId, links.map((link) => link.issueId)) : new Map<string, string>();
  return links.map((link) => ({ ...link, state: states.get(link.issueId) ?? null }));
}

/** The tasks an approval's payload names. Who may read the approval depends on them, linked or not. */
function namedTasks(payload: Record<string, unknown> | null | undefined) {
  return [payload?.issueId, payload?.sourceIssueId].map((named) =>
    named === undefined || named === null || named === "" ? null : String(named).toLowerCase());
}

/** Whether two payloads of one approval name the same tasks, each in the same place. */
export function namesSameTasks(before: Record<string, unknown> | null | undefined, after: Record<string, unknown> | null | undefined) {
  const [first, second] = [namedTasks(before), namedTasks(after)];
  return first.every((named, index) => named === second[index]);
}

/**
 * The state of an approval's tasks and links as one text. Null, so no record, when it has no link, when a task has no
 * state, or when its payload names a task that is not linked: that task's changes are not in the state.
 */
function approvalState(links: Awaited<ReturnType<typeof approvalLinks>>, payload: Record<string, unknown> | null | undefined): string | null {
  if (links.length === 0 || links.some((link) => !link.state)) return null;
  if (namedTasks(payload).some((named) => named !== null && !links.some((link) => link.issueId === named))) return null;
  return links.map((link) => `${link.state}@${link.linkedAt}`).join(",");
}

/** End an approval's record for good, in the transaction and under the row lock of the change to the approval that ends it. */
export async function endApprovalRecord(tx: Db, companyId: string, approvalId: string) {
  await tx.delete(ownerAnswerRecords).where(and(eq(ownerAnswerRecords.companyId, companyId), eq(ownerAnswerRecords.approvalId, approvalId)));
}

/** The person an approval's record names, or null when it has none. */
export async function approvalRecordedFor(db: Db, companyId: string, approvalId: string): Promise<string | null> {
  const [record] = await db.select({ userId: ownerAnswerRecords.recordedForUserId }).from(ownerAnswerRecords)
    .where(and(eq(ownerAnswerRecords.companyId, companyId), eq(ownerAnswerRecords.approvalId, approvalId)));
  return record?.userId ?? null;
}

/** Check the maker at creation or resubmission, in that transaction and only in the item's company. */
export async function madeByPrimaryAgent(db: Db, companyId: string, userId: string | null, agentId: string | null) {
  if (!userId || !agentId) return false;
  const [match] = await db.select({ id: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId),
      eq(userCompanyPreferences.primaryAgentId, agentId)));
  return Boolean(match);
}

type InteractionRow = typeof issueThreadInteractions.$inferSelect;

/**
 * Record whose card `row` is, in the transaction that inserted it. The caller holds the task's row lock, so the task
 * cannot change between the insert and the record. A card that names no maker gets no record, and neither does one whose
 * record cannot be written: the card is made all the same, and the person answers it.
 */
export async function recordCardOwner(tx: Db, row: InteractionRow): Promise<void> {
  if (!row.createdByAgentId && !row.createdByUserId) return;
  if (!OWNER_PRIMARY_AGENT_INTERACTION_KINDS.includes(row.kind as IssueThreadInteractionKind)) return;
  try {
    // A savepoint of its own: a record that cannot be written leaves the card as it was made.
    await tx.transaction(async (savepoint) => {
      const record = savepoint as unknown as Db;
      const userId = row.addresseeUserId ?? await personOf(record, row.companyId, "issue_thread_interaction", row.id);
      if (!userId || await madeByPrimaryAgent(record, row.companyId, userId, row.createdByAgentId)) return;
      const state = (await taskStates(record, row.companyId, [row.issueId])).get(row.issueId);
      if (!state) return;
      await record.insert(ownerAnswerRecords).values({ companyId: row.companyId, interactionId: row.id, recordedForUserId: userId, recordedTaskState: state });
    });
  } catch (err) {
    recordFailed(row.companyId, "after", err);
  }
}

/**
 * Record whose approval it is, after its links. With `before`, the state its tasks had before the approval was made, it
 * records nothing when a task or a link is not as it was then.
 */
export async function recordApprovalOwner(tx: Db, companyId: string, approvalId: string, before?: ReadonlyMap<string, string>) {
  const userId = await personOf(tx, companyId, "approval", approvalId);
  // Read after the audience: a change in between leaves a state that no longer matches.
  const links = await approvalLinks(tx, companyId, approvalId);
  const [approval] = await tx.select({ payload: approvals.payload, requestedByAgentId: approvals.requestedByAgentId }).from(approvals)
    .where(and(eq(approvals.companyId, companyId), eq(approvals.id, approvalId)));
  const state = approvalState(links, approval?.payload);
  if (!userId || !state || !approval || await madeByPrimaryAgent(tx, companyId, userId, approval.requestedByAgentId)) return;
  if (before && (links.length !== before.size || links.some((link) => before.get(link.issueId) !== link.state))) return;
  await tx.insert(ownerAnswerRecords).values({ companyId, approvalId, recordedForUserId: userId, recordedTaskState: state });
}

function recordFailed(companyId: string, step: "before" | "after", err: unknown) {
  // Only the error's kind: a failed query's text can carry its parameters.
  logger.warn({ companyId, step, errorName: err instanceof Error ? err.name : null },
    "could not record whose card or approval it is; it stays the person's own");
}

/** The state of the tasks that a new approval is to be linked to, before it is made. Null when one cannot be read. */
export async function approvalTasksBefore(db: Db, companyId: string, issueIds: string[]): Promise<ReadonlyMap<string, string> | null> {
  try {
    const states = await taskStates(db, companyId, issueIds);
    return states.size === issueIds.length ? states : null;
  } catch (err) {
    recordFailed(companyId, "before", err);
    return null;
  }
}

/**
 * Make an approval, its links and its record in one transaction, under its tasks' locks (in id order, before the
 * approval's own), so nobody sees or changes it before it has its record. `make` makes the approval and its links. When
 * a task is not as it was `before`, or the record cannot be written, the approval and its links stay without a record,
 * and the person answers it.
 */
export async function makeRecordedApproval<T extends { id: string }>(
  db: Db,
  companyId: string,
  before: ReadonlyMap<string, string>,
  make: (tx: Db) => Promise<T>,
): Promise<T> {
  return db.transaction(async (tx) => {
    await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, companyId), inArray(issues.id, [...before.keys()]))).orderBy(issues.id).for("update");
    const made = await make(tx as unknown as Db);
    try {
      await tx.transaction((record) => recordApprovalOwner(record as unknown as Db, companyId, made.id, before));
    } catch (err) {
      recordFailed(companyId, "after", err);
    }
    return made;
  });
}

/**
 * Whether the record names this person and nothing it depends on has changed since. Read in statements of their own, after the
 * caller's locks.
 */
export async function recordStillNames(
  db: Db,
  userId: string,
  source:
    | { kind: "card"; companyId: string; id: string }
    | { kind: "approval"; companyId: string; id: string },
): Promise<boolean> {
  const { companyId, id } = source;
  const [record] = await db.select({ userId: ownerAnswerRecords.recordedForUserId, state: ownerAnswerRecords.recordedTaskState }).from(ownerAnswerRecords)
    .where(and(eq(ownerAnswerRecords.companyId, companyId),
      eq(source.kind === "card" ? ownerAnswerRecords.interactionId : ownerAnswerRecords.approvalId, id)));
  if (!record || record.userId !== userId) return false;
  if (source.kind === "card") {
    const [card] = await db.select({ issueId: issueThreadInteractions.issueId }).from(issueThreadInteractions)
      .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.id, id)));
    return Boolean(card) && record.state === (await taskStates(db, companyId, [card!.issueId])).get(card!.issueId);
  }
  const [approval] = await db.select({ payload: approvals.payload }).from(approvals)
    .where(and(eq(approvals.companyId, companyId), eq(approvals.id, id)));
  return Boolean(approval) && record.state === approvalState(await approvalLinks(db, companyId, id), approval!.payload);
}
