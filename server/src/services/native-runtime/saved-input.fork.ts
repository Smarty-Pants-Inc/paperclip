// Fork: a message that a start left saved, because it failed or crashed before its turn, waits for a turn of its own author. The model gets it
// once: in that turn's opening, before anything newer of the same person. Until then no other place gives it away: not an addition to a running
// turn, not another person's run, not a history, and no count of what is delivered. Which request holds one: holdsSavedInput
// (lib/queued-comment-context.ts). Every one of those places asks there and here.
//
// While something is saved on a task, each run and each waiting request there is for one person. A run acts for the author of its last message,
// also when that message joined it before it began or while it was at work. So two persons' messages in one run would put the first one's words
// into the other's turn.
import { and, asc, eq, inArray, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issues, type Db } from "@paperclipai/db";
import { DEFERRED_WAKE_CONTEXT_KEY, holdsSavedInput, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-event-types.fork.js";

const record = (value: unknown): Record<string, unknown> => typeof value === "object" && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : {};
const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((id): id is string => typeof id === "string") : [];

type Task = { companyId: string; issueId: string; agentId: string };

/** This agent's requests that wait on the task. */
const waitingRequests = ({ companyId, issueId, agentId }: Task) => and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
  eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`);

/** Whether a turn of this run began: its provider took the input. */
export async function turnBegan(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<boolean> {
  return (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, [...PROVIDER_TURN_ACCEPTED_EVENT_TYPES]))).limit(1)).length > 0;
}

/** Whether this run is the server's own next try of a start that failed before its turn, and brings what that one carried. No request holds it then. */
export async function repeatsUnheardInput(db: Pick<Db, "select">, run: { companyId: string; retryOfRunId: string | null; contextSnapshot: unknown }): Promise<boolean> {
  return run.retryOfRunId !== null && queuedCommentIdsFromRunContext(run.contextSnapshot).length > 0 && !await turnBegan(db, { id: run.retryOfRunId, companyId: run.companyId });
}

/** Whether this task still owes anybody a turn of his own with such a message: one that waits, or one that the run in line brings (`inLine`), which
 * has not begun. "brought": only that run does, and its own history doesn't know what waits behind it (crash-start-waiting.fork.ts). An outside chat
 * has its own Retry, and a chat has one person. */
export async function savedInputWaits(db: Pick<Db, "select">, scope: Task, inLine: string): Promise<boolean | "brought"> {
  const wakes = await db.select({ payload: agentWakeupRequests.payload, idempotencyKey: agentWakeupRequests.idempotencyKey, runId: agentWakeupRequests.runId })
    .from(agentWakeupRequests).innerJoin(issues, and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId), isNull(issues.conversationAgentId), ne(issues.originKind, "chat_channel")))
    .where(and(or(waitingRequests(scope), and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.runId, inLine))),
      eq(agentWakeupRequests.requestedByActorType, "user")));
  // What a pause gave back has a place of its own while it waits. In the run that brings it again it is its author's like the rest.
  return wakes.some(holdsSavedInput) || wakes.some(wake => wake.runId === inLine && wake.idempotencyKey?.startsWith("continuous-unanswered:")) && "brought";
}

/** Gives each person's messages a waiting request of their own. Persons can share one that was saved before anything had failed: they wrote while
 * the start was still at work. The first keeps the request, with what else it carries, and the others get a copy that has only their messages.
 * Nothing moves in time: a copy waits since its own first message. The caller holds the task's lock. `always`: also when nothing is saved yet. */
export async function separatePersons(tx: Pick<Db, "select" | "insert" | "update">, scope: Task, { always = false } = {}): Promise<void> {
  const wakes = await tx.select().from(agentWakeupRequests).where(waitingRequests(scope)).orderBy(asc(agentWakeupRequests.id)).for("update");
  if (!always && !wakes.some(holdsSavedInput)) return;
  // A card's answer, a chat's message and "send this now" keep the request they were given.
  const shared = wakes.map(wake => ({ wake, ids: queuedCommentIdsFromWakePayload(wake.payload).filter(isUuidLike) })).filter(({ wake, ids }) => ids.length &&
    !wake.idempotencyKey?.startsWith("chat-inbound:") && !wake.payload?.queuedCommentInterrupt &&
    !wake.payload?.interactionId && !record(wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY]).interactionId);
  if (!shared.length) return;
  const written = new Map((await tx.select({ id: issueComments.id, author: issueComments.authorUserId, at: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), inArray(issueComments.id, shared.flatMap(({ ids }) => ids)),
    eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId), isNull(issueComments.createdByRunId)))).map(row => [row.id, row]));
  let separated = false;
  for (const { wake, ids } of shared) {
    const persons = [...new Set(ids.flatMap(id => written.get(id)?.author ?? []))], by = wake.requestedByActorType === "user" ? wake.requestedByActorId : null;
    const keeper = by ?? persons[0];
    if (!keeper || persons.length < 2 || !persons.includes(keeper)) continue;
    const now = new Date(), of = (person: string) => ids.filter(id => written.get(id)?.author === person);
    await tx.update(agentWakeupRequests).set({ updatedAt: now,
      payload: withMessages(ofOnePerson(wake.payload), ids.filter(id => (written.get(id)?.author ?? keeper) === keeper)) }).where(eq(agentWakeupRequests.id, wake.id));
    for (const person of persons.filter(person => person !== keeper)) {
      const own = of(person), since = written.get(own[0]!)!.at;
      const [copy] = await tx.insert(agentWakeupRequests).values({ companyId: scope.companyId, agentId: scope.agentId, source: wake.source, triggerDetail: wake.triggerDetail,
        reason: by ? wake.reason : "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
        requestedAt: since > wake.requestedAt ? since : wake.requestedAt, updatedAt: now,
        idempotencyKey: wake.idempotencyKey?.startsWith("continuous-unanswered:") ? `${wake.idempotencyKey}:${own[0]}` : null,
        payload: withMessages(messagesOnly(wake.payload), own) }).returning({ id: agentWakeupRequests.id });
      // The record of each message that had joined names the request that has the message now.
      await tx.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{coalescedIntoWakeupRequestId}', to_jsonb(${copy!.id}::text))`, updatedAt: now })
        .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.status, "coalesced"),
          sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wake.id}`, inArray(sql<string>`${agentWakeupRequests.payload}->>'commentId'`, own)));
    }
    separated = true;
  }
  if (separated) await notifyDeferredWakesForIssue(tx, scope);
}

/** The payload with just these messages, and with what is noted for them when the server had set about adding them to a running turn. */
function withMessages(payload: Record<string, unknown> | null, ids: string[]): Record<string, unknown> {
  const noted = payload?.queuedSteeringReservations;
  return withQueuedCommentIdsInWakePayload(noted ? { ...payload, queuedSteeringReservations: Object.fromEntries(Object.entries(record(noted)).filter(([id]) => ids.includes(id))) } : payload, ids);
}

/** The payload without the rule for what a run handed back unsent. That one asks for a task that is still open. Of two persons the first one's turn can
 * close the task, and the other one's message must still come: it waits like any other. */
function ofOnePerson(payload: Record<string, unknown> | null): Record<string, unknown> {
  const { handedBackInput: _handedBack, ...own } = payload ?? {};
  return own;
}

/** A request's payload without the report of a child task that came with it: that report stays with the request itself. */
function messagesOnly(input: Record<string, unknown> | null): Record<string, unknown> {
  const payload = ofOnePerson(input);
  const { completedChildIssueId: _child, nativeChildCompletionDecisionId: _decision, childIssueIds: _ids, childIssueSummaries: _summaries, childIssueSummaryTruncated: _cut,
    wakeReasons: _reasons, ...context } = record(payload?.[DEFERRED_WAKE_CONTEXT_KEY]);
  return { ...payload, [DEFERRED_WAKE_CONTEXT_KEY]: { ...context, source: "issue.comment",
    wakeReason: context.wakeReason === "issue_reopened_via_comment" ? context.wakeReason : "issue_commented" } };
}

/** Whether this run took or brought what a failed or crashed start had left saved. The server's own start after a crash brings what the fallen one carried. */
export function opensWithSavedInput(run: { id: string; contextSnapshot?: unknown }): boolean {
  const context = record(run.contextSnapshot);
  return record(context.parkedInputTaken).runId === run.id || context.leavesWaitingMessages === true;
}

/** What this run's opening had no room for. The turn neither shows it nor names it, and it is still owed, whole, to its author's next turn: saved
 * messages, and with them the person's own newer ones, which wait behind them. Empty while the opening is not built yet. */
export function leftOutOfOpening(run: { id: string; contextSnapshot?: unknown }): string[] {
  const context = record(run.contextSnapshot), taken = record(context.parkedInputTaken), opening = record(context.parkedInputOpening);
  if (taken.runId !== run.id || opening.runId !== run.id) return [];
  // An older server's run doesn't say it. It only knew what it had taken.
  return Array.isArray(opening.leftOut) ? strings(opening.leftOut) : strings(taken.commentIds).filter(id => !strings(opening.commentIds).includes(id));
}

/** The same in SQL, for one message. `run` is an alias of `heartbeat_runs`. */
export function leftOutOfOpeningSql(run: SQL, commentId: SQL) {
  const taken = sql`${run}.context_snapshot->'parkedInputTaken'`, opening = sql`${run}.context_snapshot->'parkedInputOpening'`;
  return sql`coalesce(${taken}->>'runId' = ${run}.id::text and ${opening}->>'runId' = ${run}.id::text
    and case when jsonb_typeof(${opening}->'leftOut') = 'array' then ${opening}->'leftOut' ? ${commentId}::text
      else ${taken}->'commentIds' ? ${commentId}::text and not coalesce(${opening}->'commentIds' ? ${commentId}::text, false) end, false)`;
}

/** Whether one of these waiting requests still holds a saved message of the person whom this run works for, and its opening didn't bring it. A run
 * that began by itself learns only after its opening is built for whom it works: whoever was last at work on the task. Nothing newer of his may
 * join it then. His saved message opens the turn that follows. */
export function savedInputStaysBehind(run: { id: string; responsibleUserId: string | null; contextSnapshot?: unknown },
  wakes: readonly { runId: string | null; requestedByActorType: string | null; requestedByActorId: string | null; payload: Record<string, unknown> | null; idempotencyKey: string | null }[]): boolean {
  const opening = record(record(run.contextSnapshot).parkedInputOpening), brought = opening.runId === run.id ? strings(opening.commentIds) : [];
  return wakes.some(wake => wake.runId === null && wake.requestedByActorType === "user" && wake.requestedByActorId === run.responsibleUserId &&
    wake.payload?.preDispatchInputOnly === true && holdsSavedInput(wake) && queuedCommentIdsFromWakePayload(wake.payload).some(id => !brought.includes(id)));
}

/** Those of a person's messages, oldest first, whose files find no room in this opening beside the files of the others that the run brings. The
 * first that does not fit leaves out everything after it, so that none passes an older one.
 * A message with more files than any opening takes can only be the first, with as many as fit. A turn that this person asked for (`asked`: one of
 * his messages or his Retry began it) takes it at once. Any other turn leaves it out once, and the person's own turn, which follows, takes it. */
export async function savedInputWithoutRoom(db: Db, input: Task & { runId: string; commentIds: string[]; saved: string[]; maxFiles: number; asked: boolean }): Promise<string[]> {
  const rows = await db.select({ id: issueAttachments.issueCommentId, files: sql<number>`count(*)::int` }).from(issueAttachments).where(and(
    eq(issueAttachments.companyId, input.companyId), eq(issueAttachments.issueId, input.issueId), inArray(issueAttachments.issueCommentId, input.commentIds)))
    .groupBy(issueAttachments.issueCommentId);
  const files = new Map(rows.map(row => [row.id, row.files]));
  let room = input.maxFiles;
  for (const id of input.commentIds) if (!input.saved.includes(id)) room -= files.get(id) ?? 0;
  for (const [index, id] of input.saved.entries()) {
    const count = files.get(id) ?? 0;
    if (count <= Math.max(room, 0) || index === 0 && count > input.maxFiles && room > 0 && (input.asked || await leftOutBefore(db, input, id))) room -= count;
    else return input.saved.slice(index);
  }
  return [];
}

async function leftOutBefore(db: Db, scope: Task & { runId: string }, commentId: string): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId),
    eq(heartbeatRuns.agentId, scope.agentId), ne(heartbeatRuns.id, scope.runId), or(eq(heartbeatRuns.nativeIssueId, scope.issueId), eq(heartbeatRuns.issueId, scope.issueId)),
    leftOutOfOpeningSql(sql`${heartbeatRuns}`, sql`${commentId}`))).limit(1);
  return !!run;
}
