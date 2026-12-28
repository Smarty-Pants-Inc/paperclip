import { and, eq, gt, inArray, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { afterTransactionCommit, agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { DEFERRED_WAKE_CONTEXT_KEY, givenToRun, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { PERSON_RETRY_WAKE_REASONS } from "./activity.js";
import { publishActivity, type ActivityPublication } from "./activity-log.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { writeDeferredExecutionWait } from "./deferred-execution-wait.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";
import { PERSON_BACKLOG_WAIT, PERSON_BLOCK_WAIT, setAside } from "./native-runtime/person-block.fork.js";
import { personAuthorSql, undeliveredPersonCommentIds } from "./queued-comment-delivery.js";
import { dependenciesReady, waitForStart } from "./saved-stop-message.js";

type Request = Pick<typeof agentWakeupRequests.$inferSelect, "reason" | "payload" | "requestedByActorType" | "requestedAt">;
type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId" | "resultJson"
  | "usageJson" | "retryOfRunId" | "startedAt">;

// A request and a run can each hold megabytes of input. These read only what this file looks at.
const messageKeys = (value: SQL) => sql`'commentId', ${value}->'commentId', 'wakeCommentId', ${value}->'wakeCommentId', 'wakeCommentIds', ${value}->'wakeCommentIds'`;
const { payload: whole } = agentWakeupRequests;
const requestPayload = sql<Record<string, unknown>>`jsonb_strip_nulls(jsonb_build_object(${messageKeys(sql`${whole}`)},
  'interactionId', ${whole}->'interactionId', 'interactionStatus', ${whole}->'interactionStatus', 'approvalId', ${whole}->'approvalId',
  'manualUserWake', ${whole}->'manualUserWake', 'taskRetry', jsonb_build_object('initiatedBy', ${whole}#>'{taskRetry,initiatedBy}'),
  'queuedCommentInterrupt', jsonb_build_object('requestedAt', ${whole}#>'{queuedCommentInterrupt,requestedAt}'),
  ${sql.raw(`'${DEFERRED_WAKE_CONTEXT_KEY}'`)}, jsonb_build_object(${messageKeys(sql`${whole}->${sql.raw(`'${DEFERRED_WAKE_CONTEXT_KEY}'`)}`)})))`;
const runColumns = { id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
  wakeupRequestId: heartbeatRuns.wakeupRequestId, retryOfRunId: heartbeatRuns.retryOfRunId, startedAt: heartbeatRuns.startedAt,
  contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["issueId", "commentId", "wakeCommentId", "wakeCommentIds",
    "retryNowRequestedAt", "retryNowRequestedByActorType"]),
  resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["firstTurnDispatchCommitted"]),
  usageJson: heartbeatRunJsonKeys(heartbeatRuns.usageJson, ["budgetDispatch"]) };

/**
 * What a task that a person set aside (Blocked, or moved to the backlog) says about a run, or about a request for one:
 * - "holds": the run carries a person's word, and the task was set aside after all of them. It must not start.
 * - "answered": a person's word is newer, so it goes on as ever.
 * - "not_asked": no person asked for this run. Only the messages it would take along are held back.
 * Null when no person has set the task aside.
 */
export type PersonDecisionAnswer = "holds" | "answered" | "not_asked" | null;

/**
 * The mark of a saved request that was held back so. The pass over saved queues sends it by this, whatever it asks for: by
 * itself that pass takes messages and answers, but no decision on an approval and no plain start. A request whose messages
 * the person has taken back since starts nothing.
 */
export const HELD_BY_PERSON = { heldByPerson: true } as const;
export const heldByPersonSql = sql`${agentWakeupRequests.payload} @> ${JSON.stringify(HELD_BY_PERSON)}::jsonb`;
export const isHeldStart = (payload: unknown) => parseObject(payload).heldByPerson === true && !messageIds(payload).length;

/** A saved request stays where it is: it gets that mark, and its wait says why. Asking again on the same task writes nothing. */
export async function holdRequest(tx: Db, request: { companyId: string; requestId: string }, status: string): Promise<void> {
  const wait = setAsideWait(status);
  const [held] = await tx.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify(HELD_BY_PERSON)}::jsonb` })
    .where(and(eq(agentWakeupRequests.companyId, request.companyId), eq(agentWakeupRequests.id, request.requestId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`not (${agentWakeupRequests.payload} @> ${JSON.stringify({ ...HELD_BY_PERSON, executionWait: wait })}::jsonb)`)).returning({ id: agentWakeupRequests.id });
  if (!held) return;
  const publications: ActivityPublication[] = [];
  await writeDeferredExecutionWait(tx, request, wait, { publications });
  afterTransactionCommit(() => publications.forEach(publishActivity));
}

/**
 * The one place that compares the moment a task was set aside with what people asked for. Every step that starts a run or
 * queues one asks here, and this takes the task's lock, except for a page that only shows the wait. A person's word is a
 * message the run carries (by the time it was written, however late its request was made), their Retry, their answer to
 * a card, their decision on an approval, "Send" on a waiting message or "Run now". A message that still waits for this
 * agent counts too: it asks to go on, and the older one goes first.
 *
 * A block or a move by the server or an agent keeps its own rules. A person's block that names this very agent as the one to clear it
 * asks the agent to work, so it holds nothing back. One that names other tasks ends with them.
 */
export async function askPersonDecision(tx: Db, asked: { companyId: string; issueId: string; agentId: string; context?: unknown;
  run?: Run; requestId?: string | null; request?: Request; readOnly?: boolean }): Promise<PersonDecisionAnswer> {
  const { companyId, issueId, agentId, run, requestId } = asked;
  const read = tx.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
    blockedTransitionAt: issues.blockedTransitionAt, unblockDescriptor: issues.unblockDescriptor }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  const [task] = await (asked.readOnly ? read : read.for("no key update"));
  const decision = task && await setAside(tx, task);
  if (!decision?.byPerson) return null;
  const aside = decision.at;
  const owner = task.unblockDescriptor?.owner;
  if (typeof owner === "object" && "agentId" in owner && owner.agentId === agentId) return null;
  if (decision.awaitsTasks && !task.unblockDescriptor && await dependenciesReady(tx, task)) return null;

  const requests: Request[] = asked.request ? [asked.request] : [];
  // The server's own retry repeats what people asked the failed attempts for.
  const runIds = run ? [run.id, ...await repeatedRunIds(tx, run)] : [];
  if (run || requestId) requests.push(...await tx.select({ reason: agentWakeupRequests.reason, payload: requestPayload,
    requestedByActorType: agentWakeupRequests.requestedByActorType, requestedAt: agentWakeupRequests.requestedAt })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), or(
      runIds.length ? inArray(agentWakeupRequests.runId, runIds) : undefined, requestId ? eq(agentWakeupRequests.id, requestId) : undefined))));
  const carried = [...new Set([asked.context, ...requests.flatMap(({ payload }) => [payload, parseObject(payload)[DEFERRED_WAKE_CONTEXT_KEY]])]
    .flatMap(messageIds))];
  const messages = carried.length ? await tx.select({ at: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), sql`${issueComments.id}::text = any(${sql.param(carried)}::text[])`,
    personsWordSql(companyId, issueId), isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt))) : [];
  const words = [...messages.map(message => message.at), ...[...requests.map(ownWord), retriedNow(run)].filter(at => at !== null)];
  if (words.some(at => at > aside) || await newerMessageWaits(tx, asked, aside)) return "answered";
  return words.length ? "holds" : "not_asked";
}

/** Whether the task was set aside after everything people asked this run for. Not once the provider has its first turn: that run has started. */
export async function personHoldsRun(tx: Db, run: Run, readOnly = false): Promise<boolean> {
  const issueId = run.contextSnapshot?.issueId;
  return typeof issueId === "string" && !reachedProvider(run) && await askPersonDecision(tx, { companyId: run.companyId, issueId,
    agentId: run.agentId, context: run.contextSnapshot, run, requestId: run.wakeupRequestId, readOnly }) === "holds";
}

function reachedProvider(run: Pick<Run, "resultJson" | "usageJson">): boolean {
  return Boolean(run.resultJson?.firstTurnDispatchCommitted || parseObject(run.usageJson?.budgetDispatch).handedOffAt);
}

/** The failed attempts that this run repeats, the latest first. With `unstarted`, only as far as none of them reached the provider. */
async function repeatedRunIds(tx: Db, run: Run, unstarted = false): Promise<string[]> {
  const ids: string[] = [];
  for (let previous = run.retryOfRunId; previous && !ids.includes(previous);) {
    const [attempt] = await tx.select({ retryOfRunId: heartbeatRuns.retryOfRunId,
      resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["firstTurnDispatchCommitted"]),
      usageJson: heartbeatRunJsonKeys(heartbeatRuns.usageJson, ["budgetDispatch"]) }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.id, previous)));
    if (!attempt || (unstarted && reachedProvider(attempt))) break;
    ids.push(previous);
    previous = attempt.retryOfRunId;
  }
  return ids;
}

function messageIds(value: unknown): string[] {
  const { wakeCommentId, commentId } = parseObject(value);
  return [...new Set([...queuedCommentIdsFromRunContext(value), wakeCommentId, commentId].filter(id => typeof id === "string"))];
}

/** A person wrote the comment. A review or an issue that GitHub sends by itself is saved like a message from an external chat, but it is
 * nobody's word: it has rules of its own (superseded-review-stop.ts). */
function personsWordSql(companyId: string, issueId: string) {
  return and(personAuthorSql(companyId, issueId), sql`${issueComments.id}::text <> all (array(select inbound.payload->>'commentId' from chat_actions inbound
    join chat_deliveries sent on sent.company_id = inbound.company_id and sent.id = inbound.delivery_id
    where inbound.company_id = ${companyId} and inbound.kind = 'inbound_wakeup' and inbound.payload->>'issueId' = ${issueId}
      and inbound.payload->>'commentId' is not null and sent.normalized_event ?| array['githubAutomatic', 'githubIssue']))`);
}

/** The time of a request that is a person's word itself. One that only brings a message is none: the message is. */
function ownWord({ reason, payload, requestedByActorType, requestedAt }: Request): Date | null {
  const { queuedCommentInterrupt, taskRetry, interactionId, interactionStatus, approvalId, manualUserWake } = parseObject(payload);
  const sent = parseObject(queuedCommentInterrupt).requestedAt;
  if (typeof sent === "string") return new Date(sent);
  if (requestedByActorType !== "user") return null;
  const retry = PERSON_RETRY_WAKE_REASONS.has(reason ?? "") && !parseObject(taskRetry).initiatedBy;
  const answer = Boolean(interactionId) && ["answered", "accepted", "rejected"].includes(String(interactionStatus));
  return retry || answer || Boolean(approvalId) || manualUserWake === true ? requestedAt : null;
}

/** "Retry now" on a planned retry. It is noted in the run itself. */
function retriedNow(run: Run | undefined): Date | null {
  const { retryNowRequestedAt: at, retryNowRequestedByActorType: by } = parseObject(run?.contextSnapshot);
  return by === "user" && typeof at === "string" ? new Date(at) : null;
}

/** Whether a person's message from after this moment still waits for the agent. */
export async function newerMessageWaits(tx: Db, { companyId, issueId, agentId }: { companyId: string; issueId: string; agentId: string }, moment: Date) {
  const newer = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), gt(issueComments.createdAt, moment), personsWordSql(companyId, issueId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)));
  if (!newer.length) return false;
  const ids = new Set((await waitingRequests(tx, companyId, issueId, agentId)).flatMap(request => queuedCommentIdsFromWakePayload(request.payload)));
  return (await undeliveredPersonCommentIds(tx, companyId, issueId, agentId, newer.map(({ id }) => id).filter(id => ids.has(id)))).length > 0;
}

function waitingRequests(db: Db, companyId: string, issueId: string, agentId: string) {
  return db.select({ payload: requestPayload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
}

/** What the writer of a held message reads under it. */
export const setAsideWait = (status: string) => status === "backlog" ? PERSON_BACKLOG_WAIT : PERSON_BLOCK_WAIT;

/** In a chat a move out of Blocked or the backlog has nothing to say itself: the held message is what goes on. On a task the move's run takes it along. */
export async function heldMessageWaits(tx: Db, { companyId, issueId, agentId }: { companyId: string; issueId: string; agentId: string }): Promise<boolean> {
  const [held] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, heldByPersonSql)).limit(1);
  return Boolean(held);
}

/** Asks for each request that was held back so, by its id. The others keep the time that the pass over saved requests has set for them. */
export async function askForHeldRequests(tx: Pick<Db, "select">, { companyId, issueId }: { companyId: string; issueId: string }): Promise<void> {
  const held = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, heldByPersonSql));
  for (const { id } of held) await notifyDeferredExecutionWork(tx, { companyId, requestId: id, immediate: true });
}

/** What the page says about this waiting request when the task was set aside after it, or null. It locks nothing. */
export async function personDecisionWait(db: Db, issueId: string,
  wake: Pick<typeof agentWakeupRequests.$inferSelect, "id" | "companyId" | "agentId" | "payload" | "runId">) {
  const { companyId, agentId } = wake;
  const [task] = await db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (task?.status !== "blocked" && task?.status !== "backlog") return null;
  const [run] = wake.runId ? await db.select(runColumns).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, wake.runId))) : [];
  return await askPersonDecision(db, { companyId, issueId, agentId, requestId: wake.id, readOnly: true, context: run?.contextSnapshot ?? wake.payload, run }) === "holds"
    ? setAsideWait(task.status) : null;
}

/**
 * Every message that waits on a task that was set aside after it, for the page. The queue it shows holds one request: that of the first
 * writer. Another writer's message has a request of its own. One can also have joined a run that was queued for something
 * else, such as the reopening of the task, or have been sent to the chat of a paused agent. Those two have no request yet.
 */
export async function messagesOnTaskSetAside(db: Db, issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" | "conversationAgentId">) {
  if ((issue.status !== "blocked" && issue.status !== "backlog") || !issue.assigneeAgentId) return null;
  const { id: issueId, companyId, assigneeAgentId: agentId } = issue;
  const { undeliveredConversationComments } = await import("./agent-conversations.js");
  const [saved, [run], unsent] = await Promise.all([
    waitingRequests(db, companyId, issueId, agentId),
    db.select(runColumns).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.status, "queued"), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)).orderBy(heartbeatRuns.createdAt).limit(1),
    issue.conversationAgentId ? undeliveredConversationComments(db, companyId, issueId) : [],
  ]);
  const ids = await undeliveredPersonCommentIds(db, companyId, issueId, agentId, [...new Set([...saved.flatMap(({ payload }) => queuedCommentIdsFromWakePayload(payload)),
    ...messageIds(run?.contextSnapshot), ...unsent.map(comment => comment.id)])], run ? [run.id] : []);
  if (!ids.length || await askPersonDecision(db, { companyId, issueId, agentId, context: { wakeCommentIds: ids }, run, readOnly: true }) !== "holds") return null;
  const comments = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    inArray(issueComments.id, ids))).orderBy(issueComments.createdAt, issueComments.id);
  return { hold: setAsideWait(issue.status), comments: comments.map(comment => ({ ...comment, authorType: "user" as const })) };
}

const statusOf = async (tx: Db, companyId: string, issueId: string) =>
  (await tx.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))))[0]!.status;
const heldRunMarks = { savedReceiptReturned: true, ...HELD_BY_PERSON };

/** For a run whose one saved request is back already (restoreSavedReceipt): only the marks are missing. */
export async function markHeldRun(tx: Db, run: Run, requestId: string, issueId: string): Promise<void> {
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(heldRunMarks)}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  await holdRequest(tx, { companyId: run.companyId, requestId }, await statusOf(tx, run.companyId, issueId));
}

/**
 * A run that must not start, because the task was set aside after it was asked for, gives every person's message back on
 * that person's own request. It waits there until the task is open again, and the pass over saved queues sends it. An
 * answer to a card and a decision on an approval go back the same way. What the run had been given goes back with its own
 * request. A retry gives back what its failed attempts held, when none of them reached the provider. The caller holds the
 * task's lock and has cancelled the run.
 */
export async function returnHeldMessages(tx: Db, run: Run, issueId: string, now: Date): Promise<void> {
  const failed = await repeatedRunIds(tx, run, true);
  const requests = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), inArray(agentWakeupRequests.runId, [run.id, ...failed]),
    ne(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    // A Retry has nothing of its own to give back. The person can press it again.
    sql`not (${agentWakeupRequests.payload} ?| array['taskRetry', 'githubSteering'])`,
  )).orderBy(agentWakeupRequests.requestedAt, agentWakeupRequests.id).for("update");
  const own = requests.find(request => request.id === run.wakeupRequestId);
  const carried = await undeliveredPersonCommentIds(tx, run.companyId, issueId, run.agentId, messageIds(run.contextSnapshot), [run.id, ...failed]);
  const authors = new Map(carried.length ? (await tx.select({ id: issueComments.id, author: issueComments.authorUserId }).from(issueComments)
    .where(and(eq(issueComments.companyId, run.companyId), inArray(issueComments.id, carried)))).map(row => [row.id, row.author]) : []);
  const back = new Map<string, string[]>(), inbound = (request: (typeof requests)[number]) => request.idempotencyKey?.startsWith("chat-inbound:");
  let last: { author?: string | null; request: (typeof requests)[number] } | undefined;
  for (const id of carried) {
    const author = authors.get(id);
    // What one person wrote in a row stays one queue on the page, where they can still change it or take it back.
    const request = last && last.author === author && !inbound(last.request) ? last.request
      : requests.find(request => parseObject(request.payload).commentId === id && (inbound(request) || request.requestedByActorId === author))
        ?? requests.find(({ payload }) => queuedCommentIdsFromWakePayload(payload).includes(id)) ?? own;
    if (!request) continue;
    back.set(request.id, [...back.get(request.id) ?? [], id]);
    last = { author, request };
  }
  const given = givenToRun(run.contextSnapshot), permitted = parseObject(given.explicitUserContinuation).commentId;
  // The permission names its message, so it goes with that one.
  const heir = [...back].find(([, ids]) => typeof permitted === "string" && ids.includes(permitted))?.[0] ?? (own && back.has(own.id) ? own.id : undefined);
  // Without these marks a claimed run counts as the one that delivered its messages, and as one whose provider work
  // nobody can judge. Everything behind it would wait for good.
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
    ...heldRunMarks, ...(heir ? { returnedRequestId: heir } : {}),
    ...(run.startedAt ? { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } : {}) })}::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  // After a Stop, the message also waits for that run's log. The pass over resolved holds makes it final, and finds the message by the
  // hold's id. The callback of the save would write that id too, but it need not come again.
  const holds = requests.map(({ payload }) => parseObject(parseObject(payload).executionWait).recoveryActionId).filter(id => typeof id === "string");
  const status = await statusOf(tx, run.companyId, issueId);
  for (const request of requests) {
    const ids = back.get(request.id), { coalescedIntoWakeupRequestId: _joined, ...payload } = parseObject(request.payload);
    const answer = !ids && ownWord(request) !== null && Boolean(payload.interactionId ?? payload.approvalId);
    if (!ids && !answer) continue;
    const context = { ...parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]), ...(request.id === heir ? given : {}) };
    await notifyDeferredExecutionWork(tx, { companyId: run.companyId, requestId: request.id });
    await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null,
      error: null, updatedAt: now, ...(typeof context.wakeReason === "string" ? { reason: context.wakeReason } : {}),
      payload: { ...(ids ? withQueuedCommentIdsInWakePayload({ ...payload,
        [DEFERRED_WAKE_CONTEXT_KEY]: withQueuedCommentIdsInRunContext(context, ids) }, ids) : payload),
        ...HELD_BY_PERSON, executionWait: { ...(ids && holds.length ? waitForStart(holds.at(-1)!) : {}), ...setAsideWait(status) } },
    }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, request.id)));
  }
}
