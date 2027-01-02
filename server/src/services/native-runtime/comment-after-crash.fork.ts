// Fork: Pi crashed while it opened the saved conversation of a task in review, so nobody heard the comment that this run carried. The task waits
// for its reviewer, and the server makes no start of its own on it. The comment goes the ordinary way once more instead, as its writer's own
// request. Its run opens the saved conversation. Until it has begun, whatever else asks for the agent waits for it.
import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, isNull, notInArray, or, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, runIdentityContexts, type Db } from "@paperclipai/db";
import { COMMENT_AGAIN_KEY, CRASH_START_WAIT, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { fellOpeningConversation } from "./fallen-start.fork.js";
import { crashSourceStillSaved, firstPiCrashSession, NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Wake = typeof agentWakeupRequests.$inferSelect;
type Writer = { type: "user" | "agent"; id: string };
export type CommentAgain = { wakeId: string; writer: Writer; ids: string[]; asked: Wake | undefined; at: Date; along?: CommentAgain[] };

/** Longer than this nobody waits for such a comment: something keeps its own run from starting. */
const GOES_FIRST_MS = 20 * 60_000;
const WAITS_TEXT = "The saved conversation could not be opened. Your message is saved, and it is answered next.";
export const BEHIND_TEXT = "An earlier message is answered first. Your message is saved, and it is answered after that.";
/** Of the first request, what its run was told beside the comment itself. */
const TOLD = ["resumeIntent", "followUpRequested", "reviewPathLost", "reviewPathConsumedRef", "reviewPathInstruction"];

/** The comments that this fallen run carried, by writer. Null when they can't all come back in this way: a turn had begun, it was the second crash
 * in a row, or the run also brought something that is no comment, for example a monitor's check. Then a person is asked about the whole run, and nothing gets lost in silence. */
export async function commentsOfFallenOpening(tx: Db, run: Run, issueId: string): Promise<CommentAgain[] | null> {
  const { companyId, agentId } = run, binding = { companyId, issueId, agentId, runId: run.id };
  // It comes back once.
  if (run.contextSnapshot?.[COMMENT_AGAIN_KEY] != null || !run.nativeSessionId || !await fellOpeningConversation(tx, { ...binding, normalizedSessionId: run.nativeSessionId })
    || !await firstPiCrashSession(tx, binding)) return null;
  const wakes = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.runId, run.id), notInArray(agentWakeupRequests.status, ["skipped", "cancelled"]))).orderBy(asc(agentWakeupRequests.requestedAt));
  const named = (wake: Wake) => [...new Set([...queuedCommentIdsFromWakePayload(wake.payload), wake.payload?.commentId])].filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (wakes.some(wake => !named(wake).length || wake.payload?.mutation !== "comment" || wake.reason === "task_retry" || wake.idempotencyKey?.startsWith("chat-inbound:"))) return null;
  const carried = [...new Set([...wakes.flatMap(named), ...queuedCommentIdsFromRunContext(run.contextSnapshot), run.contextSnapshot?.wakeCommentId])]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (!carried.length) return null;
  const read = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId, commentIds: carried });
  const comments = (await tx.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    inArray(issueComments.id, carried), isNull(issueComments.deletedAt))).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).filter(comment => !read.has(comment.id));
  const again = new Map<string, CommentAgain>();
  for (const comment of comments) {
    const writer: Writer | null = comment.authorType === "user" && comment.authorUserId ? { type: "user", id: comment.authorUserId }
      : comment.authorType === "agent" && comment.authorAgentId && comment.authorAgentId !== agentId ? { type: "agent", id: comment.authorAgentId } : null;
    if (!writer) return null;
    const own = again.get(`${writer.type}:${writer.id}`) ?? { wakeId: randomUUID(), writer, ids: [], at: comment.createdAt,
      asked: wakes.find(wake => wake.requestedByActorType === writer.type && wake.requestedByActorId === writer.id) };
    own.ids.push(comment.id);
    again.set(`${writer.type}:${writer.id}`, own);
  }
  return again.size ? [...again.values()] : null;
}

/** For whom these comments were written: the person who wrote, or the one for whom the agent's run acted that wrote. */
async function personsOf(db: Pick<Db, "select">, companyId: string, ids: string[]): Promise<Map<string, string | null>> {
  return new Map((await db.select({ id: issueComments.id, person: sql<string | null>`coalesce(${issueComments.authorUserId}, ${heartbeatRuns.responsibleUserId})` }).from(issueComments)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueComments.companyId), eq(heartbeatRuns.id, issueComments.createdByRunId)))
    .where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, ids)))).map(row => [row.id, row.person]));
}

/** Beyond the limit an hour, which a person does not wait for: an agent's comment starts no run of its own there, so each goes with the request of the
 * person for whom it was written, and with nobody else's. Null when that person's own comment does not come back with it. */
export async function goingWithTheirPersons(db: Pick<Db, "select">, companyId: string, again: CommentAgain[]): Promise<CommentAgain[] | null> {
  const agents = again.filter(one => one.writer.type === "agent"), persons = again.filter(one => one.writer.type === "user");
  const writtenFor = agents.length ? await personsOf(db, companyId, agents.flatMap(one => one.ids)) : new Map<string, string | null>();
  if (!persons.length || [...writtenFor.values()].some(person => !persons.some(one => one.writer.id === person))) return null;
  return persons.map(one => ({ ...one, along: agents.map(agent => ({ ...agent, ids: agent.ids.filter(id => writtenFor.get(id) === one.writer.id) })).filter(agent => agent.ids.length) }));
}

/** Saves each writer's comments again as that writer's own request. The caller holds the task and records their ids on the hold. By that record it is
 * known that the fallen run gave them to nobody (crash-input-returned.fork.ts). The run itself stays as it ended. */
export async function saveCommentsAgain(tx: Db, run: Run, issueId: string, holdId: string, again: CommentAgain[], now: Date): Promise<void> {
  const { companyId, agentId } = run, wait = { reason: "execution_recovery", recoveryActionId: holdId, message: WAITS_TEXT, expediteAt: now.getTime() };
  for (const { wakeId, writer, ids: own, asked, at, along = [] } of again) {
    // The person's own comments are the latest ones here: who is answered, and what a Stop or a Resume reads, goes by the last one.
    const ids = [...along.flatMap(one => one.ids), ...own];
    const told = Object.fromEntries([...along.map(one => one.asked), asked].flatMap(from => TOLD.flatMap(key => from?.payload?.[key] === undefined ? [] : [[key, from.payload[key]]])));
    const context = withQueuedCommentIdsInRunContext({ ...told, issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
      leavesWaitingMessages: true, [COMMENT_AGAIN_KEY]: run.id }, ids);
    await tx.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: asked?.source ?? "automation", triggerDetail: asked?.triggerDetail ?? "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: writer.type, requestedByActorId: writer.id, requestedAt: asked?.requestedAt ?? at, updatedAt: now,
      idempotencyKey: `comment-after-crash:${run.id}:${own[0]}`,
      payload: withQueuedCommentIdsInWakePayload({ ...told, issueId, mutation: "comment", _paperclipWakeContext: context, executionWait: wait }, ids) });
  }
  // Who wrote meanwhile waits behind them now. That wait ends with them, also when they are deleted before their run starts.
  await tx.update(agentWakeupRequests).set({ updatedAt: now, payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait}', ${JSON.stringify({ ...wait, message: BEHIND_TEXT })}::jsonb)` })
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${CRASH_START_WAIT}`));
  // Nobody else names the new requests to the worker that starts them. When nothing else goes on, it does not look for them by itself.
  await notifyDeferredWakesForIssue(tx, { companyId, issueId });
}

const againOf = sql`${issueRecoveryActions.evidence}#>'{freshContinuation,commentAgain}'`;
const crashHoldOf = (task: { companyId: string; issueId: string; agentId: string }) => and(eq(issueRecoveryActions.companyId, task.companyId),
  eq(issueRecoveryActions.sourceIssueId, task.issueId), eq(issueRecoveryActions.returnOwnerAgentId, task.agentId), eq(issueRecoveryActions.status, "resolved"),
  sql`jsonb_typeof(${againOf}) = 'array'`, sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'not_requested'`);

/** For whom this run is going to act. That is settled only while it is prepared (run-identity.ts, initializeRunIdentity), by the same rule: a person's
 * comment starts a run for its writer, and an agent's goes on for the person for whom the task went on last. */
async function willActFor(tx: Db, run: Run, issueId: string): Promise<string | null> {
  const ids = queuedCommentIdsFromRunContext(run.contextSnapshot).filter(isUuidLike);
  const written = ids.length ? await tx.select({ id: issueComments.id, writer: issueComments.authorUserId }).from(issueComments)
    .where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids))) : [];
  const writer = ids.flatMap(id => written.find(comment => comment.id === id)?.writer ?? []).at(-1);
  if (writer) return writer;
  const [last] = run.triggerDetail === "manual" ? [] : await tx.select({ person: runIdentityContexts.responsibleUserId }).from(issues)
    .innerJoin(runIdentityContexts, and(eq(runIdentityContexts.companyId, issues.companyId), eq(runIdentityContexts.status, "accepted"),
      sql`${runIdentityContexts.id} = coalesce(${issues.continuationIdentityContextId}, ${issues.originIdentityContextId})`))
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId)));
  return last ? last.person : run.responsibleUserId;
}

/** At its first claim, under the task lock: only the run that carries such a comment goes on from the fallen one, with the same proof as the server's
 * own start after a crash, and only the first of them. Not when it acts for another person than the fallen run did: as with any message after a
 * failed start, only that person takes its conversation further. */
export async function takeCrashedConversation(tx: Db, run: Run, issueId: string): Promise<void> {
  const { companyId, agentId } = run, { forceFreshSession, freshOnlyAfterUnfinishedRun, preTurnRetrySession: _saved, ...before } = run.contextSnapshot ?? {}, crashedId = before[COMMENT_AGAIN_KEY];
  if (typeof crashedId !== "string" || forceFreshSession === true && freshOnlyAfterUnfinishedRun !== true || before.requireSameSession === true) return;
  const [hold] = await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(crashHoldOf({ companyId, issueId, agentId }),
    eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), sql`${issueRecoveryActions.evidence}->>'runId' = ${crashedId}`)).limit(1).for("update");
  const [carried] = hold ? await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    or(eq(agentWakeupRequests.runId, run.id), run.wakeupRequestId ? eq(agentWakeupRequests.id, run.wakeupRequestId) : undefined),
    sql`${JSON.stringify((hold.evidence.freshContinuation as { commentAgain: string[] }).commentAgain)}::jsonb ? ${agentWakeupRequests.id}::text`)).limit(1) : [];
  const [fallen] = carried ? await tx.select({ person: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, crashedId))) : [];
  if (!hold || !fallen || fallen.person !== await willActFor(tx, run, issueId) || !await crashSourceStillSaved(tx, { companyId, issueId, agentId, runId: crashedId })) return;
  // Its context does not call it a retry of the fallen run: whom a run acts for goes by that, and this one acts for its own writer.
  const contextSnapshot = { ...before, recoveryActionId: hold.id, previousRunId: crashedId, requireSameSession: true };
  // From here on it is recorded for that person, and readKeptPiCrash opens the conversation for nobody else.
  await tx.update(heartbeatRuns).set({ contextSnapshot, retryOfRunId: crashedId, responsibleUserId: fallen.person }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id)));
  await tx.update(issueRecoveryActions).set({ evidence: { ...hold.evidence, continuationDelivery: "delivered", continuationRunId: run.id } })
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold.id)));
  Object.assign(run, { contextSnapshot, retryOfRunId: crashedId, responsibleUserId: fallen.person });
}

/** On the hold of a crash: the server could not bring its comment back in time, for example at the limit an hour, and asked a person. */
export const COMMENT_UNHEARD_KEY = "commentUnheard";

/** Whether this hold asks a person about such a comment, which fell twice or never came back. Another person's run does not answer that. */
export async function asksAboutFallenComment(db: Db, hold: Pick<typeof issueRecoveryActions.$inferSelect, "companyId" | "cause" | "ownerType" | "evidence">): Promise<boolean> {
  if (hold.cause !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE || hold.ownerType !== "board") return false;
  if (hold.evidence[COMMENT_UNHEARD_KEY] === true) return true;
  const [fell] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, hold.companyId),
    sql`${heartbeatRuns.id}::text = ${hold.evidence.runId}`, sql`${heartbeatRuns.contextSnapshot}->${COMMENT_AGAIN_KEY}::text is not null`));
  return fell !== undefined;
}

/** The hold behind which this request waits, because such a comment still waits for its run. Null for that comment's own request. */
export async function commentGoesFirst(db: Db, task: { companyId: string; issueId: string; agentId: string }, requestId?: string | null): Promise<string | null> {
  const [first] = await db.select({ holdId: issueRecoveryActions.id, wakeId: agentWakeupRequests.id }).from(issueRecoveryActions)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, issueRecoveryActions.companyId), eq(agentWakeupRequests.agentId, task.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId), sql`${againOf} ? ${agentWakeupRequests.id}::text`))
    .where(and(crashHoldOf(task), sql`${issueRecoveryActions.resolvedAt} > now() - ${GOES_FIRST_MS} * interval '1 millisecond'`,
      sql`exists (select 1 from ${issueComments} said where said.company_id = ${task.companyId} and said.deleted_at is null
        and coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb) ? said.id::text)`))
    .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id)).limit(1);
  return first && first.wakeId !== requestId ? first.holdId : null;
}

/** Whether this message stays out of a running turn: the turn answers a comment that came back, and the message is another person's. An agent's
 * message is the person's for whom that agent wrote it. */
export async function staysOutOfCommentsTurn(db: Pick<Db, "select">, run: Pick<Run, "companyId" | "responsibleUserId" | "contextSnapshot">, message: { personId?: string | null; commentId: string }): Promise<boolean> {
  if (typeof run.contextSnapshot?.[COMMENT_AGAIN_KEY] !== "string") return false;
  const wrote = async (ids: string[]) => [...(await personsOf(db, run.companyId, ids)).values()];
  const [person] = message.personId ? [message.personId] : await wrote([message.commentId]);
  return !person || !(await wrote(queuedCommentIdsFromRunContext(run.contextSnapshot).filter(isUuidLike))).every(one => one === person);
}
