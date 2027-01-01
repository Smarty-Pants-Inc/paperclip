import { randomUUID } from "node:crypto";
import { agentWakeupRequests as wakes, agents, companyMemberships, heartbeatRuns, issueComments, issues, projects, type Db } from "@paperclipai/db";
import { and, asc, eq, inArray, isNotNull, isNull, lt, ne, or, sql } from "drizzle-orm";
import { DEFERRED_WAKE_CONTEXT_KEY, HANDED_ON_FOR, KEPT_FOR_NEXT_HOLDER, NOT_ON_THEIR_ACCESS, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../../lib/queued-comment-context.js";
import { notStopHeldAnswer } from "../../../lib/person-stop-answer-hold.js";
import { wakeOfNoUnknownAnswer } from "../../../services/answer-delivery-states.fork.js";
import { answerCustody, wakeHoldsUnsettledAnswer } from "../../../services/question-response-delivery.js";
import { notifyExternalAgentSettlement } from "../../external-agents/index.js";
import { notifyUnsafeWorkspaceExportRecovery } from "../../../services/unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../../../services/cancelled-workspace-preservation-notifications.js";
import { notifyChatRunMilestones } from "../../../services/chat-run-milestone-notifications.js";
import { notifyDeferredExecutionWork } from "../../../services/deferred-execution-notifications.js";
import { notifyExecutionRunWork } from "../../../services/execution-control-notifications.js";
import { appendHeartbeatRunEvent } from "../../../services/heartbeat-run-events.js";
import { notifyStrandedAgentStatus } from "../../../services/live-run-recovery-notifications.js";
import { notifyInstructionCollection } from "../../../services/instruction-collection-notifications.js";
import { deliveredQueuedCommentIds } from "../../../services/queued-comment-delivery.js";
import { notifyScheduledRetryCancellation } from "../../../services/scheduled-retry-cancellation-notifications.js";
import { secretService } from "../../../services/secrets.js";
import { parseObject } from "../domain/values.js";

const HANDED_OVER = "The task was handed on before this start began. What a person had written waits for the new holder.";
export { KEPT_FOR_NEXT_HOLDER, NOT_ON_THEIR_ACCESS } from "../../../lib/queued-comment-context.js";

/** A person's own words, given answer or question. A card that still waits for its answer stays where it is, and what an
 * approved tool or a new connection gave back stays with the agent that had asked for it. */
export const isForTheHolder = (actorType: string | null | undefined, payload: Record<string, unknown> | null) => actorType === "user" &&
  (payload?.mutation === "comment" || (payload?.mutation === "annotation_reaction" && payload.annotationReaction === "question") ||
    (payload?.mutation === "interaction" && ["accepted", "answered", "rejected"].includes(String(payload.interactionStatus)))) &&
  !payload.toolAction && !payload.externalChatContinuation && payload.interactionKind !== "connection_intent";

/** SQL: words that came with the task let the hand-over's own start go first. They may start once a turn of the new holder has ended, or, if
 * nobody has asked for that start, after the time that every saved request backs off. */
export const handedOnWordsAreDue = (run: { agentId: string; finishedAt: Date | null }) => or(sql`${wakes.payload}->>${HANDED_ON_FOR}::text is null`,
  lt(wakes.requestedAt, sql`now() - interval '30 seconds'`), and(eq(wakes.agentId, run.agentId), run.finishedAt ? lt(wakes.requestedAt, run.finishedAt) : undefined));

/** Under the task lock, as the hand-over's own start is saved: the words that came with the task stand behind it, in the order they had. */
export async function wordsWaitBehindTheStart(tx: Db, input: { companyId: string; issueId: string; agentId: string }) {
  const waiting = await tx.select({ id: wakes.id }).from(wakes).where(and(eq(wakes.companyId, input.companyId), eq(wakes.agentId, input.agentId),
    eq(wakes.status, "deferred_issue_execution"), notStopHeldAnswer, wakeOfNoUnknownAnswer,
    sql`${wakes.payload}->>'issueId' = ${input.issueId}`, sql`${wakes.payload}->>${HANDED_ON_FOR}::text is not null`))
    .orderBy(asc(wakes.requestedAt), asc(wakes.id));
  for (const { id } of waiting) await tx.update(wakes).set({ requestedAt: sql`clock_timestamp()` }).where(and(eq(wakes.companyId, input.companyId), eq(wakes.id, id)));
}

/** Whether this person is still a member and has every key of their own that the agent or the task's project needs. */
export async function worksOnTheirAccess(tx: Db, issueId: string, wake: Pick<typeof wakes.$inferSelect, "companyId" | "agentId" | "requestedByActorId">) {
  const { companyId, agentId } = wake, responsibleUserId = wake.requestedByActorId ?? "";
  const [task] = await tx.select({ adapterType: agents.adapterType, config: agents.adapterConfig, projectId: projects.id, projectEnv: projects.env }).from(issues)
    .innerJoin(agents, and(eq(agents.companyId, companyId), eq(agents.id, agentId))).leftJoin(projects, and(eq(projects.companyId, companyId), eq(projects.id, issues.projectId)))
    .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
      eq(companyMemberships.principalId, responsibleUserId), eq(companyMemberships.status, "active")))
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).limit(1);
  if (!task) return false;
  const secrets = secretService(tx), config = parseObject(task.config), agent = { consumerType: "agent" as const, consumerId: agentId, responsibleUserId };
  const missing = [...await secrets.collectMissingRuntimeBindings(companyId, config.env, agent),
    ...await secrets.collectMissingAdapterConfigRuntimeBindings(companyId, config, task.adapterType, agent),
    ...(task.projectId ? await secrets.collectMissingRuntimeBindings(companyId, task.projectEnv, { consumerType: "project", consumerId: task.projectId, responsibleUserId }) : [])];
  return !missing.some(key => key.bindingType === "user_secret_ref" && ["user_secret_missing", "secret_inactive"].includes(String(key.errorCode)));
}

type Assignment = { companyId: string; issueId: string; fromAgentId: string | null; toAgentId: string | null };

/** Direct assignment writers have the same two queues as the issue service. A Stop is not permission to start. */
export async function transferTaskInput(tx: Db, change: Assignment) {
  await answerCustody.reproject(tx, change, change.toAgentId);
  return handOverWaitingStarts(tx, change);
}

/** A stale dispatch may be the first observer of a hand-over made by an older writer. Recover the unstarted run and saved input left with its former holder. */
export async function recoverReassignedStart(tx: Db, issueId: string, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "startedAt">) {
  if (run.startedAt) return;
  const [task] = await tx.select({ holder: issues.assigneeAgentId, status: issues.status, chat: issues.conversationAgentId }).from(issues)
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))).for("update");
  if (!task || task.chat || task.holder === run.agentId) return;
  await handOverWaitingStarts(tx, { companyId: run.companyId, issueId, fromAgentId: run.agentId,
    toAgentId: ["done", "cancelled"].includes(task.status) ? null : task.holder }, { cancelledRunId: run.id });
}

/** Under the caller's task lock: a former holder's start that has not begun ends. What people had put into it (messages, a card's answer, an annotation
 * question) is saved once for the new holder, as an ordinary waiting request of each person: her messages with the first card she answered. The
 * hand-over's own start isn't touched and goes first, in the name of whoever answers for the task. A start that has begun and an external chat's
 * own receipt are left alone. Returns the requests saved for the new holder. */
export async function handOverWaitingStarts(tx: Db, input: Assignment, only?: { cancelledRunId: string } | { wakeId: string }): Promise<string[]> {
  const { companyId, issueId, fromAgentId, toAgentId } = input;
  if (fromAgentId && fromAgentId === toAgentId) return [];
  // The projection and even a retry's original receipt can name a Stop-held card. Neither can grant a turn.
  const transferable = and(notStopHeldAnswer, wakeOfNoUnknownAnswer, sql`not ${wakeHoldsUnsettledAnswer}`,
    sql`${wakes.payload}->>'preDispatchInputOnly' is distinct from 'true'`,
    sql`coalesce(${wakes.idempotencyKey}, '') !~ '^(chat-inbound|interaction-pending|primary-agent-link-wake):'`);
  const byPerson = eq(wakes.requestedByActorType, "user");
  const waiting = await tx.select({ wake: wakes, run: { id: heartbeatRuns.id, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot } })
    .from(wakes).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, wakes.runId)))
    .where(and(eq(wakes.companyId, companyId), transferable,
      sql`coalesce(${wakes.payload}->>'issueId', ${wakes.payload}->>'taskId', ${wakes.payload}#>>'{_paperclipWakeContext,issueId}', ${wakes.payload}#>>'{_paperclipWakeContext,taskId}') = ${issueId}`,
      // The dispatch gate can already have restored the person's receipt, detaching it from the cancelled run.
      only && "wakeId" in only ? and(eq(wakes.id, only.wakeId), eq(wakes.status, "deferred_issue_execution"), isNull(wakes.runId)) :
      only ? or(and(eq(wakes.runId, only.cancelledRunId), eq(heartbeatRuns.status, "cancelled"), isNull(heartbeatRuns.startedAt)),
        and(eq(wakes.agentId, fromAgentId!), eq(wakes.status, "deferred_issue_execution"), isNull(wakes.runId))) :
      // The next holder may need no key of hers, or she is a member again.
      or(inArray(wakes.error, [KEPT_FOR_NEXT_HOLDER, NOT_ON_THEIR_ACCESS]), and(sql`${wakes.error} is distinct from ${HANDED_OVER}`, toAgentId ? ne(wakes.agentId, toAgentId) : undefined, or(
        and(or(eq(wakes.status, "deferred_issue_execution"), and(byPerson, eq(wakes.status, "queued"))), isNull(wakes.runId)),
        and(isNotNull(heartbeatRuns.id), isNull(heartbeatRuns.startedAt), fromAgentId ? or(byPerson, eq(wakes.agentId, fromAgentId)) : byPerson, or(
          inArray(heartbeatRuns.status, ["queued", "scheduled_retry"]),
          // The request that hands the task on may have stopped it already, just before this transaction.
          and(eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "issue_reassigned"), sql`not exists (select 1 from heartbeat_runs later
            where later.company_id = ${companyId} and later.context_snapshot->>'issueId' = ${issueId} and later.started_at > ${heartbeatRuns.finishedAt})`))))))))
    .orderBy(asc(wakes.id)).for("update", { of: wakes }); // Locked by id, as promoteDeferredWorkIntents does.
  if (!waiting.length) return [];
  waiting.sort((a, b) => a.wake.requestedAt.getTime() - b.wake.requestedAt.getTime());
  const now = new Date(), ended = new Set<string>();
  for (const run of new Map(waiting.flatMap(({ run }) => run ? [[run.id, run] as const] : [])).values()) {
    if (run.status !== "cancelled") {
      for (const notify of [notifyExecutionRunWork, notifyInstructionCollection, notifyCancelledWorkspacePreservation, notifyScheduledRetryCancellation]) await notify(tx, { companyId, runId: run.id });
      await notifyExternalAgentSettlement(tx, { companyId, runId: run.id });
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId, issueId });
      await notifyChatRunMilestones(tx, { companyId, issueId });
      const stopped = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: HANDED_OVER, errorCode: "issue_reassigned",
        executionStatusDeliveryId: randomUUID(), // It never started: nothing of it is left to reconcile.
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"executionRecovery":{"kind":"bootstrap","providerWorkStarted":false}}'::jsonb`,
      }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, run.status), isNull(heartbeatRuns.startedAt)))
        .returning({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId });
      if (!stopped.length) continue;
      // The run's own record says why it never began, as when the queue itself ends such a start.
      await appendHeartbeatRunEvent(tx, { companyId, runId: run.id, agentId: stopped[0]!.agentId, eventType: "lifecycle", stream: "system", level: "warn", message: HANDED_OVER,
        payload: { issueId, previousAssigneeAgentId: fromAgentId, currentAssigneeAgentId: toAgentId } });
    }
    ended.add(run.id);
  }
  // A next try after a turn that fell is the server's own request. The answer or question that it repeats stands in the person's first one.
  const over = waiting.filter(({ run }) => !run || ended.has(run.id));
  const repeated = over.flatMap(({ wake, run }) => wake.requestedByActorType === "user" ? [] : [run?.context?.interactionId ?? run?.context?.annotationCommentId]).filter(id => typeof id === "string");
  const asked = repeated.length ? await tx.select().from(wakes).where(and(eq(wakes.companyId, companyId), byPerson, transferable, sql`${wakes.payload}->>'issueId' = ${issueId}`,
    sql`coalesce(${wakes.payload}->>'interactionId', ${wakes.payload}->>'annotationCommentId') = any(${sql.param(repeated)}::text[])`)).orderBy(asc(wakes.requestedAt)) : [];
  const rows = [...over, ...asked.map(wake => ({ wake, run: null }))].map(({ wake, run }) => {
    const payload = parseObject(wake.payload), typed = payload.mutation !== "comment" && isForTheHolder(wake.requestedByActorType, payload);
    const ids = [...queuedCommentIdsFromRunContext(run?.context), ...queuedCommentIdsFromWakePayload(payload), ...queuedCommentIdsFromRunContext(payload.taskRetry),
      ...(payload.commentId === payload.sourceCommentId ? [] : [payload.commentId])].filter((id): id is string => typeof id === "string");
    return { wake, run, payload, typed, ids };
  });
  const comments = new Map((await tx.select({ id: issueComments.id, author: sql<string>`${issueComments.authorUserId}`, createdAt: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), sql`${issueComments.id}::text = any(${sql.param(rows.flatMap(row => row.ids))}::text[])`,
    eq(issueComments.authorType, "user"), isNotNull(issueComments.authorUserId), isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)))).map(row => [row.id, row]));
  const settled: string[] = [], given = new Set<unknown>();
  const people = new Map<string, { parts: Array<{ key: string | null; source: unknown; fields: Record<string, unknown> }>; messages: Set<string> }>();
  const of = (person: string) => people.get(person) ?? people.set(person, { parts: [], messages: new Set() }).get(person)!;
  for (const { wake, run, payload, typed, ids } of rows) {
    const live = ids.filter(id => comments.has(id));
    // An answer names the message it goes back to, and a request saved beside a running turn may name one that this turn has taken.
    const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: wake.agentId, commentIds: live });
    const own = live.filter(id => !delivered.has(id));
    // Without a person's input a saved request keeps the rules it has.
    if (!run && !typed && !own.length && wake.error !== KEPT_FOR_NEXT_HOLDER) continue;
    settled.push(wake.id);
    for (const id of own) of(comments.get(id)!.author).messages.add(id);
    // A saved request that already has a run in line stands beside that run's own. The older one is hers; the run's can be somebody else's who
    // pressed "send now".
    const answered = payload.interactionId ?? payload.annotationCommentId;
    if (!typed || !wake.requestedByActorId || !answered || given.has(answered)) continue;
    given.add(answered);
    const { [DEFERRED_WAKE_CONTEXT_KEY]: context, executionWait: _wait, queuedCommentInterrupt: _sendNow, ...fields } = payload;
    // An answer would work for whoever the card was asked for. `manualUserWake` binds it to the person who gave it.
    of(wake.requestedByActorId).parts.push({ key: wake.idempotencyKey, source: parseObject(context).source ?? run?.context?.source,
      fields: { ...fields, manualUserWake: true, ...(fields.annotationReaction ? { annotationReactionUserId: wake.requestedByActorId } : {}) } });
  }
  for (const agentId of new Set(over.map(({ wake }) => wake.agentId))) await notifyStrandedAgentStatus(tx, { companyId, agentId });
  await tx.update(wakes).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: toAgentId ? HANDED_OVER : KEPT_FOR_NEXT_HOLDER })
    .where(and(eq(wakes.companyId, companyId), transferable, or(inArray(wakes.id, settled), inArray(wakes.runId, [...ended]))));
  if (!people.size) return [];
  // A turn goes on for whoever spoke last on the task. The hand-over's own start doesn't: it works for whoever answers for the task.
  await tx.update(issues).set({ continuationIdentityContextId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!toAgentId) return [];
  const saved: string[] = [];
  for (const [person, { parts, messages }] of people) {
    const said = [...messages].sort((a, b) => comments.get(a)!.createdAt.getTime() - comments.get(b)!.createdAt.getTime());
    let first = parts.find(({ fields }) => fields.interactionId);
    if (said.length && !first) parts.unshift(first = { key: null, source: "issue.comment", fields: { mutation: "comment" } });
    for (const part of parts) {
      const { manualUserWake: _own, ...context } = part.fields;
      const [request] = await tx.insert(wakes).values({ companyId, agentId: toAgentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person, requestedAt: sql`clock_timestamp()`, idempotencyKey: part.key,
        payload: withQueuedCommentIdsInWakePayload({ ...part.fields, issueId, [HANDED_ON_FOR]: person, [DEFERRED_WAKE_CONTEXT_KEY]: {
          ...context, issueId, taskId: issueId, wakeReason: "issue_commented", source: part.source, responsibleUserId: person, [HANDED_ON_FOR]: person } }, part === first ? said : []),
      }).returning({ id: wakes.id });
      saved.push(request!.id);
      await notifyDeferredExecutionWork(tx, { companyId, requestId: request!.id });
    }
  }
  return saved;
}
