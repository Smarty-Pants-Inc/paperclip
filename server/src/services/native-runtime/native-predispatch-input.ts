import { createHash } from "node:crypto";
import { and, asc, eq, inArray, isNotNull, isNull, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, agents, heartbeatRunEvents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues, nativeRunResults, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { isConversation } from "../../lib/conversation-wake-policy.js";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { hasNativeExecutionStartEvidence } from "./native-restart-recovery.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { currentConversationCommentCondition } from "../agent-conversations.js";
import { acceptedFirstTurnCommentIdsSql, deliveredQueuedCommentIds, readAndCitedCommentSql, steeredInputDeliveryRecords } from "../queued-comment-delivery.js";
import { hasNativePreDispatchFailureRecord } from "../heartbeat/run-failure-cause.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { lockQueuedStopWakes } from "../person-stop-before-turn.js";
import { isManualOnlyPauseStop } from "../governance-pause-stop.js";
import { deferredWorkIntentWait } from "../work-intent-outbox.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

/** Remote provider-pack checks that fail before the executor launches a runner (native-session-executor.ts
 * definitelyPreSession). */
const REMOTE_PROVIDER_PRE_LAUNCH_FAILURES: ReadonlySet<string> = new Set([
  "runner_remote_provider_verification_unavailable",
  "runner_remote_provider_artifact_incompatible",
  "runner_remote_provider_launch_unprepared",
]);

/** A manual Pause stopped this run before any provider work (#23245): its Runner may have
 * started, but the provider never opened a session or took a turn, so its input was never
 * sent. A person's Stop is different: it hands the input back to the composer. */
async function manualPauseStoppedBeforeProviderWork(tx: Pick<Db, "select">, run: typeof heartbeatRuns.$inferSelect) {
  if (run.status !== "cancelled" || !isManualOnlyPauseStop(run)) return false;
  const result = parseObject(run.resultJson);
  if (result.personStop !== undefined || result.cancelledByActorType !== undefined) return false;
  const [work] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  if (work) return false;
  const [saved] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  return !saved;
}

/** Settle passive receipts on delivery proof, independently of the run outcome. */
async function settlePassiveInput(tx: Pick<Db, "select" | "selectDistinctOn" | "update">,
  issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect) {
  const person = issue.conversationUserId ?? run.responsibleUserId;
  if (issue.assigneeAgentId !== run.agentId || issue.executionRunId && issue.executionRunId !== run.id ||
      issue.conversationAgentId && (issue.conversationAgentId !== run.agentId ||
        run.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration)) return;
  const wakes = await pendingParkedReceipts(tx, issue, run).for("update");
  const ids = [...new Set(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))].filter(isUuidLike);
  if (!ids.length) return;
  // Requested opening IDs, an unaccepted seal, and an uncited history read
  // do not prove delivery. A later Stop does not revoke an accepted seal,
  // whether its own release or a later run's release settles the receipt.
  const delivered = person ? await tx.selectDistinctOn([issueComments.id], { id: issueComments.id, runId: heartbeatRuns.id })
    .from(heartbeatRuns).innerJoin(issueComments, and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, ids),
      eq(issueComments.authorUserId, person), eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
      sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
    )).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.responsibleUserId, person), isNotNull(heartbeatRuns.finishedAt),
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issue.id}`,
      issue.conversationAgentId ? sql`${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' = to_jsonb(${issue.conversationSessionGeneration}::integer)` : undefined,
      sql`(${heartbeatRuns.contextSnapshot}->>'antigravitySwarmCommentId' is null or
        ${heartbeatRuns.contextSnapshot}->>'antigravitySwarmCommentId' = ${issueComments.id}::text)`,
      sql`((${acceptedFirstTurnCommentIdsSql(heartbeatRuns)}) ? ${issueComments.id}::text
        or ${readAndCitedCommentSql(heartbeatRuns)})`,
    )).orderBy(issueComments.id, heartbeatRuns.id) : [];
  const owners = new Map(delivered.map(row => [row.id, row.runId]));
  const steered = await steeredInputDeliveryRecords(tx, { companyId: run.companyId, issueId: issue.id,
    agentId: run.agentId, commentIds: ids, commentCondition: currentConversationCommentCondition(),
    ...(issue.conversationAgentId ? { conversationSessionGeneration: issue.conversationSessionGeneration } : {}),
  });
  const revisions = new Map((await tx.select({ id: issueComments.id, body: issueComments.body, updatedAt: issueComments.updatedAt })
    .from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id),
      inArray(issueComments.id, ids)))).map(comment => [comment.id, comment]));
  const reservations = new Map(wakes.flatMap(wake => Object.entries(parseObject(wake.payload?.queuedSteeringReservations))
    .map(([id, value]) => [id, parseObject(value)] as const)));
  for (const row of steered) {
    const comment = revisions.get(row.id), sent = reservations.get(row.id);
    if (!comment || !sent || sent.commentUpdatedAt !== comment.updatedAt.toISOString() ||
        sent.messageDigest !== createHash("sha256").update(comment.body).digest("hex") ||
        typeof sent.expectedTurnId !== "string" || !sent.expectedTurnId ||
        typeof row.turnId !== "string" || !row.turnId || sent.expectedTurnId !== row.turnId) continue;
    owners.set(row.id, row.runId);
  }
  const now = new Date();
  for (const wake of wakes) {
    const original = queuedCommentIdsFromWakePayload(wake.payload);
    const left = original.filter(id => !owners.has(id));
    if (left.length === original.length) continue;
    const runs = new Set(original.flatMap(id => owners.get(id) ?? []));
    await tx.update(agentWakeupRequests).set({ updatedAt: now,
      ...(left.length ? { payload: withQueuedCommentIdsInWakePayload(wake.payload, left) } : {
        // Coalesced wakes require one target run for idle sleep. Split delivery
        // has no single target, but every ID has already been delivered.
        status: runs.size === 1 ? "coalesced" : "completed", finishedAt: now,
        runId: runs.size === 1 ? [...runs][0] : null,
      }),
    }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id)));
  }
}

function pendingParkedReceipts(tx: Pick<Db, "select">, issue: typeof issues.$inferSelect, run: { companyId: string; agentId: string }) {
  return tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`,
    sql`${agentWakeupRequests.idempotencyKey} = 'continuous-unanswered:' || (${agentWakeupRequests.payload}->>'preDispatchSourceRunId')`,
    issue.conversationAgentId ? sql`${agentWakeupRequests.payload}#>'{_paperclipWakeContext,conversationSessionGeneration}' = to_jsonb(${issue.conversationSessionGeneration}::integer)` : undefined,
    sql`exists (select 1 from ${heartbeatRuns} source_run
      where source_run.id::text = ${agentWakeupRequests.payload}->>'preDispatchSourceRunId'
        and source_run.company_id = ${run.companyId} and source_run.agent_id = ${run.agentId}
        and source_run.status = 'failed'
        and coalesce(source_run.native_issue_id::text, source_run.issue_id::text, source_run.context_snapshot->>'issueId') = ${issue.id})`,
  )).orderBy(asc(agentWakeupRequests.id));
}

export async function takeParkedInputIntoOpening(tx: Pick<Db, "select" | "selectDistinctOn" | "update">, issue: typeof issues.$inferSelect,
  run: typeof heartbeatRuns.$inferSelect, context: Record<string, unknown>): Promise<Record<string, unknown> | null> {
  const person = issue.conversationUserId ?? run.responsibleUserId;
  if (!person || run.responsibleUserId !== person || issue.assigneeAgentId !== run.agentId || issue.executionRunId !== run.id ||
      ["done", "cancelled"].includes(issue.status) ||
      issue.conversationAgentId && (issue.conversationAgentId !== run.agentId ||
        context.conversationSessionGeneration != null && context.conversationSessionGeneration !== issue.conversationSessionGeneration)) return null;
  await settlePassiveInput(tx, issue, { ...run, contextSnapshot: context });
  const parked = [...new Set((await pendingParkedReceipts(tx, issue, run)).flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))]
    .filter(isUuidLike);
  const copiedTake = parseObject(context.parkedInputTaken);
  const recorded = (key: string) => Array.isArray(copiedTake[key])
    ? (copiedTake[key] as unknown[]).filter((id): id is string => typeof id === "string") : [];
  const copiedAdded = (key: string) => copiedTake.runId !== run.id ? recorded(key) : [];
  const ownAdded = (key: string) => copiedTake.runId === run.id ? recorded(key) : [];
  const addedInput = copiedAdded("inputAdded"), addedMarks = copiedAdded("marksAdded");
  const own = [...queuedCommentIdsFromRunContext(context), ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : [])]
    .filter(id => !addedInput.includes(id));
  const carried = Array.isArray(context.carriedQuestionCommentIds)
    ? context.carriedQuestionCommentIds.filter((id): id is string => typeof id === "string" && !addedMarks.includes(id)) : [];
  const copiedAdditions = addedInput.length > 0 || addedMarks.length > 0;
  const ownInputOnly = () => ({ ...withQueuedCommentIdsInRunContext(context, [...new Set(own)]), carriedQuestionCommentIds: carried });
  if (!parked.length) return copiedAdditions ? ownInputOnly() : null;
  const taken = (await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, parked),
    eq(issueComments.authorUserId, person), eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
    sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
  )).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  if (!taken.length) return copiedAdditions ? ownInputOnly() : null;
  const ids = [...taken, ...new Set(own.filter(id => !taken.includes(id)))];
  return { ...withQueuedCommentIdsInRunContext(context, ids), carriedQuestionCommentIds: [...new Set([...taken, ...carried])],
    parkedInputTaken: { runId: run.id, commentIds: taken,
      inputAdded: [...new Set([...ownAdded("inputAdded"), ...taken.filter(id => !own.includes(id))])],
      marksAdded: [...new Set([...ownAdded("marksAdded"), ...taken.filter(id => !carried.includes(id))])] } };
}

/** Whether the chat's current session began (its boundary comment) after `at`. */
async function chatSessionBeganAfter(tx: Pick<Db, "select">, issue: typeof issues.$inferSelect, at: Date) {
  if (!issue.conversationBoundaryCommentId) return false;
  const [boundary] = await tx.select({ createdAt: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, issue.companyId), eq(issueComments.id, issue.conversationBoundaryCommentId)));
  return !boundary || boundary.createdAt > at;
}

/** Issue-release hook: settle proved Pi input, park input from a failed start, or save the
 * input of a start that a manual Pause stopped, for the Resume to send. */
export async function requeueNativePreDispatchInput(db: Db, scope: { id: string; companyId: string }) {
  const [source] = await db.select({ issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text,
    ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)));
  if (!source?.issueId) return;
  await db.transaction(async tx => {
    // Serialize issue ownership without blocking a run event writer's FK KEY SHARE.
    const [issue] = await tx.select().from(issues).where(and(eq(issues.id, source.issueId!),
      eq(issues.companyId, scope.companyId))).for("no key update");
    // With routed Stops, the task's queued wakes come before the run (THE RULE's order).
    if (crossProcessWorkEnabled()) {
      const [owner] = await tx.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)));
      if (owner) await lockQueuedStopWakes(tx, { companyId: scope.companyId, agentId: owner.agentId, issueId: source.issueId! });
    }
    const [row] = await tx.select({ run: heartbeatRuns, config: agents.adapterConfig }).from(heartbeatRuns)
      .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, scope.companyId)))
      .where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)))
      .for("update", { of: heartbeatRuns });
    if (!issue || !row || row.config.provider !== "pi_rpc") return;
    if (row.run.finishedAt) await settlePassiveInput(tx, issue, row.run);
    const pauseStopped = row.run.status === "cancelled" && await manualPauseStoppedBeforeProviderWork(tx, row.run);
    if (row.run.status !== "failed" && !pauseStopped) return;
    const result = parseObject(row.run.resultJson);
    const contextSnapshot = parseObject(row.run.contextSnapshot);
    // Bootstrap failure is unconsumed input, not a failed delivery. Keep the
    // stock execution-evidence fence: a setup error label alone proves nothing.
    const recovery = parseObject(result.executionRecovery);
    const inheritedProcess = typeof row.run.runnerProfileJson?.inheritedProcessIdentityRunId === "string";
    // A native run whose remote provider pack could not be verified, prepared or matched fails after its executor
    // claimed it, so it carries no pre-dispatch record (run-completion writes one only for unclaimed runs). These
    // checks run on the worker before any runner is launched, and the canonical proof below still holds: the executor
    // records native.process_start_requested before any backend may spawn a runner, and runner events carry a source
    // event ID. Its person input was never sent, so it is parked like a failed start's. Without this, a newer
    // message's run became the task's new execution path, the failed run's hold resolved as restored, and the failed
    // message was never answered or offered Retry.
    const claimedNativeFailure = row.run.runtimeMode === "native" && row.run.status === "failed"
      && REMOTE_PROVIDER_PRE_LAUNCH_FAILURES.has(row.run.errorCode ?? "");
    const preDispatch = pauseStopped || recovery.providerWorkStarted !== true &&
      (recovery.providerWorkStarted === false || hasNativePreDispatchFailureRecord(result) || claimedNativeFailure) &&
      !row.run.sessionIdAfter && (inheritedProcess || !row.run.processPid && !row.run.processGroupId && !row.run.processStartedAt) &&
      !(await hasNativeExecutionStartEvidence(tx, row.run)) &&
      !(await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
        eq(nativeRunResults.companyId, scope.companyId), eq(nativeRunResults.runId, scope.id))).limit(1)).length;
    // A run the Pause stopped while still queued never reached preparation, which records its chat session
    // generation. It belongs to the chat's current session unless a new one began after the run was created.
    const generation = contextSnapshot.conversationSessionGeneration
      ?? (pauseStopped && !row.run.startedAt && !await chatSessionBeganAfter(tx, issue, row.run.createdAt)
        ? issue.conversationSessionGeneration : undefined);
    if (preDispatch) await parkUnansweredInput(tx, issue, row, generation, pauseStopped);
  });
}

/** Before ending a refused wait, under the claim's locks and only after its no-work checks.
 * False keeps the run resumable: no other provider has Pi's passive handback contract. */
export async function parkRefusedWaiterInput(tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect) {
  // The heartbeat fast path skips prepareConversationTurn on ordinary tasks.
  // Do not end a wait on the strength of an input receipt that path never takes.
  if (!isConversation(issue)) return false;
  const [agent] = await tx.select({ provider: sql<string>`${agents.adapterConfig}->>'provider'` }).from(agents)
    .where(and(eq(agents.companyId, run.companyId), eq(agents.id, run.agentId))).limit(1);
  if (agent?.provider !== "pi_rpc") return false;
  // A passive receipt carries only comments. A typed opening can also have
  // comments: keep its own run even if those comments could be handed back.
  const typed = (value: Record<string, unknown>) => value.mutation === "interaction" || value.interactionId != null
    || value.interactionKind != null || value.interactionStatus != null
    || value.mutation === "annotation_reaction" || value.annotationCommentId != null || value.annotationReaction != null
    || value.chatCompletionDeliveryIds != null || value.chatCompletionUpdates != null;
  if (!run.wakeupRequestId || typed(parseObject(run.contextSnapshot)) || readFirstTurnQueuedInputReceipt(run)?.interactionIds?.length) return false;
  const [wake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.reason, "issue_commented"))).limit(1);
  if (!wake || typed(parseObject(wake.payload)) || typed(parseObject(wake.payload?._paperclipWakeContext))) return false;
  const [answer] = await tx.select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries).where(and(
    eq(issueQuestionResponseDeliveries.companyId, run.companyId), eq(issueQuestionResponseDeliveries.issueId, issue.id),
    eq(issueQuestionResponseDeliveries.targetRunId, run.id))).limit(1);
  if (answer) return false;
  return parkUnansweredInput(tx, issue, { run }, run.contextSnapshot?.conversationSessionGeneration, false);
}

async function parkUnansweredInput(tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  issue: typeof issues.$inferSelect, row: { run: typeof heartbeatRuns.$inferSelect }, generation: unknown, pauseStopped: boolean) {
    const scope = row.run;
    const result = parseObject(row.run.resultJson);
    const contextSnapshot = parseObject(row.run.contextSnapshot);
    if (issue.assigneeAgentId !== row.run.agentId || ["done", "cancelled"].includes(issue.status) ||
        issue.conversationAgentId && (issue.conversationAgentId !== row.run.agentId ||
        generation !== issue.conversationSessionGeneration)) return false;
    // Nothing self-starts after a person's Stop (0260): whatever was not taken went back to their input box.
    if (parseObject(result.personStop).requestedAt !== undefined) return false;
    // Only a new, pending receipt proves this handback. A prior key prevents
    // duplicate release but cannot prove an opening is still owed.
    if ((await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, scope.companyId),
      eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${scope.id}`))).limit(1)).length) return false;
    const answered = new Set(Object.values(parseObject(result.continuousReplies)).flatMap(value => {
      const ids = parseObject(value).questionCommentIds;
      return Array.isArray(ids) ? ids : [];
    }));
    // A comment a person's Stop handed back to the input box is the person's to send again, never the next run's.
    const returned = parseObject(result.personStop).returned;
    if (Array.isArray(returned)) for (const id of returned) answered.add(id);
    const inherited = parseObject(result.continuedSessionInput);
    const inheritedIds = inherited.runId === row.run.id && inherited.sessionId === row.run.nativeSessionId && Array.isArray(inherited.commentIds)
      ? inherited.commentIds.filter((id): id is string => typeof id === "string") : [];
    let ids = [...new Set([
      ...Object.entries(parseObject(result.queuedSteeringAcknowledgements))
        .filter(([, receipt]) => parseObject(receipt).status === "acknowledged")
        .sort((a, b) => String(parseObject(a[1]).acknowledgedAt).localeCompare(String(parseObject(b[1]).acknowledgedAt)))
        .map(([id]) => id),
      ...inheritedIds,
    ])].filter(id => !answered.has(id));
    const [wake] = row.run.wakeupRequestId ? await tx.select({ payload: agentWakeupRequests.payload, requestedAt: agentWakeupRequests.requestedAt })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, scope.companyId),
        eq(agentWakeupRequests.id, row.run.wakeupRequestId))) : [];
    ids = [...new Set([...queuedCommentIdsFromRunContext(contextSnapshot), contextSnapshot.wakeCommentId,
      ...queuedCommentIdsFromWakePayload(wake?.payload), wake?.payload?.commentId,
      parseObject(wake?.payload?._paperclipWakeContext).wakeCommentId,
      ...(readFirstTurnQueuedInputReceipt(row.run)?.commentIds ?? []), ...ids])]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id) && !answered.has(id));
    // A successor already admitted under this issue lock owns its input. A
    // prior handback or ordinary deferred wake also keeps its exact receipt.
    const owners = await tx.select({ context: heartbeatRuns.contextSnapshot, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.agentId, row.run.agentId),
        ne(heartbeatRuns.id, scope.id), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
        sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
          ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issue.id}`));
    const owned = new Set(owners.flatMap(owner => [
      ...queuedCommentIdsFromRunContext(owner.context),
      ...(typeof owner.context?.wakeCommentId === "string" ? [owner.context.wakeCommentId] : []),
      ...(Array.isArray(parseObject(parseObject(owner.context).firstTurnQueuedInput).commentIds)
        ? parseObject(parseObject(owner.context).firstTurnQueuedInput).commentIds as string[] : []),
      ...Object.keys(parseObject(parseObject(owner.result).queuedSteeringAcknowledgements)),
    ]));
    const pending = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, row.run.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`));
    for (const wake of pending) for (const id of queuedCommentIdsFromWakePayload(wake.payload)) owned.add(id);
    const delivered = await deliveredQueuedCommentIds(tx, { companyId: scope.companyId, issueId: issue.id,
      agentId: row.run.agentId, commentIds: ids });
    // Messages, not the system retry's requester, carry the person's authority.
    // Re-read authors/generation/boundary and chronology, never arbitrary IDs
    // copied into a run context. Stop-returned inputs were removed above.
    const person = issue.conversationUserId ?? row.run.responsibleUserId;
    const comments = ids.length && person ? await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, ids),
      eq(issueComments.authorUserId, person), eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
      sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
    )).orderBy(asc(issueComments.createdAt), asc(issueComments.id)) : [];
    const owed = ids.filter(id => !owned.has(id) && !delivered.has(id));
    ids = comments.map(comment => comment.id).filter(id => !owned.has(id) && !delivered.has(id));
    // A refused waiter can still resume. Do not end it if any owed input cannot be parked.
    if (row.run.status === "running" && ids.length !== owed.length) return false;
    // The admission guard uses this pending receipt to find a refusal even
    // after a board edit clears both run pointers. Without one, re-arm.
    if (!ids.length) return false;
    const context = withQueuedCommentIdsInRunContext({ issueId: issue.id, source: "issue.comment",
      wakeReason: "issue_commented", forceFreshSession: false,
      ...(issue.conversationAgentId ? { conversationSessionGeneration: issue.conversationSessionGeneration } : {}),
    }, ids);
    await tx.insert(agentWakeupRequests).values({ companyId: scope.companyId, agentId: row.run.agentId,
      source: "issue", triggerDetail: "comment", reason: "issue_commented",
      status: "deferred_issue_execution",
      // A failed start leaves a pending input receipt, not another automatic
      // start: only the existing bounded retry scheduler (or the person's next
      // message/Retry) starts a successor, whose first turn claims it. A manual
      // Pause's input waits as the receipt of a message the paused agent
      // refused: the Resume sends it once (resumeDeferredExecutionReceipts).
      payload: withQueuedCommentIdsInWakePayload({ issueId: issue.id, _paperclipWakeContext: context,
        // savedAtPauseStop keeps the Resume's claim on it when a later admission rewrites the wait's reason.
        ...(pauseStopped ? { executionWait: deferredWorkIntentWait("agent.not_invokable",
          "Agent is not invokable in its current state. Your message is saved.", { status: "paused", reason: "paused", savedAtPauseStop: true }) }
          : { preDispatchInputOnly: true }),
        preDispatchSourceRunId: scope.id }, ids),
      requestedByActorType: row.run.responsibleUserId ? "user" : "system", requestedByActorId: row.run.responsibleUserId,
      // A Pause's handback stands for the stopped run's own request, so it keeps that request's
      // place in dispatch order: a message sent while the run was starting still comes after it.
      ...(pauseStopped ? { requestedAt: wake?.requestedAt ?? row.run.createdAt } : {}),
      idempotencyKey: `continuous-unanswered:${scope.id}` });
    return true;
}
