import { createHash } from "node:crypto";
import { and, asc, desc, eq, inArray, isNotNull, isNull, lt, ne, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions, nativeRunResults, runIdentityContexts, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { piModelRefusedBeforeTurn } from "./failed-before-provider-turn.js";
import { hasNativeExecutionStartEvidence } from "./native-restart-recovery.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { currentConversationCommentCondition } from "../agent-conversations.js";
import { acceptedFirstTurnCommentIdsSql, deliveredQueuedCommentIds, readAndCitedCommentSql, RUN_END_CLOCK_DIFFERENCE, steeredInputDeliveryRecords } from "../queued-comment-delivery.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { savedInputFollowsStops } from "../saved-receipt-authority.js";
import { standingPersonBlock } from "./person-block.fork.js";
import { hasNativePreDispatchFailureRecord } from "../heartbeat/run-failure-cause.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { lockQueuedStopWakes } from "../person-stop-before-turn.js";
import { preparedStatement, supportsPreparedStatements } from "../prepared-statements.js";
import { effectivePersonStopPresses } from "./native-person-stop-delivery.js";
import { isManualOnlyPauseStop } from "../governance-pause-stop.js";
import { directHumanCommentCondition } from "../issue-participation.js";
import { steeredReplyCoversSql } from "../steered-reply-coverage.js";
import { findHeartbeatRunCompletionComment, resolveHeartbeatRunResponse } from "../heartbeat-run-summary.js";
import { readBoundBoardFinal } from "./native-board-response-wait.js";
import { deferredWorkIntentWait } from "../work-intent-outbox.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";
import { holdsSavedInput } from "../../lib/queued-comment-context.js";
import { leftOutOfOpening, separatePersons, turnBegan } from "./saved-input.fork.js";
import { runOfTaskSql } from "../recovery/task-runs.fork.js";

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

/** Settle passive receipts on delivery proof, independently of the run outcome. Whether there were any that a run of the task can have taken. */
async function settlePassiveInput(tx: Pick<Db, "select" | "selectDistinctOn" | "update">,
  issue: typeof issues.$inferSelect, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "responsibleUserId">
    & { contextSnapshot: { conversationSessionGeneration?: unknown } | null }): Promise<boolean> {
  const person = issue.conversationUserId ?? run.responsibleUserId;
  if (issue.assigneeAgentId !== run.agentId || issue.executionRunId && issue.executionRunId !== run.id ||
      issue.conversationAgentId && (issue.conversationAgentId !== run.agentId ||
        run.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration)) return false;
  const wakes = await pendingParkedReceipts(tx, issue, run).for("update");
  const ids = [...new Set(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))].filter(isUuidLike);
  if (!ids.length) return false;
  // Fork: a run that ended before a message was written cannot have taken it, but its end is another server's clock. This
  // finds the task's runs that ended since two hours before the oldest of these messages, by their columns alone. The two
  // reads below open only those runs' saved contexts, often megabytes each, while the task's row is locked. A run with no
  // task in its columns stays in: only its saved context can say. The ids go on as one array: a busy agent ends more runs
  // while a message stays parked than PostgreSQL takes parameters.
  const ended = (await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
    or(eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.issueId, issue.id),
      and(isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.issueId))),
    sql`${heartbeatRuns.finishedAt} >= (select min(parked.created_at) from ${issueComments} parked
      where parked.company_id = ${run.companyId} and parked.issue_id = ${issue.id} and ${inArray(sql`parked.id`, ids)}) - ${RUN_END_CLOCK_DIFFERENCE}`,
  ))).map(row => row.id);
  if (!ended.length) return false;
  // Requested opening IDs, an unaccepted seal, and an uncited history read
  // do not prove delivery. A later Stop does not revoke an accepted seal,
  // whether its own release or a later run's release settles the receipt.
  const delivered = person ? await tx.selectDistinctOn([issueComments.id], { id: issueComments.id, runId: heartbeatRuns.id })
    .from(heartbeatRuns).innerJoin(issueComments, and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, ids),
      eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
      sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
    )).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), isNotNull(heartbeatRuns.finishedAt),
      // Fork: see above, for each message by its own time.
      sql`${heartbeatRuns.id} = any(${sql.param(ended)}::uuid[])`, sql`${heartbeatRuns.finishedAt} >= ${issueComments.createdAt} - ${RUN_END_CLOCK_DIFFERENCE}`,
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issue.id}`,
      issue.conversationAgentId ? sql`${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' = to_jsonb(${issue.conversationSessionGeneration}::integer)` : undefined,
      sql`(${heartbeatRuns.contextSnapshot}->>'antigravitySwarmCommentId' is null or
        ${heartbeatRuns.contextSnapshot}->>'antigravitySwarmCommentId' = ${issueComments.id}::text)`,
      or(
        and(eq(issueComments.authorUserId, person), eq(heartbeatRuns.responsibleUserId, person),
          sql`((${acceptedFirstTurnCommentIdsSql(heartbeatRuns)}) ? ${issueComments.id}::text
            or ${readAndCitedCommentSql(heartbeatRuns)})`),
        // Fork: a colleague's Retry can finish before the automatic steer. Settle its actual objective
        // before releasing the other writer's input, not a message merely quoted in the task history.
        !issue.conversationAgentId && issue.originKind !== "chat_channel" ? and(
          eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "succeeded"), ne(issueComments.authorUserId, person),
          sql`${heartbeatRuns.contextSnapshot}#>>'{executionContinuation,objectiveSource,kind}' = 'comment'`,
          sql`${heartbeatRuns.contextSnapshot}#>>'{executionContinuation,objectiveSource,id}' = ${issueComments.id}::text`,
          sql`${heartbeatRuns.runnerProfileJson}->'nativeDeliveredContinuationMessages'->>(${issueComments.id}::text) =
            to_char(${issueComments.updatedAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')`,
        ) : undefined,
      ),
    )).orderBy(issueComments.id, heartbeatRuns.id) : [];
  const owners = new Map(delivered.map(row => [row.id, row.runId]));
  const steered = await steeredInputDeliveryRecords(tx, { companyId: run.companyId, issueId: issue.id,
    agentId: run.agentId, commentIds: ids, commentCondition: currentConversationCommentCondition(),
    runIds: ended, // Fork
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
  return true;
}

/** Fork: a chat has one person, and an outside chat has its own Retry. On any other task a saved message waits for its author's own turn. */
const givesOwnTurns = (issue: Pick<typeof issues.$inferSelect, "conversationAgentId" | "originKind">) => !issue.conversationAgentId && issue.originKind !== "chat_channel";

/**
 * Fork: a message whose start failed waits for new input, and only a turn of its own person takes it. After a turn that ended by itself,
 * whoever it worked for and whatever began it, nothing else would ever send what is still saved. So the oldest saved request of each person
 * becomes an ordinary waiting one, which this very release sends as that person's own. It opens his turn, together with all else he has saved
 * (takeParkedInputIntoOpening). A Stop or a person's Blocked since then holds it back, and a pause holds it like any waiting message.
 * This cannot go on without end. That turn uses the request up: only what its opening has no room for is saved again, and there is always room
 * for the oldest message. If its start fails it waits as before: only another turn that begins and ends by itself sends it once more.
 */
async function sendSavedInput(tx: Db, issue: typeof issues.$inferSelect, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "createdAt">, status: string) {
  if (!givesOwnTurns(issue) || issue.assigneeAgentId !== run.agentId || issue.status === "cancelled" || issue.status === "backlog") return;
  const blocked = await standingPersonBlock(tx, issue);
  const wakes = (await tx.select().from(agentWakeupRequests).where(savedInputCondition(issue, run)).orderBy(asc(agentWakeupRequests.id)).for("update"))
    .filter(wake => wake.requestedByActorType === "user" && wake.requestedByActorId);
  const ids = [...new Set(wakes.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))].filter(isUuidLike);
  if (!ids.length || !await endedByItself(tx, run, status)) return;
  const delivered = await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId: issue.id, agentId: run.agentId, commentIds: ids });
  const owed = (await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id),
    inArray(issueComments.id, ids), isNull(issueComments.deletedAt))).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id).filter(id => !delivered.has(id));
  // A request with nothing left to say goes as well: the release closes it.
  const place = (wake: typeof wakes[number]) => Math.min(...queuedCommentIdsFromWakePayload(wake.payload).map(id => owed.indexOf(id)).filter(at => at >= 0));
  const sent = new Set(wakes.filter(wake => wake.payload?.preDispatchInputOnly !== true && Number.isFinite(place(wake))).map(wake => wake.requestedByActorId));
  for (const wake of wakes.filter(wake => wake.payload?.preDispatchInputOnly === true).sort((a, b) => place(a) - place(b) || 0)) {
    if (sent.has(wake.requestedByActorId) || blocked && blocked > wake.requestedAt) continue;
    const sourceRunId = String(wake.payload?.preDispatchSourceRunId);
    const [earlier] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.id, sourceRunId), lt(heartbeatRuns.createdAt, run.createdAt)));
    // A Stop since then holds this message back, too.
    if (!earlier || !await savedInputFollowsStops(tx, issue, run.agentId, wake.requestedAt, sourceRunId)) continue;
    await tx.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} - 'preDispatchInputOnly'`, updatedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id)));
    if (Number.isFinite(place(wake))) sent.add(wake.requestedByActorId);
  }
}

/** Whether a turn of this run began and nobody stopped it. A run that failed before its turn is no such turn. */
async function endedByItself(tx: Pick<Db, "select">, run: { id: string; companyId: string }, status: string): Promise<boolean> {
  return status === "succeeded" || ["failed", "timed_out", "interrupted"].includes(status) && await turnBegan(tx, run);
}

/** Fork: whether the server had planned this try of a start that failed before its turn, and somebody's comment took its place before it began. */
async function supersededBeforeItBegan(tx: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "status" | "errorCode" | "startedAt" | "retryOfRunId">) {
  return run.status === "cancelled" && run.errorCode === "scheduled_retry_superseded" && !run.startedAt && run.retryOfRunId !== null
    && !await turnBegan(tx, { id: run.retryOfRunId, companyId: run.companyId });
}

/** Fork: what this run brought itself and its opening had no room for, or all it brought when it never began because a comment took its place. No
 * request holds it any more, and no turn had it. It is saved again, once for each run, whatever became of the run. It counts as saved since the run was made, so a Stop or a person's Blocked during the run holds it.
 * Whether anything was. */
async function saveLeftOutAgain(tx: Db, issue: typeof issues.$inferSelect, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "createdAt" | "resultJson"
  | "status" | "errorCode" | "startedAt" | "retryOfRunId"> & { contextSnapshot: Record<string, unknown> | null }, pi: boolean): Promise<boolean> {
  if (!givesOwnTurns(issue) || issue.assigneeAgentId !== run.agentId) return false;
  const left = (pi && await supersededBeforeItBegan(tx, run) ? queuedCommentIdsFromRunContext(run.contextSnapshot) : leftOutOfOpening(run)).filter(isUuidLike);
  if (!left.length) return false;
  const [failed] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
    eq(heartbeatRuns.status, "failed"), lt(heartbeatRuns.createdAt, run.createdAt), runOfTaskSql(run.companyId, issue.id))).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  // The key belongs to the start that failed, and the run in it makes this the only time.
  const key = `continuous-unanswered:${failed?.id ?? run.id}:${run.id}`;
  if ((await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.idempotencyKey, key))).limit(1)).length) return false;
  const owned = await ownedElsewhere(tx, issue.id, run), returned = parseObject(run.resultJson?.personStop).returned;
  const delivered = await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId: issue.id, agentId: run.agentId, commentIds: left });
  const rest = (await tx.select({ id: issueComments.id, author: issueComments.authorUserId }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
    eq(issueComments.issueId, issue.id), inArray(issueComments.id, left), isNotNull(issueComments.authorUserId), isNull(issueComments.deletedAt)))
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id)))
    .filter(({ id }) => !owned.has(id) && !delivered.has(id) && !(Array.isArray(returned) && returned.includes(id)));
  if (!rest.length) return false;
  await saveInput(tx, { ...run, issueId: issue.id }, rest[0]!.author, rest.map(({ id }) => id), { key, sourceRunId: failed?.id ?? run.id, requestedAt: run.createdAt,
    // Without a failed start to wait for it goes with this release, like any waiting message.
    marks: failed ? { preDispatchInputOnly: true } : {} });
  return true;
}

/** Saves these messages of one person as a request that waits on the task. */
async function saveInput(tx: Pick<Db, "insert">, task: { companyId: string; agentId: string; issueId: string }, author: string | null, ids: string[],
  { key, sourceRunId, marks, requestedAt, context }: { key: string; sourceRunId: string; marks: Record<string, unknown>; requestedAt?: Date | SQL; context?: Record<string, unknown> }) {
  await tx.insert(agentWakeupRequests).values({ companyId: task.companyId, agentId: task.agentId,
    source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
    payload: withQueuedCommentIdsInWakePayload({ issueId: task.issueId, _paperclipWakeContext: withQueuedCommentIdsInRunContext({ issueId: task.issueId, source: "issue.comment",
      wakeReason: "issue_commented", forceFreshSession: false, ...context }, ids), ...marks, preDispatchSourceRunId: sourceRunId }, ids),
    requestedByActorType: author ? "user" : "system", requestedByActorId: author, ...(requestedAt ? { requestedAt } : {}), idempotencyKey: key });
}

/** What another run of the task that is still to come or at work has, or a request that waits. */
async function ownedElsewhere(tx: Pick<Db, "select">, issueId: string, run: { id: string; companyId: string; agentId: string }, statuses = ["deferred_issue_execution"]): Promise<Set<string>> {
  const owners = await tx.select({ context: heartbeatRuns.contextSnapshot, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      ne(heartbeatRuns.id, run.id), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
        ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`));
  const owned = new Set(owners.flatMap(owner => [
    ...queuedCommentIdsFromRunContext(owner.context),
    ...(typeof owner.context?.wakeCommentId === "string" ? [owner.context.wakeCommentId] : []),
    ...(Array.isArray(parseObject(parseObject(owner.context).firstTurnQueuedInput).commentIds)
      ? parseObject(parseObject(owner.context).firstTurnQueuedInput).commentIds as string[] : []),
    ...Object.keys(parseObject(parseObject(owner.result).queuedSteeringAcknowledgements)),
  ]));
  const pending = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId), inArray(agentWakeupRequests.status, statuses),
    isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  for (const wake of pending) for (const id of queuedCommentIdsFromWakePayload(wake.payload)) owned.add(id);
  return owned;
}

// Recovery must recognize the same receipts the next opening can take. An
// intervening failed opening does not transfer an older receipt to its run.
export function pendingParkedInputCondition(
  issue: Pick<typeof issues.$inferSelect, "id" | "conversationAgentId" | "conversationSessionGeneration">,
  run: { companyId: string; agentId: string },
) {
  return and(savedInputCondition(issue, run), sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`)!;
}

/** Fork: the same, and also one that a release has sent on its way and that still waits. */
function savedInputCondition(
  issue: Pick<typeof issues.$inferSelect, "id" | "conversationAgentId" | "conversationSessionGeneration">,
  run: { companyId: string; agentId: string },
) {
  return and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    // Fork: a run that carried several persons' messages leaves one request for each, and the key of the others goes on after the run's id. What a
    // refused run handed back has rules of its own.
    sql`starts_with(${agentWakeupRequests.idempotencyKey}, 'continuous-unanswered:' || (${agentWakeupRequests.payload}->>'preDispatchSourceRunId'))`,
    sql`${agentWakeupRequests.payload}->'handedBackInput' is null`,
    issue.conversationAgentId ? sql`${agentWakeupRequests.payload}#>'{_paperclipWakeContext,conversationSessionGeneration}' = to_jsonb(${issue.conversationSessionGeneration}::integer)` : undefined,
    sql`exists (select 1 from ${heartbeatRuns} source_run
      where source_run.id::text = ${agentWakeupRequests.payload}->>'preDispatchSourceRunId'
        and source_run.company_id = ${run.companyId} and source_run.agent_id = ${run.agentId}
        and source_run.status = 'failed'
        and coalesce(source_run.native_issue_id::text, source_run.issue_id::text, source_run.context_snapshot->>'issueId') = ${issue.id})`,
  )!;
}

function pendingParkedReceipts(tx: Pick<Db, "select">, issue: typeof issues.$inferSelect, run: { companyId: string; agentId: string }) {
  return tx.select().from(agentWakeupRequests).where(pendingParkedInputCondition(issue, run)).orderBy(asc(agentWakeupRequests.id));
}

/** Fork: the answer to a card begins a turn for the person in whose turn the card was asked (run-identity.ts). The run knows that only after its
 * opening is built: until then it is the task owner's. */
async function cardWasAskedFor(tx: Pick<Db, "select">, companyId: string, interactionId: unknown): Promise<string | null> {
  if (typeof interactionId !== "string" || !isUuidLike(interactionId)) return null;
  const [asked] = await tx.select({ person: runIdentityContexts.responsibleUserId }).from(issueThreadInteractions).innerJoin(runIdentityContexts, and(
    eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.id, issueThreadInteractions.sourceIdentityContextId)))
    .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.id, interactionId)));
  return asked?.person ?? null;
}

export async function takeParkedInputIntoOpening(tx: Pick<Db, "select" | "selectDistinctOn" | "update">, issue: typeof issues.$inferSelect,
  run: typeof heartbeatRuns.$inferSelect, context: Record<string, unknown>): Promise<Record<string, unknown> | null> {
  const person = issue.conversationUserId ?? run.responsibleUserId;
  if (!person || run.responsibleUserId !== person || issue.assigneeAgentId !== run.agentId || issue.executionRunId !== run.id ||
      ["done", "cancelled"].includes(issue.status) ||
      issue.conversationAgentId && (issue.conversationAgentId !== run.agentId ||
        context.conversationSessionGeneration != null && context.conversationSessionGeneration !== issue.conversationSessionGeneration)) return null;
  await settlePassiveInput(tx, issue, { ...run, contextSnapshot: context });
  const onTask = givesOwnTurns(issue);
  if (onTask && (await cardWasAskedFor(tx, run.companyId, context.interactionId) ?? person) !== person) return null;
  // Fork: whatever begins this person's turn, it opens with all he has saved. A request that is on its way already comes along.
  if (onTask) await tx.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || '{"preDispatchInputOnly":true}'::jsonb`, updatedAt: new Date() })
    .where(and(savedInputCondition(issue, run), eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, person)));
  const brought = onTask ? (await tx.select({ payload: agentWakeupRequests.payload, idempotencyKey: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id)))).filter(holdsSavedInput) : [];
  const receipts = [...new Set((await pendingParkedReceipts(tx, issue, run)).flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))];
  // Fork: a turn that went well can have had a task's message in its history. Such a request can still lie here from an older server.
  // A turn that left it out of its opening is no such turn.
  const delivered = issue.conversationAgentId ? new Set<string>() : await deliveredQueuedCommentIds(tx, { companyId: run.companyId, issueId: issue.id,
    agentId: run.agentId, commentIds: receipts.filter(isUuidLike) });
  const parked = receipts.filter(id => !delivered.has(id))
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
  if (!parked.length && !brought.length) return copiedAdditions ? ownInputOnly() : null;
  // Fork: on a task the person's own messages of this run stand in one line with the saved ones, oldest first.
  const inLine = (await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, onTask ? [...new Set([...parked, ...own.filter(isUuidLike)])] : parked),
    eq(issueComments.authorUserId, person), eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
    sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
  )).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  const taken = inLine.filter(id => parked.includes(id)), mine = inLine.filter(id => !parked.includes(id));
  if (!taken.length && !mine.some(id => brought.some(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(id)))) return copiedAdditions ? ownInputOnly() : null;
  let place = 0;
  const ids = [...new Set([...taken, ...own])].map(id => inLine.includes(id) ? inLine[place++]! : id);
  return { ...withQueuedCommentIdsInRunContext(context, ids), carriedQuestionCommentIds: [...new Set([...taken, ...carried])],
    parkedInputTaken: { runId: run.id, commentIds: taken, ...(mine.length ? { own: mine } : {}),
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

/** The controller cancelling a run may release it before its owner records presentation.
 * Under the run lock, ask the same resolver whether the stopped turn's final is already
 * on the task. Never publish a reply or a presentation decision from the handback. */
async function presentationAtStop(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const recorded = sql`stopped.result_json->'presentationDecision'`;
  const turnId = parseObject(parseObject(run.resultJson?.personStop).interrupt).turnId;
  if (run.resultJson?.presentationDecision || !run.nativeSessionId || typeof turnId !== "string") return recorded;
  const { companyId, agentId, id: runId } = run;
  const finalAgentMessage = await readBoundBoardFinal(tx, { companyId, agentId, issueId, runId }, run.nativeSessionId, turnId);
  if (!finalAgentMessage?.sourceEventId) return recorded;
  const runComments = await tx.select({ id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation,
    clientRequestId: issueComments.clientRequestId }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId))).orderBy(desc(issueComments.createdAt), desc(issueComments.id));
  const existingComment = findHeartbeatRunCompletionComment(runComments, run.resultJson, finalAgentMessage.replyKey);
  const { decision } = resolveHeartbeatRunResponse({ nativeFinalAnswer: true, resultJson: run.resultJson,
    existingComment, runComments, finalAgentMessage });
  return decision.chosenSource === "existing_issue_comment" && decision.sourceEventId === finalAgentMessage.sourceEventId
    ? sql`${JSON.stringify(decision)}::jsonb` : recorded;
}

/** Follow the resolver's exact final, not the Stop (a local Stop has no turn id).
 * An acknowledgement alone does not show the provider read the input before posting. */
function reusedFinalCoversInput(presentation: SQL) {
  const id = sql`${issueComments.id}::text`;
  const opening = sql`stopped.context_snapshot->>'wakeCommentId' = ${id}`;
  const ack = sql`stopped.result_json->'queuedSteeringAcknowledgements'->(${id})`;
  return sql`exists (select 1 from lateral (
    select e.seq, e.payload#>>'{prpEvent,turnId}' turn_id, e.payload#>'{prpEvent,payload,answers}' answers
    from heartbeat_run_events e where e.company_id = stopped.company_id and e.run_id = stopped.id
      and e.agent_id = stopped.agent_id and e.event_type = 'item.completed'
      and e.payload#>>'{prpEvent,payload,kind}' = 'agentMessage' and e.payload#>>'{prpEvent,payload,channel}' = 'final'
      and e.source_event_id = ${presentation}->>'sourceEventId'
      and e.payload#>>'{prpEvent,sourceEventId}' = e.source_event_id
      and coalesce(e.payload#>>'{prpEvent,itemId}', '') not like '%:stopped'
      and btrim(e.payload#>>'{prpEvent,payload,text}') !~ 'Stopped[.]$'
  ) final where nullif(final.turn_id, '') is not null
    and (case when final.answers is null or final.answers = '[]'::jsonb then
      ${opening} and not exists (select 1 from jsonb_each(stopped.result_json->'queuedSteeringAcknowledgements') a
        where a.value->>'status' = 'acknowledged')
    else jsonb_typeof(final.answers) = 'array' and final.answers ? ${id} and (${opening} or (
      ${ack}->>'status' = 'acknowledged' and ${ack}->>'turnId' = final.turn_id
      and reply.created_at > (${ack}->>'acknowledgedAt')::timestamptz
      and exists (select 1 from heartbeat_run_events en where en.company_id = stopped.company_id and en.run_id = stopped.id
        and en.event_type = 'item.started' and en.seq < final.seq and en.created_at < reply.created_at
        and en.agent_id = stopped.agent_id and en.payload#>>'{prpEvent,turnId}' = final.turn_id
        and en.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
        and en.payload#>>'{prpEvent,itemId}' = final.turn_id || ':input:' || ${id}))) end))`;
}

/** A cancellation can follow publication. The opening's own published answer, or a final
 * attributed to a steer, still counts. A Stop marker and a progress note do not. */
async function unansweredAtStop(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const presentation = await presentationAtStop(tx, run, issueId);
  const id = sql`${issueComments.id}::text`;
  const cutoffs = effectivePersonStopPresses(run).filter(press => press.userId).map(press => ({
    user_id: press.userId, pressed_at: Number.isFinite(Date.parse(press.pressedAt)) ? press.pressedAt : null,
  }));
  const covered = steeredReplyCoversSql({ companyId: sql`${run.companyId}::uuid`, issueId: sql`${issueId}::uuid`,
    runId: sql`${run.id}::uuid`, agentId: sql`${run.agentId}::uuid`, commentId: id,
    ackAt: sql`(stopped.result_json->'queuedSteeringAcknowledgements'->(${id})->>'acknowledgedAt')::timestamptz` });
  return sql`not exists (select 1 from jsonb_to_recordset(${JSON.stringify(cutoffs)}::jsonb) press(user_id text, pressed_at timestamptz)
    where press.user_id = ${issueComments.authorUserId} and (press.pressed_at is null or ${issueComments.createdAt} <= press.pressed_at))
    and not exists (select 1 from heartbeat_runs stopped where stopped.company_id = ${run.companyId} and stopped.id = ${run.id}
    and (${covered} or exists (select 1 from issue_comments reply where reply.company_id = stopped.company_id and reply.issue_id = ${issueId}
        and reply.created_by_run_id = stopped.id and reply.author_agent_id = stopped.agent_id and reply.deleted_at is null
        and reply.id::text = ${presentation}->>'commentId' and reply.author_type = 'agent'
        -- Explicit reply receipts have already retired exactly the ids they named below.
        -- Reusing that comment cannot also credit a different opening.
        and not exists (select 1 from jsonb_each(case when jsonb_typeof(stopped.result_json->'continuousReplies') = 'object'
          then stopped.result_json->'continuousReplies' else '{}'::jsonb end) receipt
          where receipt.value->>'commentId' = reply.id::text and jsonb_typeof(receipt.value->'questionCommentIds') = 'array'
            and receipt.value->'questionCommentIds' <> '[]'::jsonb)
        and not exists (select 1 from jsonb_each(case when jsonb_typeof(stopped.result_json->'semanticToolReceipts') = 'object'
          then stopped.result_json->'semanticToolReceipts' else '{}'::jsonb end) receipt
          where receipt.value->>'operationId' = 'report_progress' and receipt.value#>>'{result,commentId}' = reply.id::text)
        and btrim(reply.body) <> '' and btrim(reply.body) !~ 'Stopped[.]$'
        and case ${presentation}->>'chosenSource'
          when 'existing_issue_comment' then ${reusedFinalCoversInput(presentation)}
          when 'final_agent_message' then stopped.context_snapshot->>'wakeCommentId' = ${id}
            and not exists (select 1 from heartbeat_run_events final where final.company_id = stopped.company_id and final.run_id = stopped.id
              and final.source_event_id = stopped.result_json#>>'{presentationDecision,sourceEventId}' and final.event_type = 'item.completed'
              and jsonb_typeof(final.payload#>'{prpEvent,payload,answers}') = 'array'
              and final.payload#>'{prpEvent,payload,answers}' <> '[]'::jsonb and not (final.payload#>'{prpEvent,payload,answers}' ? ${id}))
          else false end)))`;
}

function preDispatchSourceQuery(db: Db, scope: Record<"id" | "companyId", string | ReturnType<typeof sql.placeholder>>) {
  return db.select({ issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text,
    ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)));
}

const preDispatchSourceStatement = preparedStatement((db: Db) =>
  preDispatchSourceQuery(db, { id: sql.placeholder("id"), companyId: sql.placeholder("companyId") })
    .prepare("native_predispatch_source_issue"),
);

function mayHaveFailedBeforeDispatch(run: Pick<typeof heartbeatRuns.$inferSelect, "runtimeMode" | "errorCode" | "resultJson">) {
  const recovery = parseObject(run.resultJson?.executionRecovery);
  return recovery.providerWorkStarted !== true && (recovery.providerWorkStarted === false ||
    hasNativePreDispatchFailureRecord(run.resultJson) ||
    run.runtimeMode === "native" && REMOTE_PROVIDER_PRE_LAUNCH_FAILURES.has(run.errorCode ?? ""));
}

/** Issue-release hook: settle proved Pi input, park input from a failed start, or save
 * a manual Pause's unanswered input for Resume. */
export async function requeueNativePreDispatchInput(db: Db, scope: { id: string; companyId: string }) {
  const [source] = supportsPreparedStatements(db)
    ? await preDispatchSourceStatement(db).execute(scope)
    : await preDispatchSourceQuery(db, scope);
  if (!source?.issueId) return;
  await db.transaction(async tx => {
    // Serialize issue ownership without blocking a run event writer's FK KEY SHARE.
    const [issue] = await tx.select().from(issues).where(and(eq(issues.id, source.issueId!),
      eq(issues.companyId, scope.companyId))).for("no key update");
    if (!issue) return;
    // Keep the task lock across this check: another handback must take it too.
    // Don't decide Stop/Pause from an unlocked run. Only rule out a finished
    // non-cancellation with neither bootstrap evidence nor passive input.
    if (crossProcessWorkEnabled()) {
      const [owner] = await tx.select({
        agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
        runtimeMode: heartbeatRuns.runtimeMode, errorCode: heartbeatRuns.errorCode,
        resultJson: sql<Record<string, unknown>>`jsonb_build_object(
          'executionRecovery', ${heartbeatRuns.resultJson}->'executionRecovery',
          'nativePreDispatchFailure', ${heartbeatRuns.resultJson}->'nativePreDispatchFailure')`,
        leftOut: sql<boolean>`${heartbeatRuns.contextSnapshot}#>'{parkedInputOpening,leftOut,0}' is not null`,
      }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)));
      if (!owner) return;
      if (owner.finishedAt && (["succeeded", "interrupted", "timed_out"].includes(owner.status) ||
          // Fork: a refused model is judged on the whole row below, by the Runner's own journal.
          owner.status === "failed" && owner.errorCode !== "native_provider_model_rejected" && !mayHaveFailedBeforeDispatch(owner))) {
        const [pending] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
          .where(pendingParkedInputCondition(issue, { companyId: scope.companyId, agentId: owner.agentId })).limit(1);
        if (!pending && !owner.leftOut) return;
      }
      // With routed Stops, the task's queued wakes come before the run (THE RULE's order).
      await lockQueuedStopWakes(tx, { companyId: scope.companyId, agentId: owner.agentId, issueId: issue.id });
    }
    // Most ended runs owe nothing here, so lock the run with the few columns that
    // decide it and read the whole row, under the same lock, only for a failed or cancelled one.
    const [locked] = await tx.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt, run: {
      id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      responsibleUserId: heartbeatRuns.responsibleUserId, createdAt: heartbeatRuns.createdAt,
      status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, startedAt: heartbeatRuns.startedAt, retryOfRunId: heartbeatRuns.retryOfRunId,
      contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["conversationSessionGeneration", "parkedInputTaken", "parkedInputOpening", "wakeCommentIds"]),
      resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["personStop"]),
    }, config: agents.adapterConfig }).from(heartbeatRuns)
      .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, scope.companyId)))
      .where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)))
      .for("update", { of: heartbeatRuns });
    if (!locked) return;
    // Fork: what the opening of a crashed start's successor left out is owed on every provider.
    const pi = locked.config.provider === "pi_rpc", again = locked.finishedAt !== null && await saveLeftOutAgain(tx as unknown as Db, issue, locked.run, pi);
    if (!pi && !again) return;
    if (locked.finishedAt && await settlePassiveInput(tx, issue, locked.run) || again) {
      await sendSavedInput(tx as unknown as Db, issue, locked.run, locked.status);
      if (givesOwnTurns(issue)) await separatePersons(tx, { companyId: scope.companyId, issueId: issue.id, agentId: locked.run.agentId });
    }
    if (!pi) return;
    // A pause stop is a cancelled run (isGovernancePauseStop), so no other status reaches the checks below.
    if (locked.status !== "failed" && locked.status !== "cancelled") return;
    const [row] = await tx.select({ run: heartbeatRuns }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, scope.id), eq(heartbeatRuns.companyId, scope.companyId)));
    if (!row) return;
    const result = parseObject(row.run.resultJson);
    const stop = parseObject(result.personStop);
    // A manual Pause may already have cancelled a turn while its owner's Stop was settling.
    // The Stop belongs to its author, not to the other people whose input this run carried.
    const stopper = isManualOnlyPauseStop(row.run) && row.run.runtimeMode === "native" && row.run.finishedAt &&
      typeof stop.requestedAt === "string" && typeof stop.userId === "string" && stop.userId.trim() &&
      !result.treeHoldTurnStop && !result.cancelledByActorType && !issue.hiddenAt && issue.originKind !== "chat_channel"
      ? stop.userId : null;
    const pauseStopped = !!stopper || (row.run.status === "cancelled" && await manualPauseStoppedBeforeProviderWork(tx, row.run));
    if (row.run.status !== "failed" && !pauseStopped) return;
    const contextSnapshot = parseObject(row.run.contextSnapshot);
    // Bootstrap failure is unconsumed input, not a failed delivery. Keep the
    // stock execution-evidence fence: a setup error label alone proves nothing.
    const inheritedProcess = typeof row.run.runnerProfileJson?.inheritedProcessIdentityRunId === "string";
    // A native run whose remote provider pack could not be verified, prepared or matched fails after its executor
    // claimed it, so it carries no pre-dispatch record (run-completion writes one only for unclaimed runs). These
    // checks run on the worker before any runner is launched, and the canonical proof below still holds: the executor
    // records native.process_start_requested before any backend may spawn a runner, and runner events carry a source
    // event ID. Its person input was never sent, so it is parked like a failed start's. Without this, a newer
    // message's run became the task's new execution path, the failed run's hold resolved as restored, and the failed
    // message was never answered or offered Retry.
    // Fork: the Runner started but its own journal proves the model was
    // rejected before the person's input was sent. Use the same one-shot receipt.
    const preDispatch = pauseStopped || piModelRefusedBeforeTurn(row.run) || mayHaveFailedBeforeDispatch(row.run) &&
      !row.run.sessionIdAfter && (inheritedProcess || !row.run.processPid && !row.run.processGroupId && !row.run.processStartedAt) &&
      !(await hasNativeExecutionStartEvidence(tx, row.run)) &&
      !(await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
        eq(nativeRunResults.companyId, scope.companyId), eq(nativeRunResults.runId, scope.id))).limit(1)).length;
    // A run the Pause stopped while still queued never reached preparation, which records its chat session
    // generation. It belongs to the chat's current session unless a new one began after the run was created.
    const generation = contextSnapshot.conversationSessionGeneration
      ?? (pauseStopped && !row.run.startedAt && !await chatSessionBeganAfter(tx, issue, row.run.createdAt)
        ? issue.conversationSessionGeneration : undefined);
    if (!preDispatch || issue.assigneeAgentId !== row.run.agentId || ["done", "cancelled"].includes(issue.status) ||
        issue.conversationAgentId && (issue.conversationAgentId !== row.run.agentId ||
        generation !== issue.conversationSessionGeneration)) return;
    // A person's own stopped input never restarts. Only the manual Pause collision can owe other authors.
    if (stop.requestedAt !== undefined && !stopper) return;
    // One handback per stopped run: its receipt's key is the record (this run's row lock serializes the check).
    if ((await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, scope.companyId),
      eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${scope.id}`))).limit(1)).length) return;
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
    const owned = await ownedElsewhere(tx, issue.id, row.run, stopper ? ["queued", "deferred_issue_execution"] : undefined);
    const delivered = await deliveredQueuedCommentIds(tx, { companyId: scope.companyId, issueId: issue.id,
      agentId: row.run.agentId, commentIds: ids });
    // Messages, not the system retry's requester, carry the person's authority.
    // Re-read authors/generation/boundary and chronology, never arbitrary IDs
    // copied into a run context. Stop-returned inputs were removed above.
    const person = issue.conversationUserId ?? row.run.responsibleUserId;
    if (!ids.length || (!person && !stopper)) return;
    // Fork: a start that failed on a task can have carried several persons' messages. Each of them has his saved, for a turn of his own.
    const others = !pauseStopped && givesOwnTurns(issue);
    const comments = await tx.select({ id: issueComments.id, author: issueComments.authorUserId,
      created: sql<string>`${issueComments.createdAt}::text` }).from(issueComments).where(and(
      eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, issue.id), inArray(issueComments.id, ids),
      stopper ? and(sql`nullif(trim(${issueComments.authorUserId}), '') is not null`, directHumanCommentCondition(), isNull(issueComments.sourceTrust),
        issue.conversationUserId ? eq(issueComments.authorUserId, issue.conversationUserId) : undefined,
        await unansweredAtStop(tx as unknown as Db, row.run, issue.id)) : or(eq(issueComments.authorUserId, person!),
        others ? and(sql`nullif(trim(${issueComments.authorUserId}), '') is not null`, directHumanCommentCondition(), isNull(issueComments.sourceTrust)) : undefined),
      eq(issueComments.authorType, "user"), isNull(issueComments.authorAgentId),
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration),
      sql`btrim(${issueComments.body}) <> '/new'`, currentConversationCommentCondition(),
    )).orderBy(asc(issueComments.createdAt), asc(issueComments.id));
    const remaining = comments.filter(comment => !owned.has(comment.id) && !delivered.has(comment.id));
    if (!remaining.length) return;
    // One receipt per author, in a single transaction. The first keeps the run's replay key.
    const authors = stopper ? [...new Set(remaining.map(comment => comment.author))] : others
      ? [...new Set(remaining.map(comment => comment.author))].sort((a, b) => Number(b === person) - Number(a === person)) : [row.run.responsibleUserId];
    for (const [index, author] of authors.entries()) {
      const batch = remaining.filter(comment => !stopper && !others || comment.author === author);
      const input = batch.map(comment => comment.id);
      await saveInput(tx, { ...row.run, issueId: issue.id }, author, input, { key: `continuous-unanswered:${scope.id}${index ? `:${input[0]}` : ""}`, sourceRunId: scope.id,
        context: issue.conversationAgentId ? { conversationSessionGeneration: issue.conversationSessionGeneration } : {},
        // A failed start waits for a retry or new input. A manual Pause keeps its place in
        // dispatch order and its claim through later refusals; Resume sends it once.
        marks: pauseStopped ? { executionWait: deferredWorkIntentWait("agent.not_invokable",
          "Agent is not invokable in its current state. Your message is saved.", { status: "paused", reason: "paused", savedAtPauseStop: true }) }
          : { preDispatchInputOnly: true },
        // A shared run's wake time would tie every author and order them by random receipt id.
        ...(stopper ? { requestedAt: sql`${batch[0]!.created}::timestamptz` }
          : pauseStopped ? { requestedAt: wake?.requestedAt ?? row.run.createdAt } : {}) });
    }
    if (others) await separatePersons(tx, { companyId: scope.companyId, issueId: issue.id, agentId: row.run.agentId });
  });
}
