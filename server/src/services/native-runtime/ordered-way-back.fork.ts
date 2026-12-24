// Fork: a way back into a task's earlier conversation. When a start fell before its turn, the server can have begun a new conversation
// although the old one was saved and nothing had been done in it since. The fallen run keeps that decision for good, so every later start
// refuses the old conversation. An operator can order the way back. The order starts nothing and changes no run: it is an entry in the
// task's history. The next start of the task for the same person takes it up and carries the pin of last-saved-turn.fork.ts, so the road and
// every check that opens a save are the same. Without an order nothing changes. A Reset Sessions, a request for a new session or a turn that
// began after the order ends it.
import { and, desc, eq, gt, inArray, ne, or, sql } from "drizzle-orm";
import { activityLog, agentTaskSessions, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../../agent-run-cancellation.js";
import { logger } from "../../middleware/logger.js";
import { logActivity } from "../activity-log.js";
import { nativeSha256 } from "./canonical.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { LAST_SAVED_TURN_KEY, onlyAfterUnfinishedRun } from "./last-saved-turn-pin.fork.js";
import { bindLastSavedTurn } from "./last-saved-turn.fork.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";

export const WAY_BACK_ORDERED = "issue.conversation_way_back_ordered";
const ENDED = ["succeeded", "failed", "cancelled", "interrupted", "timed_out"], MOST_TRIES = 2;
/** What a person reads when somebody did ask for a new session (conversation-keep-rule.fork.ts). */
const ASKED_FOR_NEW = "a new session was asked for";

export type WayBackRefusal = "task_not_found" | "chat" | "agent_changed" | "a_run_is_working" | "run_not_found" | "not_a_finished_turn" | "no_current_save"
  | "worked_since" | "still_ending" | "new_conversation_was_asked_for" | "already_there" | "another_folder" | "account_not_proven" | "no_saved_session";
export const WAY_BACK_REFUSALS: Record<WayBackRefusal, string> = {
  task_not_found: "The task was not found.",
  chat: "This is a chat. The way back is only for tasks.",
  agent_changed: "The run belongs to another agent than the one that has the task now.",
  a_run_is_working: "A run is working on the task. Wait until it has ended.",
  run_not_found: "The run was not found on this task, or it is too long ago.",
  not_a_finished_turn: "The run did not end with a saved, finished turn of its own conversation.",
  no_current_save: "There is no current save of that conversation from this run.",
  worked_since: "A later run has worked in that conversation. Name the last run that finished a turn there.",
  still_ending: "A later start of that conversation is not settled yet, or its sandbox is not put away.",
  new_conversation_was_asked_for: "Somebody asked for a new session since that run.",
  already_there: "The task is in that conversation already.",
  another_folder: "The task works in another folder now than that conversation did.",
  account_not_proven: "The AI account of that conversation is not on its run's record.",
  no_saved_session: "The task has no saved session to go back from.",
};

type Scope = { companyId: string; issueId: string; agentId: string };
type Found = { goodRunId: string; sessionId: string; leftSessionId: string; leftRunId: string; digest: string; pointerId: string; accountIdentity: string | null;
  person: string | null; missingRunIds: string[]; answers: number };
const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** Whether the task can go back to exactly this run's conversation, by what is stored now. Nothing is guessed. */
export async function findWayBack(db: Db, scope: Scope & { goodRunId: string; /** The start that asks. */ currentRunId?: string }): Promise<Found | WayBackRefusal> {
  const { companyId, issueId, agentId, goodRunId, currentRunId } = scope;
  const [issue] = await db.select({ agentId: issues.assigneeAgentId, chat: issues.conversationAgentId, workspaceId: issues.executionWorkspaceId }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!issue) return "task_not_found";
  if (issue.chat) return "chat";
  if (issue.agentId !== agentId) return "agent_changed";
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, mode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind, session: heartbeatRuns.nativeSessionId,
    person: heartbeatRuns.responsibleUserId, createdAt: heartbeatRuns.createdAt, checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    workspaceId: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,binding,executionWorkspaceId}'`,
    account: sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}#>>'{aiConnection,sessionIdentity}', ${heartbeatRuns.contextSnapshot}#>>'{aiConnection,identity}')`,
    marked: sql<boolean>`coalesce(${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}, false)`,
    asked: sql<boolean>`coalesce(${heartbeatRuns.runnerProfileJson}#>>'{sessionContinuity,reason}', ${heartbeatRuns.resultJson}#>>'{configFreshness,session,personResetReason}', '') = ${ASKED_FOR_NEW}`,
    phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId, leaseOwner: nativeRunFinalizations.leaseOwner })
    .from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId)),
      currentRunId ? ne(heartbeatRuns.id, currentRunId) : undefined))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const at = runs.findIndex(run => run.id === goodRunId), good = runs[at];
  if (!good) return "run_not_found";
  // At the order nothing may work. A start that takes the order up is alone with the task already.
  if (runs.some(run => run.status === "running")) return "a_run_is_working";
  const saved = record(good.checkpoint), identity = record(saved.identity);
  if (good.mode !== "native" || good.driver !== "pi_rpc" || good.status !== "succeeded" || good.phase !== "committed" || !good.resultId || !good.session || good.marked
    || typeof saved.providerSessionId !== "string" || identity.runId !== good.id || identity.sessionId !== good.session || identity.companyId !== companyId
    || identity.agentId !== agentId || identity.issueId !== issueId) return "not_a_finished_turn";
  const [save] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, good.id), eq(nativeHarnessBackups.status, "current")));
  if (!save) return "no_current_save";
  const since = runs.slice(0, at), there = since.filter(run => run.session === good.session);
  if (since.some(run => run.asked)) return "new_conversation_was_asked_for";
  const [reset] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "agent"), eq(activityLog.entityId, agentId),
    eq(activityLog.action, "agent.runtime_session_reset"), gt(activityLog.createdAt, good.createdAt), sql`coalesce(${activityLog.details}->>'taskKey', ${issueId}) = ${issueId}`)).limit(1);
  if (reset) return "new_conversation_was_asked_for";
  if (there.some(run => run.resultId || run.status === "succeeded")) return "worked_since";
  if (there.length) {
    const ids = there.map(run => run.id);
    const [worked] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), inArray(heartbeatRunEvents.runId, ids),
      or(inArray(heartbeatRunEvents.eventType, NATIVE_SESSION_PROVIDER_EVENT_TYPES), sql`${heartbeatRunEvents.eventType} ~ '^(turn|item|tool)\\.'`))).limit(1);
    if (worked) return "worked_since";
    if (there.some(run => !ENDED.includes(run.status) || run.leaseOwner)) return "still_ending";
    const [open] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), inArray(environmentLeases.heartbeatRunId, ids),
      inArray(environmentLeases.status, ["active", "pending_cleanup"]))).limit(1);
    if (open) return "still_ending";
  }
  const [pointer] = await db.select({ id: agentTaskSessions.id, params: agentTaskSessions.sessionParamsJson }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
    eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, issueId)));
  if (!pointer) return "no_saved_session";
  // Nothing stands between: the next message goes on there anyway.
  if (!there.some(run => run.marked) && pointer.params?.sessionId === good.session) return "already_there";
  const last = since.find(run => run.mode === "native" && run.resultId);
  if (!good.workspaceId || issue.workspaceId && issue.workspaceId !== good.workspaceId || last && last.workspaceId !== good.workspaceId) return "another_folder";
  if (!good.account && (pointer.params?.paperclipAiCredentialIdentity != null || last?.account)) return "account_not_proven";
  return { goodRunId: good.id, sessionId: good.session, leftSessionId: String(pointer.params?.sessionId ?? ""), leftRunId: (last ?? since[0])?.id ?? good.id, digest: nativeSha256(saved), pointerId: pointer.id,
    accountIdentity: good.account, person: good.person, missingRunIds: since.map(run => run.id), answers: since.filter(run => run.resultId).length };
}

/** The order. It starts nothing: the task's next start takes it up. */
export async function orderWayBack(db: Db, input: { companyId: string; issueId: string; goodRunId: string; orderedBy: string }):
  Promise<{ ready: true; runId: string; from: string; to: string; forUserId: string | null } | { ready: false; reason: WayBackRefusal }> {
  const { companyId, issueId, goodRunId } = input;
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [issue] = await tx.select({ agentId: issues.assigneeAgentId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    if (!issue) return { ready: false, reason: "task_not_found" } as const;
    const found = issue.agentId ? await findWayBack(tx, { companyId, issueId, agentId: issue.agentId, goodRunId }) : "agent_changed";
    if (typeof found === "string") return { ready: false, reason: found } as const;
    const { sessionId: to, leftSessionId: from, digest, pointerId, person } = found;
    await logActivity(tx, { companyId, actorType: "user", actorId: input.orderedBy, action: WAY_BACK_ORDERED, entityType: "issue", entityId: issueId, agentId: issue.agentId,
      details: { goodRunId, fromConversation: from, toConversation: to, checkpointDigest: digest, taskSessionId: pointerId } });
    return { ready: true, runId: goodRunId, from, to, forUserId: person } as const;
  });
}

/** What a start takes up: the saved session of the earlier conversation in place of the task's present one. Null: there is no order that
 * holds, and the start goes on as ever. */
export async function takeUpWayBack(db: Db, input: Scope & { runId: string; person: string | null; context: Record<string, unknown>;
  taskSession: typeof agentTaskSessions.$inferSelect | null }): Promise<typeof agentTaskSessions.$inferSelect | null> {
  const { companyId, issueId, agentId, runId, context, taskSession } = input;
  if (!taskSession || taskSession.taskKey !== issueId || context.forceFreshSession === true && !onlyAfterUnfinishedRun(context)) return null;
  const [order] = await db.select({ at: activityLog.createdAt, by: activityLog.actorId, details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId), eq(activityLog.action, WAY_BACK_ORDERED),
    // Only a person orders it. Others write to the history too, for example a plugin.
    eq(activityLog.actorType, "user"))).orderBy(desc(activityLog.createdAt)).limit(1);
  const { goodRunId, checkpointDigest, taskSessionId } = record(order?.details);
  if (!order || typeof goodRunId !== "string" || !isUuidLike(goodRunId) || taskSessionId !== taskSession.id) return null;
  // A turn that began after the order has settled in which conversation the task goes on. So have two starts that fell on the way back.
  const later = await db.select({ back: sql<boolean>`${heartbeatRuns.runnerProfileJson}#>>'{${sql.raw(LAST_SAVED_TURN_KEY)},sandbox}' = 'ordered'`,
    turn: sql<boolean>`exists (select 1 from ${heartbeatRunEvents} begun where begun.company_id = heartbeat_runs.company_id and begun.run_id = heartbeat_runs.id and begun.event_type = 'turn.started')` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId), ne(heartbeatRuns.id, runId),
      gt(heartbeatRuns.startedAt, order.at))).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  if (later.some(run => run.turn) || later.filter(run => run.back).length >= MOST_TRIES) return null;
  const found = await findWayBack(db, { companyId, issueId, agentId, goodRunId, currentRunId: runId });
  const refused = typeof found === "string" ? found : found.digest !== checkpointDigest ? "not_a_finished_turn" : found.person !== input.person ? "another_person" : null;
  if (typeof found === "string" || refused) {
    logger.info({ runId, issueId, goodRunId, reason: refused }, "an ordered way back to an earlier conversation is not taken up by this start");
    return null;
  }
  if (!await bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: found.leftRunId }, { savedRunId: goodRunId, missingRunIds: found.missingRunIds, answers: found.answers, sandbox: "ordered" }, "store")) return null;
  delete context.forceFreshSession; delete context.preTurnRetrySession;
  const { paperclipAiCredentialIdentity: _left, ...params } = taskSession.sessionParamsJson ?? {};
  return { ...taskSession, lastRunId: goodRunId, sessionDisplayId: found.sessionId, sessionParamsJson: { ...params, sessionId: found.sessionId,
    ...(found.accountIdentity ? { paperclipAiCredentialIdentity: found.accountIdentity } : {}) } };
}
