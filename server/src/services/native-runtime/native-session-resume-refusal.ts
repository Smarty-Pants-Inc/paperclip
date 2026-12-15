import { and, desc, eq, gte, isNotNull, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, chatConversations, heartbeatRuns, type Db } from "@paperclipai/db";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";

/**
 * Ours. Is this conversation's saved history refused on resume, so that
 * nothing may replace it with a new conversation: not a wake, a retry, a safe-replacement or forced-fresh successor, a
 * continuation, and not a fresh box (the Pi driver's own record lives in a box's home, and a box is thrown away)?
 *
 * No new state: the control plane already holds the evidence. A typed refusal (stale or missing checkpoint, a restore the
 * store could not serve) fails its run with NATIVE_CHECKPOINT_RESUME_REFUSED (native-checkpoint-resume-stop.ts), and only
 * that typed code sets it. The conversation is refused from the newest such run until a later run RESUMES THAT SAME PROVIDER
 * SESSION and succeeds (a session.resumed event, no session.started, and the same providerSessionId in its run checkpoint as the
 * owner a refusal established, carried across later refusals that recorded none): a success that opened a fresh or replacement provider session, or resumed another one under the same
 * normalized id, restored nothing and lifts nothing. A run that failed for another reason, was cancelled, or is still queued or
 * running neither sets nor lifts it. A /new or a reset session has another id.
 */
/** The refused conversation's identity: selection and admission compare the checkpoint they hold with it. providerSessionId is the
 * exact owner positively established by ANY refusal of the conversation (the first one that recorded it), carried across later
 * refusals that recorded none (a rejected selection, an unconfirmed restore); null when none was ever established or when two
 * refusals disagreed (identityConflict), and then nothing can lift the refusal: an unknown id holds, it is never a wildcard. */
export type NativeSessionResumeRefusal = { runId: string; normalizedSessionId: string; finishedAt: Date | null; providerSessionId: string | null;
  driverKind: string | null; ownerAgentId: string; identityConflict: boolean };

const checkpointProviderSessionId = sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'`;
const REFUSAL_RUNS = 50;
const LIFT_RUNS = 200;

export async function readNativeSessionResumeRefusal(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string,
  normalizedSessionId: string | null | undefined): Promise<NativeSessionResumeRefusal | null> {
  if (!normalizedSessionId) return null;
  const columns = { id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt, agentId: heartbeatRuns.agentId,
    driverKind: heartbeatRuns.driverKind, providerSessionId: checkpointProviderSessionId };
  const scope = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, normalizedSessionId), isNotNull(heartbeatRuns.finishedAt));
  const newest = [sql`${heartbeatRuns.finishedAt} desc`, desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)] as const;
  const refusals = await db.select(columns).from(heartbeatRuns).where(and(scope, eq(heartbeatRuns.status, "failed"),
    eq(heartbeatRuns.errorCode, NATIVE_CHECKPOINT_RESUME_REFUSED))).orderBy(...newest).limit(REFUSAL_RUNS);
  const oldest = refusals.at(-1)?.finishedAt;
  if (!oldest) return null;
  // A success after the oldest refusal in view, newest first like the refusals. Its own checkpoint's provider session is its
  // receipt: the session.resumed event can be absent (compacted or delayed), and a replacement can never carry the owner's id.
  const successes = await db.select(columns).from(heartbeatRuns).where(and(scope, eq(heartbeatRuns.status, "succeeded"),
    gte(heartbeatRuns.finishedAt, oldest), isNotNull(checkpointProviderSessionId))).orderBy(...newest).limit(LIFT_RUNS);
  const history = [...refusals.map(row => ({ ...row, refused: true })), ...successes.map(row => ({ ...row, refused: false }))]
    .sort((a, b) => a.finishedAt!.getTime() - b.finishedAt!.getTime());
  // One pass, oldest to newest: a refusal opens (or keeps) the conversation refused and fixes its owner on first sight; a success
  // of exactly that owner, by the same agent and driver, closes it. An unknown or conflicting owner is never closed.
  let open: NativeSessionResumeRefusal | null = null;
  let owner: string | null = null;
  let conflict = false;
  for (const row of history) {
    if (row.refused) {
      if (row.providerSessionId) {
        if (owner === null && !conflict) owner = row.providerSessionId;
        else if (owner !== row.providerSessionId) { owner = null; conflict = true; }
      }
      open = { runId: row.id, normalizedSessionId, finishedAt: row.finishedAt, providerSessionId: owner,
        driverKind: row.driverKind, ownerAgentId: row.agentId, identityConflict: conflict };
    } else if (open && !conflict && owner !== null && row.providerSessionId === owner
        && row.agentId === open.ownerAgentId && row.driverKind === open.driverKind) {
      open = null; owner = null; conflict = false;
    }
  }
  return open ? { ...open, providerSessionId: owner, identityConflict: conflict } : null;
}

/** A refused conversation whose saved session cannot be resumed as it is (the workspace, configuration or credential no longer
 * match) stops here, by name, with the refusal code: it is never started again as a new conversation. The compatibility checks
 * are not relaxed; a person's own start-fresh is the way out. */
export class NativeSessionResumeBlockedError extends Error {
  readonly code = NATIVE_CHECKPOINT_RESUME_REFUSED;
  constructor(readonly refusal: NativeSessionResumeRefusal, why: string) {
    super(`native_checkpoint_resume_refused: this conversation's saved session was refused on resume and cannot be resumed now (${why}); `
      + `no new conversation was started (refused run ${refusal.runId})`);
    this.name = "NativeSessionResumeBlockedError";
  }
}

/** What a person's explicit start-fresh request is aimed at, read when the request is CREATED (the wakeup route, under the same
 * authenticated actor): the task's saved session id and the refusal standing on it. Both null when nothing was refused. */
export type ExplicitStartFreshIntent = { actorId: string; sessionId: string | null; refusedRunId: string | null };

export async function explicitStartFreshIntent(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], agent: { id: string; companyId: string; adapterType: string },
  taskKey: string | null, actorId: string): Promise<ExplicitStartFreshIntent> {
  const none = { actorId, sessionId: null, refusedRunId: null };
  if (!taskKey) return none;
  const [saved] = await db.select({ params: agentTaskSessions.sessionParamsJson }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, agent.companyId), eq(agentTaskSessions.agentId, agent.id),
    eq(agentTaskSessions.adapterType, agent.adapterType), eq(agentTaskSessions.taskKey, taskKey))).limit(1);
  const sessionId = typeof saved?.params?.sessionId === "string" ? saved.params.sessionId : null;
  const refusal = sessionId ? await readNativeSessionResumeRefusal(db, agent.companyId, sessionId) : null;
  return { actorId, sessionId, refusedRunId: refusal?.runId ?? null };
}

/**
 * A person's own explicit start-fresh, the way out of a refused conversation. The wakeup route records the intent when it creates
 * the request (explicitStartFresh, from the authenticated board actor and an explicit body flag, never from a later flag such as a
 * Retry's forceFreshSession), aimed at the exact saved session and the exact refusal standing then. It lifts the hold only for the
 * run that request created (an original on-demand wake requested by that same user, not a retry, successor or task Retry) and only
 * while that same refusal on that same session still stands: a different session id or a newer refusal is held.
 */
export async function isPersonExplicitStartFresh(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string, runId: string,
  context: Record<string, unknown>, current: { sessionId: string; refusedRunId: string }): Promise<boolean> {
  const intent = context.explicitStartFresh as Partial<ExplicitStartFreshIntent> | null | undefined;
  const actorId = intent && typeof intent === "object" && typeof intent.actorId === "string" ? intent.actorId : null;
  if (!actorId || context.forceFreshSession !== true || context.taskRetryRequestId || context.retryOfRunId || context.previousRunId) return false;
  if (intent!.sessionId !== current.sessionId || intent!.refusedRunId !== current.refusedRunId) return false;
  const [row] = await db.select({ retryOfRunId: heartbeatRuns.retryOfRunId, actorType: agentWakeupRequests.requestedByActorType,
    actorId: agentWakeupRequests.requestedByActorId, source: agentWakeupRequests.source, reason: agentWakeupRequests.reason })
    .from(heartbeatRuns).innerJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
  return Boolean(row && row.retryOfRunId === null && row.actorType === "user" && row.actorId === actorId
    && row.source === "on_demand" && row.reason !== "task_retry");
}

/** A task bound to an external chat (GitHub) continues a person's Retry in a fresh session as that person, never with the
 * external requester's authority: required identity isolation, not an ordinary reset, so the fence does not hold it. */
export async function isConnectedTaskRetry(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string,
  issueId: string | null | undefined, context: Record<string, unknown>): Promise<boolean> {
  if (!issueId || !context.taskRetryRequestId) return false;
  const [connected] = await db.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
  return Boolean(connected);
}
