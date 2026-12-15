import { and, eq, gte, isNotNull, isNull, ne, sql } from "drizzle-orm";
import { agentTaskSessions, agentWakeupRequests, chatConversations, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";

/**
 * Ours. Is this conversation's saved history refused on resume, so that
 * nothing may replace it with a new conversation: not a wake, a retry, a safe-replacement or forced-fresh successor, a
 * continuation, and not a fresh box (the Pi driver's own record lives in a box's home, and a box is thrown away)?
 *
 * No new state: the control plane already holds the evidence. A typed refusal (stale or missing checkpoint, a restore the
 * store could not serve) fails its run with NATIVE_CHECKPOINT_RESUME_REFUSED (native-checkpoint-resume-stop.ts), and only
 * that typed code sets it. The conversation is refused from the newest such run until a later run succeeds ON THAT SAME PROVIDER
 * SESSION: the owner is the first provider session any refusal recorded (carried across later refusals that recorded none) and the
 * receipt is the success run's own checkpoint providerSessionId, with the same agent and driver (no event name is relied on): a success that opened a fresh or replacement provider session, or resumed another one under the same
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
// A refused run's owner. A run whose refusal receipt names its bound provider session says it explicitly, a null included ("the requirement was
// checked and there was NO trusted owner"): that is never replaced by the run's incidental or inherited checkpoint. Only a run with no such
// receipt (an older refusal, a typed Pi refusal that recorded none) falls back to its own checkpoint's provider session.
const refusalOwnerSessionId = sql<string | null>`case when jsonb_exists(${heartbeatRuns.resultJson}#>'{checkpointResumeRefusal}', 'boundProviderSessionId')
  then ${heartbeatRuns.resultJson}#>>'{checkpointResumeRefusal,boundProviderSessionId}'
  else ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}' end`;
// Microsecond, database-side ordering keys: a JS Date is millisecond and would put a same-millisecond success on either side of a refusal.
const finishedKey = sql<string>`to_char(${heartbeatRuns.finishedAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US')`;
const createdKey = sql<string>`to_char(${heartbeatRuns.createdAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US')`;
// A conversation with more refusals or later successes than this cannot be read whole; it holds rather than be guessed from a window.
const HISTORY_CAP = 1000;

// A normalized session id is a UUID; another harness's id (a legacy session string) is never this fence's and must not reach a uuid column.
const isSessionUuid = (value: unknown): value is string =>
  typeof value === "string" && /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(value);

export async function readNativeSessionResumeRefusal(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string,
  normalizedSessionId: string | null | undefined): Promise<NativeSessionResumeRefusal | null> {
  if (!isSessionUuid(normalizedSessionId)) return null;
  const columns = { id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt, agentId: heartbeatRuns.agentId, driverKind: heartbeatRuns.driverKind,
    providerSessionId: checkpointProviderSessionId, finished: finishedKey, created: createdKey };
  const scope = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeSessionId, normalizedSessionId), isNotNull(heartbeatRuns.finishedAt));
  const refusals = await db.select({ ...columns, providerSessionId: refusalOwnerSessionId }).from(heartbeatRuns).where(and(scope, eq(heartbeatRuns.status, "failed"),
    eq(heartbeatRuns.errorCode, NATIVE_CHECKPOINT_RESUME_REFUSED))).orderBy(sql`${heartbeatRuns.finishedAt} asc`).limit(HISTORY_CAP + 1);
  const first = refusals[0]?.finishedAt;
  if (!first) return null;
  // Successes from the first refusal on, each with its own checkpoint's provider session as its receipt: the session.resumed event
  // can be absent (compacted or delayed), and a replacement can never carry the owner's id.
  const successes = await db.select(columns).from(heartbeatRuns).where(and(scope, eq(heartbeatRuns.status, "succeeded"),
    gte(heartbeatRuns.finishedAt, first), isNotNull(checkpointProviderSessionId))).orderBy(sql`${heartbeatRuns.finishedAt} asc`).limit(HISTORY_CAP + 1);
  // Refusals beyond the cap, or successes cut off BEFORE the newest refusal (so a lift after the cut is unseen), cannot be read whole and hold.
  // Successes cut off after the newest refusal change nothing: a lift is the first matching success, and later ones are not needed.
  const newestRefusal = refusals.at(-1)!.finished;
  const tooLong = refusals.length > HISTORY_CAP || (successes.length > HISTORY_CAP && successes.at(-1)!.finished < newestRefusal);
  // Oldest to newest by the database's own microsecond keys; on an exact tie a refusal sorts AFTER a success, so an order that cannot be
  // proven never lifts.
  const history = [...refusals.map(row => ({ ...row, refused: true })), ...successes.map(row => ({ ...row, refused: false }))]
    .sort((a, b) => a.finished < b.finished ? -1 : a.finished > b.finished ? 1 : a.refused === b.refused ? (a.created < b.created ? -1 : a.created > b.created ? 1 : 0)
      : a.refused ? 1 : -1);
  // One pass: a refusal opens (or keeps) the conversation refused and fixes its owner, with the agent and driver that recorded it, on first
  // sight; a success of exactly that owner by that agent and driver closes it. An unknown or conflicting owner is never closed.
  let open: NativeSessionResumeRefusal | null = null;
  let owner: { id: string; agentId: string; driverKind: string | null } | null = null;
  let conflict = tooLong;
  for (const row of history) {
    if (row.refused) {
      if (row.providerSessionId) {
        if (owner === null && !conflict) owner = { id: row.providerSessionId, agentId: row.agentId, driverKind: row.driverKind };
        else if (owner?.id !== row.providerSessionId) { owner = null; conflict = true; }
      }
      open = { runId: row.id, normalizedSessionId, finishedAt: row.finishedAt, providerSessionId: owner?.id ?? null,
        driverKind: owner?.driverKind ?? row.driverKind, ownerAgentId: owner?.agentId ?? row.agentId, identityConflict: conflict };
    } else if (open && !conflict && owner !== null && row.providerSessionId === owner.id
        && row.agentId === owner.agentId && row.driverKind === owner.driverKind) {
      open = null; owner = null; conflict = false;
    }
  }
  return open ? { ...open, providerSessionId: owner?.id ?? null, identityConflict: conflict } : null;
}

/** The refused conversation a task's next run must not be moved off, and its standing refusal. Candidates are the saved pointer's session and the
 * task's refused sessions (newest first). Moving off a refused session needs an AUTHORIZED transition, whatever the pointer now names and
 * whatever succeeded since: a person's explicit start-fresh aimed at exactly that refusal, recorded on a run of this agent and task that
 * its own request created (an on_demand wake by that user, not a retry) and that opened another session. A later success in another
 * session (an old pointer restored, an automatic replacement) is not one. */
export async function refusalTargetForTask(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], agent: { id: string; companyId: string },
  issueId: string | null | undefined, savedSessionId: string | null): Promise<{ sessionId: string; refusal: NativeSessionResumeRefusal } | null> {
  const candidates: string[] = isSessionUuid(savedSessionId) ? [savedSessionId] : [];
  if (isSessionUuid(issueId)) {
    const refused = await db.select({ sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.errorCode, NATIVE_CHECKPOINT_RESUME_REFUSED), isNotNull(heartbeatRuns.nativeSessionId),
      isNotNull(heartbeatRuns.finishedAt))).orderBy(sql`${heartbeatRuns.finishedAt} desc`).limit(50);
    for (const row of refused) if (isSessionUuid(row.sessionId) && !candidates.includes(row.sessionId)) candidates.push(row.sessionId);
  }
  for (const sessionId of candidates) {
    const refusal = await readNativeSessionResumeRefusal(db, agent.companyId, sessionId);
    if (!refusal) continue;
    const [authorized] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .innerJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId)).where(and(
        eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id),
        ...(isSessionUuid(issueId) ? [eq(heartbeatRuns.nativeIssueId, issueId)] : []),
        isNotNull(heartbeatRuns.nativeSessionId), ne(heartbeatRuns.nativeSessionId, sessionId), isNull(heartbeatRuns.retryOfRunId),
        eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.source, "on_demand"),
        // The same guards the live check applies, and a CONSUMED transition: the run actually opened its session, not merely had one selected.
        sql`${agentWakeupRequests.reason} is distinct from 'task_retry'`,
        sql`${heartbeatRuns.contextSnapshot}->'taskRetryRequestId' is null and ${heartbeatRuns.contextSnapshot}->'previousRunId' is null and ${heartbeatRuns.contextSnapshot}->'retryOfRunId' is null`,
        sql`exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.runId} = ${heartbeatRuns.id} and ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.eventType} in ('session.started', 'session.resumed'))`,
        sql`${agentWakeupRequests.requestedByActorId} = ${heartbeatRuns.contextSnapshot}#>>'{explicitStartFresh,actorId}'`,
        sql`${heartbeatRuns.contextSnapshot}#>>'{explicitStartFresh,sessionId}' = ${sessionId}`,
        sql`${heartbeatRuns.contextSnapshot}#>>'{explicitStartFresh,refusedRunId}' = ${refusal.runId}`)).limit(1);
    if (!authorized) return { sessionId, refusal };
  }
  return null;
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
export type ExplicitStartFreshIntent = { actorId: string; sessionId: string | null; refusedRunId: string | null; pointerSessionId: string | null };

export async function explicitStartFreshIntent(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], agent: { id: string; companyId: string; adapterType: string },
  taskKey: string | null, issueId: string | null, actorId: string): Promise<ExplicitStartFreshIntent> {
  const none = { actorId, sessionId: null, refusedRunId: null, pointerSessionId: null };
  if (!taskKey) return none;
  const [saved] = await db.select({ params: agentTaskSessions.sessionParamsJson }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, agent.companyId), eq(agentTaskSessions.agentId, agent.id),
    eq(agentTaskSessions.adapterType, agent.adapterType), eq(agentTaskSessions.taskKey, taskKey))).limit(1);
  const savedId = typeof saved?.params?.sessionId === "string" ? saved.params.sessionId : null;
  // The task key is opaque text; only the canonical issue UUID may reach a uuid column.
  const target = await refusalTargetForTask(db, agent, issueId, savedId);
  // The saved pointer's own session id at request time is part of the target: a pointer that changes before dispatch makes the request stale.
  const pointerSessionId = isSessionUuid(savedId) ? savedId : null;
  return target ? { actorId, sessionId: target.sessionId, refusedRunId: target.refusal.runId, pointerSessionId } : { ...none, pointerSessionId };
}

/**
 * A person's own explicit start-fresh, the way out of a refused conversation. The wakeup route records the intent when it creates
 * the request (explicitStartFresh, from the authenticated board actor and an explicit body flag, never from a later flag such as a
 * Retry's forceFreshSession), aimed at the exact saved session and the exact refusal standing then. It lifts the hold only for the
 * run that request created (an original on-demand wake requested by that same user, not a retry, successor or task Retry) and only
 * while that same refusal on that same session still stands: a different session id or a newer refusal is held.
 */
export async function isPersonExplicitStartFresh(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string, runId: string,
  context: Record<string, unknown>, current: { sessionId: string; refusedRunId: string; pointerSessionId: string | null }): Promise<boolean> {
  const intent = context.explicitStartFresh as Partial<ExplicitStartFreshIntent> | null | undefined;
  const actorId = intent && typeof intent === "object" && typeof intent.actorId === "string" ? intent.actorId : null;
  if (!actorId || context.forceFreshSession !== true || context.taskRetryRequestId || context.retryOfRunId || context.previousRunId) return false;
  if (intent!.sessionId !== current.sessionId || intent!.refusedRunId !== current.refusedRunId) return false;
  if ((intent!.pointerSessionId ?? null) !== current.pointerSessionId) return false;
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
