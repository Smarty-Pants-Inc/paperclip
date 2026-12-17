import { and, asc, eq, isNotNull, or, sql } from "drizzle-orm";
import { agents, agentTaskSessions, agentWakeupRequests, chatConversations, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups,
  statusDecisionEffects, statusDecisions, type Db } from "@paperclipai/db";
import { currentRunFailureText } from "./native-exact-resume-failure.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { isPiChatStartupModelRejection, readPiChatTerminalAttempt } from "./pi-chat-model-retry.js";
import { SESSION_CANNOT_CONTINUE_CODES as SHARED_SESSION_CANNOT_CONTINUE_CODES, findNativeSessionResumeRunForKeep, nativeRunBlocksResume, nativeRunHasNoProviderWork, nativeRunLostItsBox, withLostBoxEvidence } from "./native-session-resume.js";

/** A stopped run that says its own session can never be loaded again (the release base's own list, used by `retryKeepsSession`). */
const SESSION_CANNOT_CONTINUE_CODES = new Set(["native_provider_state_incompatible", "native_provider_side_effect_pending",
  "native_session_cleanup_quarantined"]);
const RETAINED_BINDING_MISSING = "native_controller_recovery_missing_evidence:retained_sandbox_binding";
const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
/** Run failure codes that record a lost Runner process, not a provider or session error. */
const RUNNER_PROCESS_LOST_CODES = new Set(["native_runner_process_exited", "process_lost"]);
/** The Pi driver's own failed turn when its Pi process died on a signal (paperclip-pi-driver pi-rpc-driver.ts). An
 * exit code is not process loss: Pi can exit on its own for a session or provider error. */
const PI_KILLED_ON_SIGNAL = "^Pi exited unexpectedly \\(SIG[A-Z0-9]+\\)$";

const INTERVAL_PAGE_SIZE = 64;

const INTERVAL_PAGE_LIMIT = 200;

/** A run that ends the use of its session. ONE list, used for the source of a keep and for every run between it and the checkpoint's owner:
 * a code that says the session can never be loaded, a refused exact resume (`error` then holds a composite text; the refusal is kept apart), a missing retained
 * sandbox binding, and a turn the provider refused at startup for its model (which rotated the Runner's authority, and no resume takes a refused attach back). */
async function sessionVetoed(tx: Db, run: typeof heartbeatRuns.$inferSelect, asOf: Date): Promise<boolean> {
  const judged = (await withLostBoxEvidence(tx, run, asOf, { keptSession: true }) ?? run) as typeof run & { providerEnded?: boolean; lostBoxEvidence?: boolean };
  return SHARED_SESSION_CANNOT_CONTINUE_CODES.has(run.errorCode ?? "")
    // The provider ended the session terminally: Paperclip's own selection treats that as an unresumable barrier (native-session-resume.ts), EXCEPT a run the executor
    // lost its BOX (positive evidence: the lease's bound stop receipt, nativeRunLostItsBox, the same predicate the builder uses). Every other veto still applies to it.
    || run.errorCode === NATIVE_PROVIDER_TERMINAL_FAILED && !nativeRunLostItsBox(judged)
    || record(run.resultJson).nativeExactResumeRefusal !== undefined
    || currentRunFailureText(run)?.trim() === RETAINED_BINDING_MISSING
    // A controller restore that failed (a missing journal, an invalid recovery digest) left the owner unusable: a follower that failed on it did no provider work, but a
    // continuation of it would select the same unusable owner again.
    || CONTROLLER_RESTORE_FAILURE_PREFIXES.some(prefix => currentRunFailureText(run)?.trim().startsWith(prefix) === true)
    // The executor's fence refused the run BEFORE any launch because a previous run's saved state could not be proven finished (it records this event, then fails the run with
    // `runner_state_identity_mismatch: prior_owner_*`): that owner is as unusable as a controller restore that failed, and the run did no provider work.
    || await hasPriorOwnerFenceRefusal(tx, run)
    // The provider ended (exited, or reported its session failed with its own cause) under ANY outer failure code: a provider exit followed by a runner exit or a stream loss
    // surfaces as another code, and teardown writes the same receipts.
    || judged.providerEnded === true
    || isPiChatStartupModelRejection(run, run.driverKind, await readPiChatTerminalAttempt(tx, run));
}

/** Failure texts of a run the executor refused BEFORE its claim and before any provider work, on saved owner, controller, Runner-checkpoint or harness-backup state it could not
 * trust: a controller restore that failed, a prior owner it could not prove finished, a Runner checkpoint that is missing, retired or bound to another run, and a durable harness
 * object whose size or hash does not match. Any such run is no-work in appearance only: the owner a later continuation would select is the same unusable one. */
const CONTROLLER_RESTORE_FAILURE_PREFIXES = ["native_controller_recovery_", "runner_state_identity_mismatch:", "native_runner_checkpoint_", "native_harness_"] as const;
/** The event the executor appends when its fence refuses a run before launch (native-local-process-stop.ts PRIOR_OWNER_FENCE_REFUSED). */
const PRIOR_OWNER_FENCE_REFUSED_EVENT = "native.prior_owner_fence_refused";
async function hasPriorOwnerFenceRefusal(tx: Db, run: { id: string; companyId: string }): Promise<boolean> {
  const [refused] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
    eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, PRIOR_OWNER_FENCE_REFUSED_EVENT))).limit(1);
  return Boolean(refused);
}
const NATIVE_PROVIDER_TERMINAL_FAILED = "native_provider_terminal_failed";

/** The kept-session stamp counts only on a context that did not also ask for a fresh session: a run that starts fresh did not resume, so it spent nothing. One
 * reading for every writer of the context (startup requeue, scheduled retries, saved-input promotion, any later path). */
export function spentKeptStamp(context: Record<string, unknown> | null | undefined) {
  return context?.keptSessionContinuation === true && context.forceFreshSession !== true;
}

function keptSessionOnRetry(context: Record<string, unknown> | null) {
  // A person's Retry that kept the session, or the system's continuation that did (its stamp): one resume per failed chain across both paths.
  return (typeof context?.taskRetryRequestId === "string" && context.forceFreshSession !== true) || spentKeptStamp(context);
}

/** A failed-turn continuation gets a new context, not its parent's Retry marker, and a continuation promoted from a
 * deferred wake has no retryOfRunId. Its parent is the run of the applied status decision whose delivered retry effect
 * created this continuation's wake intent. Only allow the exception when this continuation lost its process, its own
 * backup is current, and that same-session parent did not already keep the session on a person's Retry. */
async function canResumeLostContinuation(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string): Promise<boolean> {
  const intentId = record(run.contextSnapshot).nativeStatusWakeIntentId;
  if (typeof intentId !== "string" || !run.nativeSessionId) return false;
  const [lost] = RUNNER_PROCESS_LOST_CODES.has(run.errorCode ?? "") ? [{ id: run.id }]
    : await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
      eq(heartbeatRunEvents.eventType, "turn.failed"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,sourceKind}' = 'runner'`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,runId}' = ${run.id}::text`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,error,message}' ~ ${PI_KILLED_ON_SIGNAL}`)).limit(1);
  if (!lost) return false;
  const [parent] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(agentWakeupRequests)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.companyId, agentWakeupRequests.companyId),
      eq(statusDecisionEffects.issueId, issueId), eq(statusDecisionEffects.effectKind, "schedule_retry"),
      eq(statusDecisionEffects.targetType, "agent_wakeup_request"), sql`${statusDecisionEffects.targetId} = ${agentWakeupRequests.id}::text`,
      eq(statusDecisionEffects.deliveryState, "delivered")))
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, statusDecisionEffects.companyId),
      eq(statusDecisions.issueId, statusDecisionEffects.issueId), eq(statusDecisions.id, statusDecisionEffects.decisionId),
      sql`${statusDecisions.id}::text = ${agentWakeupRequests.payload}->>'nativeDecisionId'`,
      eq(statusDecisions.applicationState, "applied"), sql`${statusDecisions.appliedAt} is not null`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, statusDecisions.companyId), eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, run.nativeSessionId)))
    .innerJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.companyId, run.companyId),
      eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, run.id),
      eq(nativeHarnessBackups.status, "current")))
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, intentId),
      eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"))).limit(1);
  return parent?.context != null && !keptSessionOnRetry(parent.context);
}

/** Context key an AUTOMATIC continuation carries when it kept the task's session: one resume per failed chain, so a continuation of a kept-session
 * continuation is fresh (a restore that fails once is never retried in a loop). */
export const KEPT_SESSION_CONTINUATION_KEY = "keptSessionContinuation" as const;

/** Ours (a transient failure must not cost the agent its completed turns). The system's continuation of a failed run keeps the task's Pi session under
 * exactly the rule a person's Retry of the same run does (`retryKeepsSession`: the run's own sealed checkpoint and the task's saved session pointer name the
 * same session, no refusal or cannot-continue code, no external chat), and only once per chain: the source run must not itself be a kept-session
 * continuation, and a workspace reconstruction chain stays fresh. It only withdraws the continuation's own fresh request: stock preparation, checkpoint
 * selection, the sandbox and the provider still decide whether the session resumes. */
export async function continuationKeepsSession(tx: Db, input: { companyId: string; issueId: string; agentId: string; sourceRunId: string; asOf?: Date; releasedByPerson?: string;
  /** A hook for a caller that accepts a stopped source that is not `failed` (a sealed system cancel): called only for such a source; every other check of the rule still applies. */
  acceptStoppedSource?: (run: typeof heartbeatRuns.$inferSelect) => Promise<boolean> }): Promise<boolean> {
  const [agent] = await tx.select({ adapterType: agents.adapterType }).from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId))).limit(1);
  const [source] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  if (!agent || !source) return false;
  const context = record(source.context);
  if (typeof context.workspaceReconstructionActionId === "string") return false;
  return keepsSessionAfterStoppedRun(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId, adapterType: agent.adapterType,
    sourceRunId: input.sourceRunId, ...(input.asOf ? { asOf: input.asOf } : {}), ...(input.releasedByPerson !== undefined ? { releasedByPerson: input.releasedByPerson } : {}),
    ...(input.acceptStoppedSource ? { acceptStoppedSource: input.acceptStoppedSource } : {}) });
}

/** The keep rule for a STAMPED continuation (the system's, or a person's message): the extended rule. A person's or the restart lane's Retry does NOT use it: it asks
 * `retryKeepsSession` below, the release base's own rule.
 * True only when the stopped run is the assignee's failed Pi run of this task, its own checkpoint names its own
 * session, the task's saved session pointer was written by that run and names that same session, no exact resume of
 * it was refused, the task has no external chat, and no earlier resume of that session failed too (one resume per
 * failed chain, unless that resume was the automatic continuation and it ended by process loss). An empty or
 * older pointer, or a session already refused as unusable, leaves Retry stock.
 * It only withdraws the Retry's own fresh request: stock preparation (workspace, configuration, credential identity,
 * deleted content), checkpoint selection, the sandbox and the provider still decide whether the session resumes. */
async function keepsSessionAfterStoppedRun(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string;
  /** The time the lost-box receipt must precede: the successor's creation. The decision is taken before the successor exists, so callers leave it unset (now); a test that
   * models an existing successor names its creation. */
  asOf?: Date;
  /** A person's wake delivers this continuation: the session is kept only for the person the held run was responsible to (another person's move-forward starts new). */
  releasedByPerson?: string;
  acceptStoppedSource?: (run: typeof heartbeatRuns.$inferSelect) => Promise<boolean>;
}): Promise<boolean> {
  if (input.adapterType !== "paperclip_runner") return false;
  const asOf = input.asOf ?? new Date();
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const sessionId = source?.nativeSessionId;
  if (!source || !sessionId || (source.status !== "failed" && !(input.acceptStoppedSource && await input.acceptStoppedSource(source))) || source.driverKind !== "pi_rpc"
      || (source.nativeIssueId ?? source.issueId) !== input.issueId
      // Every run that ends the session's use (a session that cannot be loaded, a refused exact resume, a retained binding that is missing, a refused Pi startup
      // model) is vetoed by ONE function, applied to the source and to every run between it and the checkpoint's owner.
      || nativeRunBlocksResume(await withLostBoxEvidence(tx, source, asOf, { keptSession: true }) ?? source) || await sessionVetoed(tx, source, asOf)
      // A workspace reconstruction chain stays fresh for every path (its dispatch requires it).
      || typeof record(source.contextSnapshot).workspaceReconstructionActionId === "string") return false;
  // A person's wake that delivers the continuation keeps only the session of the person the held run was responsible to (owner equality does not hold on a non-chat task).
  if (input.releasedByPerson !== undefined && source.responsibleUserId !== input.releasedByPerson) return false;
  const checkpoint = record(record(record(source.runnerProfileJson).sessionCheckpoint).identity);
  // A follow-up killed before it did any provider work (nativeRunHasNoProviderWork) leaves its session intact in the checkpoint of an earlier run: it either
  // carries that checkpoint as it inherited it (identity.runId names the earlier run), or Paperclip rebound the checkpoint to the follow-up while the task's saved
  // session pointer still names the earlier run (a retryable failure returns before the failure upsert). The run whose checkpoint a resume loads is the one
  // Paperclip's OWN session selection returns (findNativeSessionResumeRun: the SAME function runtime selection and controller recovery call, so the run checked
  // here is the run executed). It skips unstarted failed follow-ups back to their source, however many there are. When it returns no earlier run (none, the
  // follow-up itself, or a barrier that is not a succeeded run) the ancestry is unproven and the keep is declined.
  const noWork = checkpoint.sessionId === sessionId && await nativeRunHasNoProviderWork(tx,
    { companyId: input.companyId, agentId: input.agentId, issueId: input.issueId }, source.id, { allowDispatchHandoff: true, allowProcessStartup: true });
  // The search starts strictly OLDER than the source: a later run is never taken for its owner, and the source needs no skipping to be passed.
  const selected = noWork ? await findNativeSessionResumeRunForKeep(tx, { companyId: input.companyId, agentId: input.agentId, issueId: input.issueId,
    normalizedSessionId: sessionId, beforeCreatedAt: new Date(Date.now() + 60_000), olderThanRunId: source.id }) : null;
  const inheritedFrom = noWork && checkpoint.runId !== source.id && typeof checkpoint.runId === "string" ? checkpoint.runId : null;
  // A follower that failed before any provider work is judged only as the second hop of a chain: it must itself carry the stamp (it was a kept continuation). An unstamped
  // one starts a new session at once, as before the keep rule.
  if (noWork && !spentKeptStamp(record(source.contextSnapshot))) return false;
  if (noWork && (selected === null || selected.id === source.id)) return false;
  if ((checkpoint.runId !== source.id && inheritedFrom === null) || checkpoint.sessionId !== sessionId) return false;
  // A turn the provider refused at startup for its model left its own failure as the session pointer's run
  // (run-completion's failure upsert), but its reopen had already rotated the Runner's authority to it, and no resume
  // takes a refused attach back. Its model Retry starts a fresh session, as the next message and recovery do.
  // One resume per failed chain: stock's own continuation, or an earlier Retry that kept the session (or a bounded
  // retry that copied that Retry's context), already tried it. Stock's own Retry context always asks for fresh.
  // One exception: this person's Retry may resume after the automatic continuation when that
  // continuation ended by process loss with its session backup current; a lost process does not show the session
  // is unusable. Only a person's Retry reaches this check; automatic retries stay fresh.
  // A kept-session stamp is spent only by a run that took the session up: a stamped continuation that failed before any provider work (noWork: the resume was
  // never attempted) leaves the chain's one resume unspent. A person's Retry marker always counts.
  const context = record(source.contextSnapshot);
  if (keptSessionOnRetry(context) && !(noWork && spentKeptStamp(context) && typeof context.taskRetryRequestId !== "string")) return false;
  if (await isFailedTurnContinuationRun(tx, source, input.issueId)
      && !await canResumeLostContinuation(tx, source, input.issueId)) return false;
  // A task bound to an external chat continues a Board Retry in a fresh session as the person who pressed it, never
  // with the external requester's authority (doc/connections/GITHUB.md): it stays stock.
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  if (connected) return false;
  const [saved] = await tx.select({ params: agentTaskSessions.sessionParamsJson, lastRunId: agentTaskSessions.lastRunId })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.adapterType, input.adapterType),
      eq(agentTaskSessions.taskKey, input.issueId))).limit(1);
  const savedRunId = saved?.lastRunId ?? null;
  if (savedRunId === null || record(saved?.params).sessionId !== sessionId) return false;
  // The run whose checkpoint a resume would load, when it is not the source (the selector's run). Its refusal, failure and ordering are checked whatever run the
  // saved pointer names.
  const checkpointOwner = noWork ? selected!.id : null;
  // "Settled": strictly EARLIER than the source, succeeded, unrefused, and no run of the session between it and the source made provider progress (a
  // cancelled or unstarted attempt that never took a turn changes nothing).
  const settled = async (runId: string, ownedBy: string | null = null) => {
    const [owner] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, runId))).limit(1);
    // The run whose checkpoint a resume loads: this task's and this session's, ended, and one the BUILDER resumes (nativeRunBlocksResume is the builder's own
    // run-level refusal: a failed run whose session the runner restores is as good an owner as a succeeded one) and no veto applies to it.
    if (!owner || owner.agentId !== input.agentId || (owner.nativeIssueId ?? owner.issueId) !== input.issueId || owner.nativeSessionId !== sessionId
        || !["succeeded", "failed", "cancelled", "timed_out"].includes(owner.status) || nativeRunBlocksResume(await withLostBoxEvidence(tx, owner, asOf, { keptSession: true }) ?? owner) || await sessionVetoed(tx, owner, asOf)) return false;
    // Every bound is taken from the rows themselves, at the database's own precision (never through a JS Date, which keeps milliseconds), and as the same
    // (created_at, id) tuple the paging cursor and the selector use: the owner must be strictly earlier than the source, and the interval is the open range between
    // their tuples (a run with exactly the source's timestamp and a lower id is inside it).
    const ownerKey = sql`(select hr.created_at, hr.id from heartbeat_runs hr where hr.id = ${runId}::uuid and hr.company_id = ${input.companyId}::uuid)`;
    const sourceKey = sql`(select hr.created_at, hr.id from heartbeat_runs hr where hr.id = ${source.id}::uuid and hr.company_id = ${input.companyId}::uuid)`;
    const [earlier] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < ${sourceKey}`)).limit(1);
    if (!earlier) return false;
    // The WHOLE interval: progress in one SQL test, vetoes page by page in (created_at, id) order to the end. An interval too long to finish is not trusted.
    const interval = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      eq(heartbeatRuns.nativeSessionId, sessionId),
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > ${ownerKey} and (${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < ${sourceKey}`,
      // The run whose checkpoint a resume loads (the selector's) is judged on its own by settled(owner); its progress is not intervening progress for the older pointer's run.
      ownedBy ? sql`${heartbeatRuns.id} <> ${ownedBy}::uuid` : undefined);
    const [progressed] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(interval, or(isNotNull(heartbeatRuns.sessionIdAfter),
      sql`exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
        and (${heartbeatRunEvents.eventType} in ('turn.started', 'turn.completed') or ${heartbeatRunEvents.eventType} like 'item.%'))`))).limit(1);
    if (progressed) return false;
    let lastId: string | null = null;
    for (let page = 0; page < INTERVAL_PAGE_LIMIT; page++) {
      const rows: Array<typeof heartbeatRuns.$inferSelect> = await tx.select().from(heartbeatRuns).where(lastId ? and(interval,
        sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (select hr.created_at, hr.id from heartbeat_runs hr where hr.id = ${lastId}::uuid and hr.company_id = ${input.companyId}::uuid)`) : interval)
        .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id)).limit(INTERVAL_PAGE_SIZE);
      for (const run of rows) if (await sessionVetoed(tx, run, asOf)) return false;
      if (rows.length < INTERVAL_PAGE_SIZE) return true;
      lastId = rows[rows.length - 1]!.id;
    }
    return false;
  };
  if (checkpointOwner !== null && !await settled(checkpointOwner)) return false;
  if (savedRunId === source.id || savedRunId === checkpointOwner) return true;
  // The saved pointer LAGS the checkpoint: a retryable failure returns before the failure record is written, so a follow-up that resumed the session and
  // failed owns the checkpoint while the pointer still names the settled run before it. That run must itself be settled.
  return await settled(savedRunId, checkpointOwner);
}

/** Ours. The caller holds the issue lock and has already authenticated the task Retry
 * (a person's click, or the sweeper pressing it under a board user's Retry grant).
 * True only when the stopped run is the assignee's failed Pi run of this task, its own checkpoint names its own
 * session, the task's saved session pointer was written by that run and names that same session, no exact resume of
 * it was refused, the task has no external chat, and no earlier resume of that session failed too (one resume per
 * failed chain, unless that resume was the automatic continuation and it ended by process loss). An empty or
 * older pointer, or a session already refused as unusable, leaves Retry stock.
 * It only withdraws the Retry's own fresh request: stock preparation (workspace, configuration, credential identity,
 * deleted content), checkpoint selection, the sandbox and the provider still decide whether the session resumes. */
export async function retryKeepsSession(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; adapterType: string; sourceRunId: string;
}): Promise<boolean> {
  if (input.adapterType !== "paperclip_runner") return false;
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.sourceRunId), eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  const sessionId = source?.nativeSessionId;
  if (!source || !sessionId || source.status !== "failed" || source.driverKind !== "pi_rpc"
      || (source.nativeIssueId ?? source.issueId) !== input.issueId
      || SESSION_CANNOT_CONTINUE_CODES.has(source.errorCode ?? "")
      // An exact resume of this session was already refused; `error` then holds a composite text, the refusal is kept apart.
      || record(source.resultJson).nativeExactResumeRefusal !== undefined
      || currentRunFailureText(source)?.trim() === RETAINED_BINDING_MISSING) return false;
  const checkpoint = record(record(record(source.runnerProfileJson).sessionCheckpoint).identity);
  if (checkpoint.runId !== source.id || checkpoint.sessionId !== sessionId) return false;
  // A turn the provider refused at startup for its model left its own failure as the session pointer's run
  // (run-completion's failure upsert), but its reopen had already rotated the Runner's authority to it, and no resume
  // takes a refused attach back. Its model Retry starts a fresh session, as the next message and recovery do.
  if (isPiChatStartupModelRejection(source, source.driverKind, await readPiChatTerminalAttempt(tx, source))) return false;
  // One resume per failed chain: stock's own continuation, or an earlier Retry that kept the session (or a bounded
  // retry that copied that Retry's context), already tried it. Stock's own Retry context always asks for fresh.
  // One exception: this person's Retry may resume after the automatic continuation when that
  // continuation ended by process loss with its session backup current; a lost process does not show the session
  // is unusable. Only a person's Retry reaches this check; automatic retries stay fresh.
  if (keptSessionOnRetry(source.contextSnapshot)) return false;
  if (await isFailedTurnContinuationRun(tx, source, input.issueId)
      && !await canResumeLostContinuation(tx, source, input.issueId)) return false;
  // A task bound to an external chat continues a Board Retry in a fresh session as the person who pressed it, never
  // with the external requester's authority (doc/connections/GITHUB.md): it stays stock.
  const [connected] = await tx.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, input.companyId), eq(chatConversations.issueId, input.issueId))).limit(1);
  if (connected) return false;
  const [saved] = await tx.select({ params: agentTaskSessions.sessionParamsJson, lastRunId: agentTaskSessions.lastRunId })
    .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, input.companyId),
      eq(agentTaskSessions.agentId, input.agentId), eq(agentTaskSessions.adapterType, input.adapterType),
      eq(agentTaskSessions.taskKey, input.issueId))).limit(1);
  return saved?.lastRunId === source.id && record(saved.params).sessionId === sessionId;
}
