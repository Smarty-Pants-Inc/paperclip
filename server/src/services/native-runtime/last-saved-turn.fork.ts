// Fork: which turn of a conversation can still be opened. A start that finds its last turn neither in its sandbox nor in a save
// used to open a new conversation, although the turn before was saved. It now goes back to the last saved turn, once, and
// everything that follows (the journal, the save, the messages the agent is shown) is chosen from there. The checks that open a
// save are the same as for any other: when they refuse it, the start does what it did before.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join, posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, desc, eq, gt, inArray, isNotNull, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, environmentLeases, environments, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { logger } from "../../middleware/logger.js";
import { logActivity } from "../activity-log.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import type { environmentRuntimeService } from "../environment-runtime.js";
import { lockLeaseAllocation } from "../environment-lease-handoff.js";
import { SANDBOX_ALLOCATION_HOLDER_STATUSES } from "../sandbox-stop-and-retain.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { reusableSandboxKeptAfterReplacement } from "../reusable-sandbox-kept-marker.js";
import { sandboxSeenDestroyed } from "../reusable-sandbox-resume-replacement.js";
import { cutOffTurn, itsSandboxesStandStill } from "./cut-off-turn.fork.js";
import { runFellOpeningConversation, savedFallenStart } from "./fallen-start.fork.js";
import { historyStoreStaysAhead } from "./history-step-back.fork.js";
import { failedAtRunnerStageUpload, launchedForSql, NATIVE_RESUME_CANDIDATE_WINDOW, RUN_STALLED_CODE } from "./kept-restart-source.fork.js";
import { conversationsGoBack, heardNothing, LAST_SAVED_TURN_KEY, lastSavedTurnPersonNotice, onlyAfterUnfinishedRun, opensTheSaveInstead, runsPassedOver, type LastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { letGoOfUnsavedWarmSession, refusedRunnerHasExited, remoteRunnerStateDirectory, retireWarmSessionInReplacedSandbox, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { anotherServerHoldsWarmSession } from "./obsolete-box-owner.fork.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";
import { readKeptPiCrash } from "./native-terminal-hold.js";
import { inspectSandboxSessionRunner, retireSandboxRunnerPortHolders, sandboxRunnerEndForTurn } from "./sandbox-runner-port-holders.js";
import { stoppedStartDidNothing } from "./stopped-start-proof.fork.js";
import { howTurnWasEnded, nothingLeftInSandbox, turnWasEndedAndItsSandboxStopped, turnFailedUnsavedAndItsSandboxStopped, closeFoundNoRunner, lastTurnEvent as lastTurnEventOf, stalledTurnNeverEnded, turnFailedInOtherSandbox, turnFailedUnsaved } from "./ended-turn-unsaved.fork.js";
import { onlyItsFilesCameLate } from "./ended-turn-files-late.fork.js";
import { stoppedTurnEndedAndSaved } from "./stopped-turn-end.fork.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
type Session = { companyId: string; agentId: string; issueId: string; sessionId: string };

/** By when a run began, not by when it was made: one that is put back into the queue can run after one that was made later. */
const ranLast = [desc(sql`coalesce(heartbeat_runs.started_at, heartbeat_runs.created_at)`), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)];

// A turn.failed written by the server for a broken connection is not the provider's word.
const ONLY_THE_CONNECTION = "notification_transport_failed";
export const TURN_START_EVENTS = [...NATIVE_SESSION_PROVIDER_EVENT_TYPES, "turn.accepted"];
// A copied checkpoint or a step-back pin isn't a turn. Ask the same question again on every store claim;
// only the writer can also rule out a sealed piece from one of these runs.
export const fellBeforeTurn = sql<boolean>`(${heartbeatRuns.runtimeMode} = 'native' and ${heartbeatRuns.status} in ('failed', 'interrupted', 'timed_out')
  and ${heartbeatRuns.resultJson}->>'firstTurnDispatchCommitted' is distinct from 'true'
  and ${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,activeTurnId}' is null
  and not exists (select 1 from native_run_results r where r.company_id = heartbeat_runs.company_id and r.run_id = heartbeat_runs.id)
  and not exists (select 1 from heartbeat_run_events work where work.company_id = heartbeat_runs.company_id and work.run_id = heartbeat_runs.id
    and (work.event_type in (${sql.join(TURN_START_EVENTS.map(type => sql`${type}`), sql`, `)})
      or work.event_type like 'turn.%' or work.event_type like 'item.%' or work.event_type like 'tool.%' or work.event_type like 'semantic_tool.%')
    and not (work.event_type = 'turn.failed' and coalesce(work.payload#>>'{error,code}', work.payload#>>'{prpEvent,payload,error,code}', '') = ${ONLY_THE_CONNECTION})))`;

const openingContext = heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["conversationSessionGeneration", "handedOnFor", "wakeCommentIds",
  "wakeCommentId", "commentId", "firstTurnQueuedInput", "requireSameSession", "preTurnRetrySession", "refusedBackupSourceRunId",
  "forceFreshSession", "freshOnlyAfterUnfinishedRun"]);
const submittedAt = sql<string | null>`(select extract(epoch from max(e.created_at)) * 1000 from heartbeat_run_events e
  where e.company_id = heartbeat_runs.company_id and e.run_id = heartbeat_runs.id and e.event_type = 'turn.submitted')`;
// A submission can follow harness.ready and session.resumed. Neither confirms the request. Check every
// attempt of this run, not just the second start that refused to open it.
const worked = sql<boolean>`exists (select 1 from heartbeat_run_events e where e.company_id = heartbeat_runs.company_id and e.run_id = heartbeat_runs.id
    and (e.event_type ~ '^(provider|item|tool|semantic_tool|run[.]result)[.]' or e.event_type in ('session.started','session.updated')
      or e.event_type like 'turn.%' and e.event_type <> 'turn.submitted')
    and not (e.event_type = 'turn.failed' and coalesce(e.payload#>>'{error,code}', e.payload#>>'{prpEvent,payload,error,code}', '') = ${ONLY_THE_CONNECTION}))
  or exists (select 1 from native_run_results r where r.company_id = heartbeat_runs.company_id and r.run_id = heartbeat_runs.id)
  or exists (select 1 from tool_invocations t where t.company_id = heartbeat_runs.company_id and t.run_id = heartbeat_runs.id)`;

/** A failed opening can inherit a process without a checkpoint. Only the task's own saved writer immediately
 * before it can fill that hole. A submission is different: never use this as permission to resume it in place. */
export async function savedBeforeRefusal(db: Db, { companyId, agentId, issueId, sessionId, runId }: Session & { runId: string },
  context?: Record<string, unknown>) {
  const [current] = await db.select({ writer: agentTaskSessions.lastRunId, person: heartbeatRuns.responsibleUserId,
    context: openingContext, created: heartbeatRuns.createdAt, chat: issues.conversationAgentId,
    user: issues.conversationUserId, generation: issues.conversationSessionGeneration }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.assigneeAgentId, agentId)))
    .innerJoin(agentTaskSessions, and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, issueId),
      sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${sessionId}`))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "running"),
      sql`(${heartbeatRuns.nativeIssueId} is null or ${heartbeatRuns.nativeIssueId} = ${issueId})`,
      sql`(${heartbeatRuns.nativeSessionId} is null or ${heartbeatRuns.nativeSessionId} = ${sessionId})`));
  const wake = record(current?.context);
  if (!current?.writer || !current.person || current.chat && (current.chat !== agentId || current.user !== current.person)
    || wake.requireSameSession || wake.preTurnRetrySession || wake.refusedBackupSourceRunId
    || wake.forceFreshSession && !(conversationsGoBack() && onlyAfterUnfinishedRun(wake))) return null;

  // Pick by when the runs actually ran, before testing the agent, session or eligibility. In particular an
  // unsaved turn, even one put back into the queue, is not a reason to look for a different writer.
  const [failed, saved] = await db.select({ id: heartbeatRuns.id, created: heartbeatRuns.createdAt, started: heartbeatRuns.startedAt,
    agent: heartbeatRuns.agentId, person: heartbeatRuns.responsibleUserId, session: heartbeatRuns.nativeSessionId,
    mode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind, status: heartbeatRuns.status, code: heartbeatRuns.errorCode,
    context: openingContext, after: heartbeatRuns.sessionIdAfter, instance: heartbeatRuns.runnerInstanceId,
    result: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["executionRecovery", "nativeResult", "startupCancellation", "nativeExactResumeRefusal",
      "contentDeletedAt", "answerCopiesDeletedAt", "personStop", "personStopHeld", "cancellation", "nativeCancellation", "cancelledByActorType"]),
    detail: nativeRunFinalizations.failureDetail, nativeIssue: heartbeatRuns.nativeIssueId,
    ownJournal: sql<boolean>`exists (select 1 from native_runner_checkpoints j where j.company_id = heartbeat_runs.company_id and j.run_id = heartbeat_runs.id)`,
    ownRecovery: sql<boolean>`${heartbeatRuns.runnerProfileJson}->>'nativeControllerRecovery' is not null`,
    checkpoint: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    unsaved: sql<boolean>`${heartbeatRuns.runnerProfileJson}->>'nativeProviderStateUnsaved' is not null`,
    wentBack: sql<boolean>`${heartbeatRuns.runnerProfileJson}->>'lastSavedTurn' is not null`,
    phase: nativeRunFinalizations.phase, lease: nativeRunFinalizations.leaseOwner, recovery: nativeRunFinalizations.recoveryState,
    resultId: nativeRunFinalizations.resultId, fellBeforeTurn, submittedAt, worked,
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.issueId, issueId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId),
      or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId))))
    .orderBy(...ranLast).limit(2);
  if (!saved || !failed || saved.id !== current.writer || saved.status !== "succeeded" || saved.phase !== "committed"
    || !saved.started || !failed.started || saved.started >= failed.started || failed.created > current.created
    || failed.phase !== "terminal_failure" || failed.status !== "failed" || failed.resultId || failed.after || failed.worked || failed.wentBack
    || failed.context?.forceFreshSession || failed.result?.nativeResult || failed.result?.startupCancellation
    || saved.recovery || failed.recovery && failed.recovery !== "blocked" || record(failed.result?.executionRecovery).providerWorkStarted === true) return null;
  const source = record(saved.checkpoint);
  if (typeof source.sessionId !== "string" || !source.sessionId || typeof source.providerSessionId !== "string" || !source.providerSessionId) return null;
  for (const row of [failed, saved]) {
    const result = record(row.result);
    if (row.agent !== agentId || row.nativeIssue !== issueId || row.person !== current.person || row.session !== sessionId || row.mode !== "native" || row.driver !== "pi_rpc"
      || row.lease || row.unsaved || result.contentDeletedAt || result.answerCopiesDeletedAt || result.personStop || result.personStopHeld
      || result.cancellation || result.nativeCancellation || result.cancelledByActorType === "user") return null;
    if (row.checkpoint == null) continue;
    const checkpoint = record(row.checkpoint), identity = record(checkpoint.identity);
    if (identity.runId !== row.id || identity.companyId !== companyId || identity.agentId !== agentId || identity.issueId !== issueId
      || identity.sessionId !== sessionId || checkpoint.sessionId !== source.sessionId || checkpoint.providerSessionId !== source.providerSessionId
      || checkpoint.activeTurnId != null || row === failed && (checkpoint.terminal != null || checkpoint.semanticResult != null
        || checkpoint.terminalTurns != null && (!Array.isArray(checkpoint.terminalTurns) || checkpoint.terminalTurns.length))
      || checkpoint.pendingRuntimeRequests != null && (!Array.isArray(checkpoint.pendingRuntimeRequests) || checkpoint.pendingRuntimeRequests.length)) return null;
  }
  if (failed.submittedAt === null) {
    const exact = failed.code === "native_checkpoint_resume_refused" && failed.context?.requireSameSession === true;
    if (!failed.fellBeforeTurn || failed.ownJournal || failed.ownRecovery || failed.detail?.providerEventsExist === true
      || !exact && !(failed.code === "native_session_interrupted" && failed.detail?.beforeFirstTurn === true)) return null;
  } else {
    const refused = OPENING_REFUSED.includes(failed.code ?? "") || failed.result?.nativeExactResumeRefusal || failed.code === "native_session_interrupted";
    if (!conversationsGoBack() || !refused) return null;
  }
  const inputs = [wake, record(failed.context), record(saved.context), ...(context ? [context] : [])];
  if (inputs.some(input => (input.conversationSessionGeneration ?? (current.chat ? null : 0)) !== current.generation
    || input.handedOnFor && input.handedOnFor !== current.person)) return null;
  const wakeCommentIds = inputs.flatMap(input => {
    const claimed = record(input.firstTurnQueuedInput).commentIds;
    return [...queuedCommentIdsFromRunContext(input), input.wakeCommentId, input.commentId, ...(Array.isArray(claimed) ? claimed : [])];
  });
  if (!await actsForTheSamePerson(db, { companyId, runId, context: { wakeCommentIds }, requireCommentsOn: issueId }, current.person)) return null;
  const [archive, other] = await db.select({ manifest: nativeHarnessBackups.manifestSha256 }).from(nativeHarnessBackups)
    .innerJoin(nativeRunnerCheckpoints, and(eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.issueId, issueId),
      eq(nativeRunnerCheckpoints.runId, saved.id), eq(nativeRunnerCheckpoints.part, "header")))
    .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId),
      eq(nativeHarnessBackups.runId, saved.id), eq(nativeHarnessBackups.status, "current"))).limit(2);
  return archive && !other ? { savedRunId: saved.id, failedRunId: failed.id, instance: failed.instance,
    manifestSha256: archive.manifest, submittedAt: failed.submittedAt } : null;
}

/** The runs whose turn this server holds a copy of, the newest copy first. A copy is checked when it is opened, not here. */
async function copiesOfThisServer(profile: Record<string, unknown>): Promise<string[]> {
  let root: string;
  try { root = join(scopedRunnerdStateRoot(parseNativeExecutionInput(profile.nativeExecutionInput)), "failover-backups"); } catch { return []; }
  const runIds = await Promise.all(["warm/current", "warm/previous", "current", "previous"].map(async slot => {
    try { return record(JSON.parse(await readFile(join(root, slot, "runner", "runner-state.json"), "utf8"))).runId; } catch { return null; }
  }));
  return runIds.filter((runId): runId is string => typeof runId === "string");
}

/**
 * The last turn that is saved, in the store or on this server, when the newest one is not. Null: the newest turn is saved, or
 * nothing is, or the runs of this session leave it open.
 */
export async function lastSavedTurn(db: Db, session: Session & { /** None: no run has started behind the newest turn yet. */ currentRunId?: string; newestRunId: string; /** The newest turn never ended. */ cut?: boolean; /** It failed: it is no answer. */ failed?: boolean }):
  Promise<Pick<LastSavedTurnPin, "savedRunId" | "missingRunIds" | "openingRunIds" | "rememberedRunIds" | "answers" | "retry"> & { from: "store" | "server" } | null> {
  const runs = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, heardNothing, fellBeforeTurn, status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode, profile: heartbeatRuns.runnerProfileJson, runnerInstanceId: heartbeatRuns.runnerInstanceId,
    phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId, leaseOwner: nativeRunFinalizations.leaseOwner,
    recoveryState: nativeRunFinalizations.recoveryState, journal: nativeRunnerCheckpoints.part, save: nativeHarnessBackups.status, manifest: nativeHarnessBackups.manifestSha256, scope: nativeHarnessBackups.scopeDigest })
    .from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .leftJoin(nativeRunnerCheckpoints, and(eq(nativeRunnerCheckpoints.runId, heartbeatRuns.id), eq(nativeRunnerCheckpoints.companyId, heartbeatRuns.companyId),
      eq(nativeRunnerCheckpoints.part, "header")))
    .leftJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.runId, heartbeatRuns.id), eq(nativeHarnessBackups.companyId, heartbeatRuns.companyId),
      eq(nativeHarnessBackups.issueId, session.issueId), eq(nativeHarnessBackups.status, "current")))
    .where(and(eq(heartbeatRuns.companyId, session.companyId), eq(heartbeatRuns.agentId, session.agentId),
      eq(heartbeatRuns.nativeIssueId, session.issueId), eq(heartbeatRuns.nativeSessionId, session.sessionId)))
    .orderBy(...ranLast).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const earlier = runs.filter(run => run.id !== session.currentRunId), newest = earlier.find(run => run.id === session.newestRunId);
  if (!newest) return null;
  // An agent whose Runner ends after each turn reads the cut turn's own journal before any save, and that is refused in the sandbox that started again.
  if (session.cut && !session.failed && conversationsGoBack() && record(record(record(record(newest.profile).nativeExecutionInput).session).lifecyclePolicy).mode !== "warm") return null;
  const copies = await copiesOfThisServer(record(newest.profile));
  let at = earlier.findIndex(run => run.save !== null || copies.includes(run.id));
  // A start that went back behind this turn and fell while it opened the conversation. Its save holds the conversation as it was, beside the
  // state of its own Runner, and native-controller-recovery.ts opens the two together. The turn to go on from stays the one that it had chosen.
  const opening = session.cut && at >= 0 && at < earlier.indexOf(newest) && !earlier[at]!.heardNothing ? earlier[at]! : undefined;
  let replaced: string | undefined;
  if (opening) {
    const pin = record(opening.profile)[LAST_SAVED_TURN_KEY] as LastSavedTurnPin | undefined, original = earlier.findIndex(run => run.id === pin?.savedRunId);
    if (pin?.lostRunId !== newest.id || !opensTheSaveInstead(pin) || original <= earlier.indexOf(newest)
      || !await runFellOpeningConversation(db, { companyId: session.companyId, runId: opening.id })) return null;
    // An earlier version of the server put that start's save in front of the good one. While the good one is still there, it is opened, with its
    // own journal. Only the save right before it in this scope counts.
    const [prior, other] = await db.select({ runId: nativeHarnessBackups.runId, manifest: nativeHarnessBackups.manifestSha256, at: nativeHarnessBackups.updatedAt })
      .from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, session.companyId), eq(nativeHarnessBackups.issueId, session.issueId),
        eq(nativeHarnessBackups.scopeDigest, opening.scope ?? ""), eq(nativeHarnessBackups.status, "superseded")))
      .orderBy(desc(nativeHarnessBackups.updatedAt)).limit(2);
    if (prior?.runId === pin.savedRunId && other?.at.getTime() !== prior.at.getTime()) replaced = prior.manifest;
    else if (!await savedFallenStart(db, { companyId: session.companyId, issueId: session.issueId, agentId: session.agentId, normalizedSessionId: session.sessionId,
        goodRunId: earlier[original]!.id, runnerInstanceId: earlier[original]!.runnerInstanceId })) return null;
    at = original;
  }
  // A start that went back and fell leaves the save alone, so the save is still the one it had chosen. The next start opens exactly that one.
  // One that a person stopped left it alone as well: it is passed over, and the conversation goes on.
  const fell = session.cut && !opening && at > earlier.indexOf(newest) ? earlier.slice(0, earlier.indexOf(newest)).find(run => !run.heardNothing && run.status !== "cancelled"
    && record(record(run.profile)[LAST_SAVED_TURN_KEY]).lostRunId === newest.id) : undefined;
  if (fell) {
    const pin = record(fell.profile)[LAST_SAVED_TURN_KEY] as LastSavedTurnPin;
    if (!fell.fellBeforeTurn || !opensTheSaveInstead(pin) || !pin.missingRunIds.includes(newest.id) || earlier[at]!.id !== pin.savedRunId) return null;
  }
  const saved = earlier[at];
  // A start that went back and was refused saves the place that it went back to. What was missing there still is.
  const place = saved?.heardNothing ? record(saved.profile)[LAST_SAVED_TURN_KEY] as LastSavedTurnPin | undefined : undefined;
  const missing = earlier.filter((run, i) => i < at || place && runsPassedOver(place).includes(run.id) && !place.rememberedRunIds?.includes(run.id));
  if (!saved || !missing.includes(newest) || !saved.journal || saved.runtimeMode !== "native") return null;
  // The run to resume is looked for by when it was made (findNativeSessionResumeRun).
  const remembered = earlier.slice(at + 1).filter(run => run.createdAt >= saved.createdAt && !missing.includes(run)).map(run => run.id);
  // Every turn that is given up is over and settled. One that still has an owner or a recovery is theirs.
  if (missing.some(run => run.runtimeMode !== "native" || !["succeeded", "failed", "cancelled", "interrupted", "timed_out"].includes(run.status)
    || run.leaseOwner !== null || run.recoveryState !== null && !(run.recoveryState === "blocked" && run.phase === "terminal_failure"))) return null;
  // An answered turn, or one that is known to be cut (crashedTurn below).
  if (!session.failed && (session.cut ? newest.resultId : newest.phase !== "committed" || !newest.resultId)) return null;
  // A session can have replaced its conversation since that save. The one that was given up on purpose stays given up.
  const conversation = (run: typeof newest) => record(record(run.profile).sessionCheckpoint).providerSessionId;
  if (typeof conversation(saved) !== "string" || conversation(saved) !== conversation(newest)) return null;
  if (await historyStoreStaysAhead(db, and(eq(environmentLeases.companyId, session.companyId), inArray(environmentLeases.heartbeatRunId, [session.newestRunId, ...session.currentRunId ? [session.currentRunId] : []])))) {
    logger.info({ runId: session.currentRunId, lostRunId: newest.id, savedRunId: saved.id }, "a conversation can't go back to its last saved turn: its history store is ahead of it");
    return null;
  }
  // A mere opening is passed over like the others, but it is no turn that anybody misses.
  const openings = session.cut ? missing.filter(run => run !== newest && run.fellBeforeTurn).map(run => run.id) : [];
  // A start that failed before it had a turn, or before the agent heard anything, is one of the runs, not one of the answers.
  return { savedRunId: saved.id, missingRunIds: [...missing.map(run => run.id).filter(id => !openings.includes(id)), ...remembered], ...(openings.length ? { openingRunIds: openings } : {}), ...(remembered.length ? { rememberedRunIds: remembered } : {}),
    answers: missing.filter(run => run.resultId && !run.heardNothing && !(session.failed && run === newest)).length,
    ...(opening ? { retry: { failedRunId: opening.id, ...(replaced ? { manifestSha256: replaced } : {}) } } : fell ? { retry: { failedRunId: fell.id, ...(saved.manifest ? { manifestSha256: saved.manifest } : {}) } } : {}), from: opening || saved.save !== null ? "store" : "server" };
}

/**
 * Whether nothing can be opened any more of a conversation whose turn made no progress and was cancelled. In a sandbox a turn that never ended
 * stays open in every copy of its Runner's files. So the conversation goes on only from the save of an earlier turn, as a start finds it (crashedTurn).
 */
export async function stalledTurnLeftNothing(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "nativeIssueId" | "nativeSessionId" | "driverKind">): Promise<boolean> {
  const { id: newestRunId, companyId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId } = run;
  if (run.driverKind !== "pi_rpc" || !issueId || !sessionId || !await stalledTurnNeverEnded(db, { companyId, runId: newestRunId })) return false;
  const [sandbox] = await db.select({ id: environmentLeases.id }).from(environmentLeases).innerJoin(environments, and(eq(environments.id, environmentLeases.environmentId), eq(environments.driver, "sandbox")))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, newestRunId))).limit(1);
  return sandbox !== undefined && !await lastSavedTurn(db, { companyId, agentId, issueId, sessionId, newestRunId, cut: true });
}

/**
 * Whether the newest answer of a conversation is in no save, neither in the store nor on this server: then only the sandbox of this
 * lease has it, and a start asks for that sandbox longer before it goes back (environment-runtime.ts).
 */
export async function newestAnswerIsOnlyInSandbox(db: Db, lease: Pick<EnvironmentLease, "companyId" | "issueId" | "providerLeaseId">): Promise<boolean> {
  if (!lease.issueId || !lease.providerLeaseId) return false;
  const [newest] = await db.select({ id: heartbeatRuns.id,
    profile: sql<Record<string, unknown>>`case when ${nativeHarnessBackups.status} is null then
      jsonb_build_object('nativeExecutionInput', ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput') else '{}'::jsonb end`,
    save: nativeHarnessBackups.status,
    agentId: heartbeatRuns.agentId, sessionId: heartbeatRuns.nativeSessionId, runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .leftJoin(nativeHarnessBackups, and(eq(nativeHarnessBackups.runId, heartbeatRuns.id), eq(nativeHarnessBackups.companyId, heartbeatRuns.companyId),
      eq(nativeHarnessBackups.issueId, lease.issueId), eq(nativeHarnessBackups.status, "current")))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.issueId, lease.issueId), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.driverKind, "pi_rpc"), sql`${nativeRunFinalizations.resultId} is not null`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!newest || newest.save !== null || (await copiesOfThisServer(record(newest.profile))).includes(newest.id)) return false;
  // A later start can have saved the same answer under its own run id. Require the same proof as controller recovery.
  if (!newest.sessionId) return true;
  const saved = await savedFallenStart(db, { companyId: lease.companyId, issueId: lease.issueId, agentId: newest.agentId,
    normalizedSessionId: newest.sessionId, goodRunId: newest.id, runnerInstanceId: newest.runnerInstanceId }).catch(() => null);
  return !saved;
}

/**
 * Whether a run begins a new conversation because somebody asked for one: a new session, or /new in a chat since the newest answer.
 * Not when only the turn before did not end: such a start can take that back (crashedTurn), as a Retry does that names its own save.
 */
export async function beginsNewConversation(db: Db, input: { companyId: string; issueId: string | null; agentId: string | null; heartbeatRunId: string | null }): Promise<boolean> {
  if (!input.heartbeatRunId || !input.issueId || !input.agentId) return false;
  const [run] = await db.select({ context: heartbeatRuns.contextSnapshot, retry: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'personRetryCheckpoint'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.heartbeatRunId)));
  const context = record(run?.context);
  if (context.forceFreshSession === true) return !run?.retry && !onlyAfterUnfinishedRun(context);
  const generation = context.conversationSessionGeneration;
  if (typeof generation !== "number") return false;
  const [answered] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      ne(heartbeatRuns.id, input.heartbeatRunId), sql`${nativeRunFinalizations.resultId} is not null`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  const before = record(answered?.context).conversationSessionGeneration;
  return typeof before === "number" && before !== generation;
}

type Inspect = ReturnType<typeof environmentRuntimeService>["inspectRunLeaseAllocation"];
type Allocation = Pick<EnvironmentLease, "id" | "provider" | "providerLeaseId">;

/** The provider sees the sandbox of this lease destroyed. This server's own receipt of a destroy is no proof: a provider can answer that by stopping it. */
async function isDestroyed(db: Db, lease: typeof environmentLeases.$inferSelect, inspect: Inspect | undefined): Promise<boolean> {
  if (!inspect || !lease.environmentId) return false;
  const [environment] = await db.select().from(environments).where(eq(environments.id, lease.environmentId));
  return environment !== undefined && await sandboxSeenDestroyed(lease, () =>
    inspect({ environment: environment as Parameters<Inspect>[0]["environment"], lease: lease as Parameters<Inspect>[0]["lease"] }));
}

/**
 * The newest turn was cut off by the line to its sandbox, which is ANOTHER one than this start's (cut-off-turn.fork.ts): nobody can save it any
 * more, whoever still holds its session. Only for the person it acted for, as in crashedTurn, and only with the operator's switch.
 */
async function goBackBehindCutOffTurn(db: Db, input: Parameters<typeof goBackToLastSavedTurn>[1], box: string): Promise<boolean> {
  const { companyId, agentId, issueId, sessionId, runId, target } = input;
  // A start that went back before this one, and that fell or was refused, is no turn.
  const newest = await newestRealTurn(db, { companyId, agentId, issueId, sessionId, runId });
  if (newest?.driver !== "pi_rpc") return false;
  const cut = await cutOffTurn(db, { companyId, issueId, runId: newest.id, folder: target?.kind === "remote" ? target.remoteCwd : null });
  if (!cut || cut.leases.some(lease => lease.providerLeaseId === box)) return false;
  const look = () => lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: newest.id, cut: true });
  if (!await look() || !await actsForTheSamePerson(db, input, cut.actedFor)) return false;
  await input.prepared?.catch(() => undefined);
  // Last of all, so that nothing takes time between this look and the decision.
  const sandbox = await itsSandboxesStandStill(db, cut, input.inspect, runId, input.signal);
  if (!sandbox) return false;
  const found = await look();
  if (!found) return false;
  // Waiting for the old box can take a minute. Recheck the live wake and the source.
  const [current] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!current
    || !await actsForTheSamePerson(db, { ...input, requireCommentsOn: issueId, context: current.context ?? {} }, cut.actedFor)) return false;
  const latest = await newestRealTurn(db, input);
  if (latest?.id !== newest.id || latest.turn !== "turn.started" || latest.actedFor !== cut.actedFor) return false;
  input.signal?.throwIfAborted();
  const { from, ...turns } = found;
  return bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: newest.id }, { ...turns, sandbox, cutOff: true }, from);
}

/**
 * Called once by a start, when its sandbox is known and before it chooses the run it follows. It goes back only when the newest
 * turn can't be reached any more: its own sandbox is destroyed, or was replaced, and no run is ever started in a replaced one.
 * Otherwise that sandbox holds the turn, and is ahead of every save. A Runner that still lives in a replaced sandbox can save
 * the turn yet. This server closes its own first, with the usual wait for that save. Another server's is left to it.
 */
export async function goBackToLastSavedTurn(db: Db, input: Session & { runId: string; createdAt: Date; context: Record<string, unknown>; target: AdapterExecutionTarget | null | undefined;
  inspect?: Inspect; /** The agent's files are prepared; that closes the same session. */ prepared?: Promise<unknown>; signal?: AbortSignal }): Promise<void> {
  const { companyId, agentId, issueId, sessionId, runId, target } = input;
  const box = target?.kind === "remote" && target.transport === "sandbox" && !target.runnerTask ? target.sandboxLeaseAcquisition?.providerLeaseId : undefined;
  if (!box || conversationsGoBack() && await goBackBehindCutOffTurn(db, input, box)) return;
  const newest = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId: sessionId, currentRunId: runId, beforeCreatedAt: input.createdAt });
  if (!newest || newest.runtimeMode !== "native" || newest.runnerProfileJson.driverKind !== "pi_rpc") return;
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, newest.id)));
  // A turn that failed is no answer. Its sandbox can also be one whose stop was ordered and never confirmed: no start gets that one, so
  // this start has another. Whatever that turn's Runner still does there, nobody sends it anything any more.
  const failed = await turnFailedUnsaved(db, { companyId, issueId, runId: newest.id }) && !await savedOnThisServer(db, { companyId, runId: newest.id });
  const left = leases.filter(lease => reusableSandboxKeptAfterReplacement(lease) || failed && lease.status === "pending_cleanup");
  if (!leases.length || leases.some(lease => lease.providerLeaseId === box || !left.includes(lease) && !["released", "expired"].includes(lease.status))) return;
  const look = () => lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: newest.id, failed });
  if (!await look()) return;
  // A start that went back and fell before its turn gets another try, for the person it acted for. Anybody else's message begins anew.
  for (const { actedFor } of await triesBehind(db, { companyId, agentId, issueId, turnRunId: newest.id, refused: [] })) {
    if (!await actsForTheSamePerson(db, input, actedFor)) return;
  }
  for (const lease of leases) if (!left.includes(lease) && !await isDestroyed(db, lease, input.inspect)) {
    if (!failed) return;
    // Its stop was confirmed only after this start had its own.
    left.push(lease);
  }
  if (left.length) {
    // The server that holds the session of a failed turn saves it no more, once its close has failed because the Runner didn't answer.
    if (!(failed && await closeFoundNoRunner(db, { companyId, runId: newest.id })) && await anotherServerHoldsWarmSession(db, companyId, newest.id)) return;
    await input.prepared?.catch(() => undefined);
    if (!await retireWarmSessionInReplacedSandbox({ db, companyId, agentId, runId, ownerRunId: newest.id, target: target! })) return;
  }
  const found = await look();
  if (!found) return;
  const { from, ...turns } = found;
  await bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: newest.id }, { ...turns, sandbox: left.length ? "unreachable" : "destroyed",
    ...(failed ? { ended: { ...await howTurnWasEnded(db, companyId, newest.id), failed } } : {}) }, from);
}

/** How a turn ends. When only the connection to its Runner broke, this server writes a "turn.failed" itself, in the Runner's name: that is no end. */
const TURN_EVENTS = ["turn.started", "turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"];
export const lastTurnEvent = sql<string | null>`(select turn.event_type from heartbeat_run_events turn where turn.company_id = heartbeat_runs.company_id and turn.run_id = heartbeat_runs.id
  and turn.event_type in (${sql.join(TURN_EVENTS.map(type => sql`${type}`), sql`, `)})
  and coalesce(turn.payload#>>'{error,code}', turn.payload#>>'{prpEvent,payload,error,code}', '') <> ${ONLY_THE_CONNECTION} order by turn.seq desc limit 1)`;

/** Without an object store the last save is a copy on this server's own disk, and no row names it. A failed turn that has one isn't lost: the
 * conversation simply goes on from it. */
async function savedOnThisServer(db: Db, { companyId, runId }: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  return run !== undefined && (await copiesOfThisServer(record(run.profile))).includes(runId);
}

/** The failed turn stays behind: this start has another sandbox, and nobody can save the turn from the one where it is. */
async function turnLeftInOtherSandbox(db: Db, turn: Parameters<typeof turnFailedInOtherSandbox>[1]): Promise<boolean> {
  if (!await turnFailedInOtherSandbox(db, turn)) return false;
  if (await closeFoundNoRunner(db, turn)) return true;
  const [owner] = await db.select({ bootId: nativeRunFinalizations.controllerBootId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, turn.companyId), eq(nativeRunFinalizations.runId, turn.runId)));
  return owner?.bootId !== currentControllerBootId() && !await anotherServerHoldsWarmSession(db, turn.companyId, turn.runId);
}

/** Another agent can have worked on the task in between. */
const NEWEST_RUNS_OF_TASK = 10;
/**
 * Whether nothing says yet that the turn before this start was given up, and it has to be looked at. The start before was stopped before
 * it had chosen a conversation, for example while it waited for the files of an ended turn: it did nothing, so the message after it counts
 * as an ordinary one. Or the history store refused the start before, and the turn that is missing stands behind that one. Or the turn before failed and could not be saved, and its sandbox was stopped, or this start has another: the server has settled that run.
 * Every start of a task with a conversation asks this, so it reads the one that ran last and then only the newest few, by the index on company, task and time. When
 * the newest one failed, one more question says which of them are only starts that fell, and at most one turn is looked at further.
 */
export async function turnBeforeWantsALook(db: Db, { companyId, agentId, issueId, runId, providerLeaseId }: { companyId: string; agentId: string; issueId: string; runId: string;
  providerLeaseId: string | null }): Promise<boolean> {
  // The start that ran last, not the one made last: its ID first, before a saved profile or the events of a turn are opened, in the same snapshot.
  const latest = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, agentId),
      ne(heartbeatRuns.id, runId), isNotNull(heartbeatRuns.startedAt))).orderBy(...ranLast).limit(1);
  const [ran] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, heardNothing, fellBeforeTurn,
    unconfirmed: sql<boolean>`case when ${heartbeatRuns.status} = 'failed' and ${heartbeatRuns.driverKind} = 'pi_rpc'
      then ${submittedAt} is not null and not (${worked}) else false end`,
    wentBack: sql<boolean>`${heartbeatRuns.runnerProfileJson} ? ${LAST_SAVED_TURN_KEY}::text` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, latest));
  if (ran && ran.status !== "succeeded") {
    // A start that nobody confirmed, one that fell before its turn, or one that went back and was stopped.
    if (conversationsGoBack() && (ran.unconfirmed || ran.fellBeforeTurn || ran.wentBack && ran.status === "cancelled")) return true;
    if (ran.heardNothing || ran.wentBack && await runFellOpeningConversation(db, { companyId, runId: ran.id })) return true;
  }
  const newest = await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId))).orderBy(desc(heartbeatRuns.createdAt)).limit(NEWEST_RUNS_OF_TASK);
  const own = newest.filter(run => run.agentId === agentId && run.id !== runId), before = own[0];
  if (before?.status === "cancelled") return before.sessionId === null;
  if (before?.status !== "failed") return false;
  // Starts that fell before their turn can stand between: the first one can come before the server has settled the run of that turn.
  const answered = own.findIndex(run => run.status !== "failed"), fell = (answered < 0 ? own : own.slice(0, answered)).map(run => run.id);
  const turns = await db.select({ id: heartbeatRuns.id, last: lastTurnEventOf(companyId, sql`heartbeat_runs.id`) }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, fell)));
  const failed = fell.find(id => turns.find(run => run.id === id)?.last === "turn.failed");
  if (!failed || await savedOnThisServer(db, { companyId, runId: failed })) return false;
  const turn = { companyId, issueId, runId: failed, providerLeaseId };
  return await turnFailedUnsavedAndItsSandboxStopped(db, turn) || await turnLeftInOtherSandbox(db, turn);
}

/**
 * The newest real turn of this conversation before this run, by when it ran, and the starts behind it. A start that failed without a turn is none,
 * and neither is one that the history store refused before the agent heard anything, whether it went back or not. A start that went back, worked
 * and then fell is a real turn. `turn` is its last word: "turn.started" when it never ended. Null: no run of the conversation had a turn.
 */
export async function newestRealTurn(db: Db, { companyId, agentId, issueId, sessionId, runId }: Session & { runId: string }) {
  const earlier = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, driver: heartbeatRuns.driverKind,
    // The hold of a stalled turn keeps the conversation for the person it was started for, also when somebody else wrote into that turn. Their
    // words are in the cut turn, not in the save.
    actedFor: sql<string | null>`case when ${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.errorCode} = ${RUN_STALLED_CODE} then ${launchedForSql} else ${heartbeatRuns.responsibleUserId} end`,
    instance: heartbeatRuns.runnerInstanceId, heardNothing,
    turn: lastTurnEvent,
    // Not the run's own start: that can wake a sandbox that slept, and it is up only since then.
    turnBegan: sql<string | null>`(select extract(epoch from turn.created_at) * 1000 from heartbeat_run_events turn where turn.company_id = heartbeat_runs.company_id
      and turn.run_id = heartbeat_runs.id and turn.event_type = 'turn.started' order by turn.seq desc limit 1)` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, sessionId), ne(heartbeatRuns.id, runId)))
    .orderBy(...ranLast).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const at = earlier.findIndex(run => run.turn !== null && !run.heardNothing);
  return at < 0 ? null : { ...earlier[at]!, behind: earlier.slice(0, at), refused: earlier.slice(0, at).filter(run => run.heardNothing).map(run => run.id) };
}

/**
 * The sandbox stopped in the middle of the newest turn and started again: its disk is whole and nothing runs in it. That turn
 * never ended, it is in no save, and its Runner's files are cut off at any point, so nobody opens them. The run after it used to
 * ask for a new conversation, only because the turn before had not ended. This finds the last saved turn it can go on from
 * instead. Proof is the provider's own record of that restart, or the sandbox's own uptime, read against the moment when the turn itself began.
 * Only for the person the cut turn acted for, after a stall for the one its hold names, and never with a save that the server has already refused.
 * No file may be missing on its disk.
 *
 * A start that went back and failed before its turn, or before the agent heard anything, left the cut turn as the newest one. The next start decides again here, also
 * when the server kept the session for it. "given_up": nothing opens that conversation any more. "again": the newest turn was not
 * cut but answered and lost, a start went back behind it (goBackToLastSavedTurn), and the next one may do so once more. Or a person
 * stopped it, and it ended by itself and is saved (stopped-turn-end.fork.ts): the conversation simply goes on.
 *
 * A turn that somebody ended, for example by closing the task, and that is in no save, counts as a cut one, whatever its last event says.
 * Its sandbox did not stop by itself. Proof is this server's own receipt of the stop, and a look into the sandbox that finds nothing of
 * that conversation alive (ended-turn-unsaved.fork.ts). Without both a new conversation answers, as before. The same holds for a turn that
 * failed and is in no save, because its Runner was out of reach when its session was closed, or nobody was left to close it.
 */
export async function crashedTurn(db: Db, input: Session & { runId: string; context: Record<string, unknown>; lease: EnvironmentLease; environment: Environment;
  target: AdapterExecutionTarget | null | undefined; inspect?: Inspect; signal?: AbortSignal }): Promise<Awaited<ReturnType<typeof lastSavedTurn>> & { cutRunId: string; ended?: LastSavedTurnPin["ended"]; reapedOn?: Allocation } | "given_up" | "again" | null> {
  const { companyId, agentId, issueId, sessionId, runId, context, lease } = input;
  const kept = context.forceFreshSession !== true;
  // The server's own start after a crash asks for exactly this session. It can only do again what the start that fell did, never begin anew.
  const exact = context.requireSameSession === true, crash = exact && kept ? await readKeptPiCrash(db, input) : null;
  if (exact && crash?.nativeSessionId !== sessionId) return null;
  if (!kept && !onlyAfterUnfinishedRun(context) || context.refusedBackupSourceRunId) return null;
  // Do not weaken fellBeforeTurn: submission is not proof of silence. The old Runner must be gone,
  // and both the journal and the files must come from the writer *before* the submission.
  if (conversationsGoBack() && !exact && !context.preTurnRetrySession) {
    const prior = await savedBeforeRefusal(db, input, context);
    if (prior && (!context.previousRunId || context.previousRunId === prior.failedRunId)) {
      if (prior.submittedAt === null) return kept ? null : "again";
      const { savedRunId, failedRunId, manifestSha256 } = prior;
      const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
        eq(environmentLeases.issueId, issueId), eq(environmentLeases.heartbeatRunId, failedRunId)));
      const target = input.target;
      if (!lease.providerLeaseId || !leases.length || !leases.every(held => held.providerLeaseId === lease.providerLeaseId)
        || target?.kind !== "remote" || target.transport !== "sandbox" || target.runnerTask
        || target.sandboxLeaseAcquisition?.outcome !== "resumed" || target.sandboxLeaseAcquisition.providerLeaseId !== lease.providerLeaseId) return null;
      if (!await refusedRunnerHasExited(target, failedRunId, sessionId, prior.instance)
        && !await restartedWithEveryFile(input, Number(prior.submittedAt))) return null;
      return { savedRunId, cutRunId: failedRunId, missingRunIds: [failedRunId], answers: 0, from: "store",
        retry: { failedRunId, manifestSha256 } };
    }
  }
  // A start that failed without a turn, or that was refused before the agent heard anything, can stand between.
  const cut = await newestRealTurn(db, input);
  if (!cut || cut.driver !== "pi_rpc") return null;
  const tries = await triesBehind(db, { companyId, agentId, issueId, turnRunId: cut.id, refused: cut.turn === "turn.started" ? cut.refused : [] });
  if (exact && (cut.turn !== "turn.started" || !tries.length)) return null;
  const stopped = { companyId, issueId, runId: cut.id, providerLeaseId: lease.providerLeaseId };
  // The failed turn stays in a sandbox that this start didn't get. With a saved turn before it the start goes on from there, once it
  // chooses the run it follows (goBackToLastSavedTurn). Without one nobody waits for that sandbox.
  const lost = cut.turn === "turn.failed" && !await savedOnThisServer(db, { companyId, runId: cut.id });
  if (kept && !tries.length && lost && await turnLeftInOtherSandbox(db, stopped)) {
    return await lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: cut.id, failed: true }) ? null : "given_up";
  }
  const saved = await stoppedTurnEndedAndSaved(db, { ...stopped, sessionId }) || await onlyItsFilesCameLate(db, { ...stopped, sessionId });
  // Nor is a turn that failed, when its Runner has left nothing that a start can open.
  const failed = !saved && lost && await turnFailedUnsavedAndItsSandboxStopped(db, stopped) && await runnerLeftOpen(input.target, sessionId);
  const ended = failed || !saved && await turnWasEndedAndItsSandboxStopped(db, stopped);
  // The server can keep the session for the run after a cut turn. That run is refused in a sandbox that started again, and so is one after
  // a turn that somebody ended and that is in no save.
  const no = async () => {
    if (exact) return null;
    if (!tries.length) return kept && ended ? "given_up" as const : null;
    await tellPersonOfNewConversation(db, { companyId, issueId, runId, lostRunId: cut.id });
    return "given_up" as const;
  };
  // A save that was refused stays refused. Another failure gets one more try. Then the message is answered in a new conversation.
  // The Runner's own files refused on their way into the sandbox say nothing about the save, and a new conversation needs them as well.
  if (tries.filter(run => !failedAtRunnerStageUpload(run)).length >= MOST_TRIES || tries.some(run => run.errorCode !== null && OPENING_REFUSED.includes(run.errorCode))
    || !await actsForTheSamePerson(db, input, cut.actedFor)) return no();
  // Behind the turn there can be a start that a Stop ended. What that one left isn't opened unless it is known to have done nothing.
  if ((saved || ended) && !tries.length && !await nothingUnknownBehind(db, input, cut.behind)) return no();
  if (cut.turn !== "turn.started" && !ended) return !kept && (tries.length || saved) ? "again" : null;
  if (!cut.startedAt || !["failed", "interrupted", "timed_out", "cancelled"].includes(cut.status)) return no();
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, cut.id)));
  // The line cut it off, and this start has another sandbox: it goes back once it chooses the run it follows (goBackToLastSavedTurn). So nobody
  // has to ask for a new conversation, and a second try may do the same.
  if (conversationsGoBack() && !exact && leases.length && leases.every(held => held.providerLeaseId !== lease.providerLeaseId)
    && await cutOffTurn(db, { companyId, issueId, runId: cut.id, folder: input.target?.kind === "remote" ? input.target.remoteCwd : null })
    && await lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: cut.id, cut: true })) return kept && !tries.length ? null : "again";
  if (!leases.length || leases.some(held => held.providerLeaseId !== lease.providerLeaseId)) return no();
  const found = await lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: cut.id, cut: true, failed });
  if (!found || crash && found.retry?.failedRunId !== crash.sourceRunId) return no();
  // The files first: a sandbox that still loads them answers the look only slowly.
  const nothingLeft = ended && await restartedWithEveryFile(input, Number.NaN, true) && await nothingLeftInSandbox(input.target, sessionId);
  // Without that proof only a turn that never ended is given up, when a restart cut it off, as before.
  const over = nothingLeft || cut.turn === "turn.started" && await restartedWithEveryFile(input, Number(cut.turnBegan ?? Number.NaN), false,
    cut.instance ? { db, companyId, agentId, sessionId, runId: cut.id, instance: cut.instance, start: runId } : undefined);
  if (!over) return no();
  if (failed && !await letGoOfUnsavedWarmSession({ companyId, runId: cut.id })) return no();
  const { id, provider, providerLeaseId } = lease;
  return { ...found, cutRunId: cut.id, ...(over === "reaped" ? { reapedOn: { id, provider, providerLeaseId } } : {}), ...(nothingLeft ? { ended: { ...await howTurnWasEnded(db, companyId, cut.id), ...(failed ? { failed } : {}) } } : {}) };
}

/** No start stands there that a person's Stop ended and of which nobody can say that it did nothing: what it left isn't opened. */
async function nothingUnknownBehind(db: Db, { companyId, agentId, issueId, sessionId }: Session, starts: { id: string; status: string }[]): Promise<boolean> {
  for (const start of starts) {
    if (start.status === "cancelled" && !await stoppedStartDidNothing(db, { companyId, agentId, issueId, normalizedSessionId: sessionId, runId: start.id })) return false;
  }
  return true;
}

const OPENING_REFUSED = ["native_continuation_requires_reconciliation", "native_checkpoint_resume_refused", "runner_harness_state_mismatch"], MOST_TRIES = 2;

/** The Runner's own state in the sandbox isn't one that a start can open: the Runner had not put it in order when it ended. No answer: nobody knows. */
async function runnerLeftOpen(target: AdapterExecutionTarget | null | undefined, sessionId: string): Promise<boolean> {
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return false;
  const left = await inspectSandboxSessionRunner({ runner: target.runner, stateDirectory: remoteRunnerStateDirectory(target.remoteCwd, sessionId) });
  return left !== null && !(left.state?.lifecycle === "suspended" && left.state.settled);
}

/** The runs that already went back behind this turn, and those that were refused after it without going back. */
async function triesBehind(db: Db, input: { companyId: string; agentId: string; issueId: string; turnRunId: string; refused: string[] }) {
  return db.select({ errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, actedFor: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId), eq(boundRunIssueIdSql(), input.issueId),
    or(sql`${heartbeatRuns.runnerProfileJson}#>'{${sql.raw(LAST_SAVED_TURN_KEY)},missingRunIds}' @> ${JSON.stringify([input.turnRunId])}::jsonb`,
      input.refused.length ? inArray(heartbeatRuns.id, input.refused) : undefined)));
}

/** Since when the sandbox is up, by this server's clock and the sandbox's own uptime: two clocks need not agree for that. NaN: nobody knows. */
async function upSince(target: AdapterExecutionTarget | null | undefined): Promise<number> {
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return Number.NaN;
  const asked = Date.now();
  const uptime = await target.runner.execute({ command: "cat", args: ["/proc/uptime"], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  return uptime?.exitCode === 0 && !uptime.timedOut && /^\d+(\.\d+)?\s/.test(uptime.stdout) ? asked - Number.parseFloat(uptime.stdout) * 1000 : Number.NaN;
}

type CutTurn = NonNullable<Parameters<typeof sandboxRunnerEndForTurn>[2]> & { agentId: string; /** The run that asks. */ start: string };

/** Ends what the cut turn's own Runner left at work, and nobody else's: that run has to be over, settled as a failure and without an owner. False: that isn't proved, and nothing goes back. */
async function stopCutRunner(runner: Parameters<typeof sandboxRunnerEndForTurn>[0], runtimeRoot: string, { db, companyId, agentId, sessionId, runId, start }: CutTurn, providerLeaseId: string | null) {
  return retireSandboxRunnerPortHolders({ db, companyId, agentId, runId: start, runner, runtimeRoot, ownSessionRoot: "", providerLeaseId,
    only: { sessionDirectory: createHash("sha256").update(sessionId).digest("hex"), runId }, retireInProcess: async () => false }).then(() => true, error => {
    logger.warn({ ...boundedErrorFields(error), runId: start, cutRunId: runId }, "could not prove that the cut turn's Runner has ended");
    return false;
  });
}

/** How long a start waits until the disk is whole, and how often it asks. */
const DISK_WAIT_MS = 60_000, DISK_LOOK_EVERY_MS = 3_000;
/** The provider names no restart, or this server stopped the sandbox itself, and "loading" can't be believed then: while the sandbox answers, it has this long to load its files. 5.8 GB took 67 s (December 30, 2026). */
const UNNAMED_DISK_WAIT_MS = 300_000;

/**
 * This sandbox started again after the turn began, or on the same boot every Runner of it was proved to have ended ("reaped"), and every file is there. One that stopped while its
 * disk was still being loaded comes back without most of its files and without an error. Said nothing about them: nobody knows.
 * "loading": every file reads right, only slowly, and a program that starts now can fall. That is worth a short wait, not more.
 */
async function restartedWithEveryFile({ lease, environment, target, inspect, signal }: Pick<Parameters<typeof crashedTurn>[1], "lease" | "environment" | "target" | "inspect" | "signal">,
  turnBegan: number, /** This server stopped it itself: no restart has to be shown. */ stopped = false,
  /** The turn that was cut: a receipt that its Runner and tools have ended counts as well as a restart. */ cut?: CutTurn): Promise<boolean | "reaped"> {
  // The provider's record does not name every restart: it misses those in the first seconds after a wake. It then says "loading"
  // for files that are gone for good. "whole" is right either way.
  let named = false, restarted = stopped, silent = 0, unseen = 0;
  for (const began = Date.now(); ;) {
    const seen = await Promise.resolve(inspect?.({ environment, lease })).catch(() => undefined);
    // Only two such looks run at once for all starts of this server, and a sandbox that loads its files is slow: one without an answer says nothing yet.
    if (!seen && ++unseen < 3) { await delay(DISK_LOOK_EVERY_MS, undefined, { signal }); continue; }
    if (!seen || seen.providerLeaseId !== lease.providerLeaseId || seen.state !== "active") return false;
    const { lastReboot, files } = record(seen);
    const { at, observedAt } = record(lastReboot);
    // How long ago it was, by the provider's two times. Never its clock with this server's.
    named ||= Date.now() - Math.max(0, Date.parse(String(observedAt)) - Date.parse(String(at))) > turnBegan;
    if (!named && !restarted) {
      const up = await upSince(target);
      if (Number.isNaN(up) && ++unseen < 3) { await delay(DISK_LOOK_EVERY_MS, undefined, { signal }); continue; }
      // A provider can hand out a machine that already ran before the turn began. Then the boot's own ID says whether it is a new one.
      if (!(up > turnBegan)) {
        if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return false;
        // Such a receipt counts only in the very sandbox that this start holds, and with every file in place.
        const same = !target.runnerTask && lease.providerLeaseId && (!target.leaseId || target.leaseId === lease.id)
          && target.sandboxLeaseAcquisition?.outcome === "resumed" && target.sandboxLeaseAcquisition.providerLeaseId === lease.providerLeaseId;
        const runtimeRoot = posix.join(target.remoteCwd, ".paperclip-runtime", "paperclip-runner"), turn = same && files === "whole" ? cut : undefined;
        const proof = await sandboxRunnerEndForTurn(target.runner, runtimeRoot, turn);
        // Nobody may have stopped that Runner yet. Every start does so before it opens anything (retireSandboxRunnerPortHolders); this one needs the receipt already for its choice.
        if (!proof && turn && await stopCutRunner(target.runner, runtimeRoot, turn, lease.providerLeaseId)) return await sandboxRunnerEndForTurn(target.runner, runtimeRoot, turn) === "reaped" && "reaped";
        if (proof !== "restarted") return proof;
      }
      restarted = true;
    }
    unseen = 0;
    // A receipt proves the stop, not the files. So "loading" is waited for, never believed, unless the provider names a restart.
    const waited = Date.now() + DISK_LOOK_EVERY_MS - began;
    if (files !== "loading" || waited > (named ? DISK_WAIT_MS : UNNAMED_DISK_WAIT_MS)) return files === "whole" || files === "loading" && named;
    if (waited > DISK_WAIT_MS && (silent = Number.isNaN(await upSince(target)) ? silent + 1 : 0) > 1) return false;
    await delay(DISK_LOOK_EVERY_MS, undefined, { signal });
  }
}

/** The conversation can hold what was read with that person's access. The words count too, not only who sent them on. */
export async function actsForTheSamePerson(db: Db, input: { companyId: string; runId: string; context: Record<string, unknown>; requireCommentsOn?: string }, actedFor: string | null): Promise<boolean> {
  const { companyId, runId, context } = input;
  const [run] = await db.select({ actsFor: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!run || run.actsFor !== actedFor) return false;
  const ids = [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId])].filter((id): id is string => typeof id === "string" && id.length > 0);
  if (!ids.length) return true;
  const written = await db.select({ by: issueComments.authorUserId }).from(issueComments).where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, ids),
    input.requireCommentsOn ? eq(issueComments.issueId, input.requireCommentsOn) : undefined));
  return (!input.requireCommentsOn || written.length === ids.length) && written.every(({ by }) => by === null || by === actedFor);
}

/** The decision of `crashedTurn`, once the start has found nothing else that asks for a new conversation. */
export async function goOnFromCrashedTurn(db: Db, input: Session & { runId: string }, found: Exclude<Awaited<ReturnType<typeof crashedTurn>>, "given_up" | "again" | null>): Promise<boolean> {
  const { from, cutRunId, reapedOn, ...turns } = found;
  return bindLastSavedTurn(db, { ...input, lostRunId: cutRunId }, { ...turns, sandbox: reapedOn ? "reaped" : turns.retry?.failedRunId === cutRunId ? "unconfirmed" : "restarted" }, from, reapedOn);
}

/** Writes the decision into the run that goes on. It is said once the conversation has opened (missing-turns-handoff.fork.ts). */
async function bindLastSavedTurn(db: Db, input: { companyId: string; agentId: string; issueId: string; runId: string; /** The newest turn that is lost. */ lostRunId: string },
  turns: Omit<LastSavedTurnPin, "schema" | "lostRunId">, from: "store" | "server", reapedOn?: Allocation): Promise<boolean> {
  const { companyId, agentId, runId } = input, pin: LastSavedTurnPin = { schema: "paperclip.last-saved-turn.v1", lostRunId: input.lostRunId, ...turns };
  const bind = (writer: Pick<Db, "update">) => writer.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ [LAST_SAVED_TURN_KEY]: pin })}::jsonb` })
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "running"]))).returning({ id: heartbeatRuns.id });
  // Another server needs a lease before it starts anything in this sandbox. So whether this start still holds it alone is asked together with the decision, under the lock that
  // every acquisition takes. Somebody else in it, and the look at its Runners says nothing any more.
  const [bound] = reapedOn ? await db.transaction(async tx => {
    const { provider, providerLeaseId } = reapedOn;
    if (!provider || !providerLeaseId || !await lockLeaseAllocation(tx, { companyId, provider, providerLeaseId }, "try")) return [];
    const [own, other] = await tx.select({ id: environmentLeases.id, run: environmentLeases.heartbeatRunId,
      active: sql<boolean>`${environmentLeases.status} = 'active' and ${environmentLeases.releasedAt} is null
        and (${environmentLeases.expiresAt} is null or ${environmentLeases.expiresAt} > clock_timestamp())` }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, provider), eq(environmentLeases.providerLeaseId, providerLeaseId),
      inArray(environmentLeases.status, [...SANDBOX_ALLOCATION_HOLDER_STATUSES]))).limit(2).for("share");
    return other || !own?.active || own.id !== reapedOn.id || own.run !== runId ? [] : bind(tx);
  }) : await bind(db);
  if (!bound) return false;
  await appendHeartbeatRunEvent(db, { companyId, runId, agentId, eventType: "native.last_saved_turn.selected", stream: "system", level: "warn",
    message: pin.ended?.failed ? "The last turn failed, and it is in no save. The conversation goes on from the last saved turn."
      : pin.ended ? "The last turn was ended before it was finished, and it is in no save. The conversation goes on from the last saved turn." : pin.sandbox === "unconfirmed" ? "The last submission was not confirmed. The conversation goes on from the save before it."
      : pin.cutOff ? "The line to the last turn's sandbox broke in the middle of it, and it is in no save. The conversation goes on from the last saved turn." : pin.sandbox === "reaped" ? "The last turn was cut off, and its processes have ended. The conversation goes on from the last saved turn."
      : pin.sandbox === "restarted" ? "The sandbox stopped in the middle of the last turn. The conversation goes on from the last saved turn."
      : "The last turn was not saved and its sandbox can't be used any more. The conversation goes on from the last saved turn.",
    payload: { ...turns, from } });
  return true;
}

/** Once for each turn that is given up, however often the next one is tried. */
export async function tellPersonOfMissingTurns(db: Db, input: { companyId: string; issueId: string; runId: string }, pin: LastSavedTurnPin): Promise<void> {
  await tellPerson(db, { ...input, lostRunId: pin.lostRunId }, pin).catch(error => {
    logger.warn({ ...boundedErrorFields(error), runId: input.runId }, "could not say in the task that its conversation goes on from an earlier turn");
  });
}

/** A start that went back has said what the agent doesn't remember, and a new conversation begins after all: that one remembers nothing of the old one. */
async function tellPersonOfNewConversation(db: Db, input: { companyId: string; issueId: string; runId: string; lostRunId: string }): Promise<void> {
  await db.update(issueComments).set({ updatedAt: new Date(),
    body: sql`replace(regexp_replace(${issueComments.body}, ', but doesn’t remember what it did there[^.]*[.]', ' in a new conversation.'), 'goes on from your last saved turn.', 'goes on in a new conversation.')` })
    .where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), eq(issueComments.clientRequestId, `last-saved-turn:${input.lostRunId}`)))
    .catch(error => { logger.warn({ ...boundedErrorFields(error), runId: input.runId }, "could not say in the task that a new conversation begins after all"); });
}

/** Once for each turn that is given up, however often the next one is tried. A deleted notice stays deleted. */
async function tellPerson(db: Db, input: { companyId: string; issueId: string; runId: string; lostRunId: string }, pin: LastSavedTurnPin): Promise<void> {
  const { companyId, issueId, runId } = input, key = `last-saved-turn:${input.lostRunId}`;
  const [told] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), eq(issueComments.clientRequestId, key))).limit(1);
  if (told) return;
  const written = and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), ne(issueComments.authorType, "system"));
  const [answer] = await db.select({ at: issueComments.createdAt }).from(issueComments)
    .where(and(written, eq(issueComments.createdByRunId, input.lostRunId))).orderBy(desc(issueComments.createdAt)).limit(1);
  const [between] = answer ? await db.select({ id: issueComments.id }).from(issueComments).where(and(written, gt(issueComments.createdAt, answer.at))).limit(1) : [];
  const [notice] = await insertIssueComment(db, { companyId, issueId, authorType: "system", noSync: true, clientRequestId: key,
    body: lastSavedTurnPersonNotice(pin, between ? answer!.at : null), presentation: { kind: "system_notice", tone: "warning", detailsDefaultOpen: true }, metadata: { version: 1, sections: [] } });
  await logActivity(db, { companyId, actorType: "system", actorId: "system", action: "issue.comment_added", entityType: "issue", entityId: issueId,
    details: { commentId: notice!.id, source: "last_saved_turn", sourceRunId: runId } });
}
