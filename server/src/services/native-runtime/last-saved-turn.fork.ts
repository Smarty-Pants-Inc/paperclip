// Fork: which turn of a conversation can still be opened. A start that finds its last turn neither in its sandbox nor in a save
// used to open a new conversation, although the turn before was saved. It now goes back to the last saved turn, and
// everything that follows (the journal, the save, the messages the agent is shown) is chosen from there. The checks that open a
// save are the same as for any other: when they refuse it, the start does what it did before.
import { readFile } from "node:fs/promises";
import { join, posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, desc, eq, gt, inArray, isNotNull, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, environmentLeases, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { logger } from "../../middleware/logger.js";
import { logActivity } from "../activity-log.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import type { environmentRuntimeService } from "../environment-runtime.js";
import { lockLeaseAllocation } from "../environment-lease-handoff.js";
import { SANDBOX_ALLOCATION_HOLDER_STATUSES } from "../sandbox-stop-and-retain.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { cutOffTurn, itsSandboxesStandStill } from "./cut-off-turn.fork.js";
import { failedAtRunnerStageUpload, NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { sandboxRunnerEndForTurn } from "./sandbox-runner-port-holders.js";
import { conversationsGoBack, heardNothing, LAST_SAVED_TURN_KEY, lastSavedTurnPersonNotice, onlyAfterUnfinishedRun, runsPassedOver, type LastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import { refusedRunnerHasExited, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";
import { readKeptPiCrash } from "./native-terminal-hold.js";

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
export async function lastSavedTurn(db: Db, session: Session & { currentRunId: string; newestRunId: string; /** The newest turn never ended. */ cut?: boolean }):
  Promise<Pick<LastSavedTurnPin, "savedRunId" | "missingRunIds" | "openingRunIds" | "rememberedRunIds" | "answers" | "retry"> & { from: "store" | "server" } | null> {
  const runs = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, heardNothing, fellBeforeTurn, status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode, profile: heartbeatRuns.runnerProfileJson,
    phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId, leaseOwner: nativeRunFinalizations.leaseOwner,
    recoveryState: nativeRunFinalizations.recoveryState, journal: nativeRunnerCheckpoints.part, scope: nativeHarnessBackups.scopeDigest, manifest: nativeHarnessBackups.manifestSha256 })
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
  if (session.cut && record(record(record(record(newest.profile).nativeExecutionInput).session).lifecyclePolicy).mode !== "warm") return null;
  const copies = await copiesOfThisServer(record(newest.profile));
  const newestIndex = earlier.indexOf(newest);
  const opening = session.cut && earlier.slice(0, newestIndex).find(run =>
    !run.heardNothing && record(record(run.profile)[LAST_SAVED_TURN_KEY]).lostRunId === newest.id);
  let at = earlier.findIndex(run => run !== opening && (run.scope !== null || copies.includes(run.id)));
  let retry: LastSavedTurnPin["retry"];
  if (opening) {
    const pin = record(opening.profile)[LAST_SAVED_TURN_KEY] as LastSavedTurnPin;
    if (!opening.fellBeforeTurn || pin.schema !== "paperclip.last-saved-turn.v1" || (pin.sandbox !== "restarted" && pin.sandbox !== "reaped" && !pin.cutOff)
      || !Array.isArray(pin.missingRunIds) || !pin.missingRunIds.includes(newest.id)) return null;
    // Its Runner can save a different journal, even a shorter transcript. Use the original pair or neither.
    const original = earlier.findIndex(run => run.id === pin.savedRunId);
    if (original <= newestIndex || at >= 0 && at < original) return null;
    let manifest = earlier[original]!.manifest;
    if (opening.scope) {
      // Older servers could publish the opening over the save. Only its immediate predecessor in this scope qualifies.
      const [prior, other] = await db.select({ runId: nativeHarnessBackups.runId, manifest: nativeHarnessBackups.manifestSha256,
        at: nativeHarnessBackups.updatedAt }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, session.companyId),
        eq(nativeHarnessBackups.issueId, session.issueId), eq(nativeHarnessBackups.scopeDigest, opening.scope), eq(nativeHarnessBackups.status, "superseded")))
        .orderBy(desc(nativeHarnessBackups.updatedAt)).limit(2);
      if (prior?.runId !== pin.savedRunId || other?.at.getTime() === prior.at.getTime()) return null;
      manifest = prior.manifest;
    } else if (at !== original) return null;
    retry = { failedRunId: opening.id, ...(manifest ? { manifestSha256: manifest } : {}) };
    at = original;
  }
  const saved = earlier[at];
  // A start that went back and was refused saves the place that it went back to. What was missing there still is.
  const place = saved?.heardNothing ? record(saved.profile)[LAST_SAVED_TURN_KEY] as LastSavedTurnPin | undefined : undefined;
  const carried = place ? runsPassedOver(place).filter(id => !place.rememberedRunIds?.includes(id)) : [];
  const missing = earlier.filter((run, i) => i < at || carried.includes(run.id));
  if (!saved || !missing.includes(newest) || !saved.journal || saved.runtimeMode !== "native") return null;
  // The run to resume is looked for by when it was made (findNativeSessionResumeRun).
  const remembered = earlier.slice(at + 1).filter(run => run.createdAt >= saved.createdAt && !missing.includes(run)).map(run => run.id);
  // Every turn that is given up is over and settled. One that still has an owner or a recovery is theirs.
  // Behind one that a person stopped it goes on as it did before.
  if (missing.some(run => run.runtimeMode !== "native" || !["succeeded", "failed", "interrupted", "timed_out"].includes(run.status)
    || run.leaseOwner !== null || run.recoveryState !== null && !(run.recoveryState === "blocked" && run.phase === "terminal_failure"))) return null;
  // An answered turn, or one that is known to be cut (crashedTurn below).
  if (session.cut ? newest.resultId : newest.phase !== "committed" || !newest.resultId) return null;
  // A session can have replaced its conversation since that save. The one that was given up on purpose stays given up.
  const conversation = (run: typeof newest) => record(record(run.profile).sessionCheckpoint).providerSessionId;
  if (typeof conversation(saved) !== "string" || conversation(saved) !== conversation(newest)
    || opening && conversation(opening) != null && conversation(opening) !== conversation(saved)) return null;
  // All the runs must be settled, but only the missing turns need a handoff.
  const missingRunIds: string[] = [], openingRunIds: string[] = [];
  for (const run of missing) {
    if (session.cut && run !== newest && run.fellBeforeTurn) openingRunIds.push(run.id);
    else missingRunIds.push(run.id);
  }
  return { savedRunId: saved.id, missingRunIds: [...missingRunIds, ...remembered],
    ...(openingRunIds.length ? { openingRunIds } : {}), ...(remembered.length ? { rememberedRunIds: remembered } : {}),
    answers: missing.filter(run => run.resultId && !run.heardNothing).length,
    ...(retry ? { retry } : {}), from: saved.scope !== null || retry?.manifestSha256 ? "store" : "server" };
}

type Inspect = ReturnType<typeof environmentRuntimeService>["inspectRunLeaseAllocation"];
type Allocation = Pick<EnvironmentLease, "id" | "provider" | "providerLeaseId">;

/**
 * Called once by a start, when its sandbox is known and before it chooses the run it follows: the place for a conversation whose
 * newest turn was answered or cut in ANOTHER sandbox than this start's. It goes back behind a turn that the line to its sandbox cut off
 * (cut-off-turn.fork.ts): nobody can save that one any more, whoever still holds its session. Only for the person it acted for, as in crashedTurn.
 * Behind an answered turn nothing goes back there yet: a new conversation begins, as before.
 */
export async function goBackToLastSavedTurn(db: Db, input: Session & { runId: string; createdAt: Date; context: Record<string, unknown>; target: AdapterExecutionTarget | null | undefined;
  inspect?: Inspect; /** The agent's files are prepared; that closes the same session. */ prepared?: Promise<unknown>; signal?: AbortSignal }): Promise<void> {
  const { companyId, agentId, issueId, sessionId, runId, target } = input;
  const box = target?.kind === "remote" && target.transport === "sandbox" && !target.runnerTask ? target.sandboxLeaseAcquisition?.providerLeaseId : undefined;
  if (!box) return;
  // A start that went back before this one, and that fell or was refused, is no turn.
  const newest = await newestRealTurn(db, { companyId, agentId, issueId, sessionId, runId });
  if (newest?.driver !== "pi_rpc") return;
  const cut = await cutOffTurn(db, { companyId, issueId, runId: newest.id, folder: target?.kind === "remote" ? target.remoteCwd : null });
  if (!cut || cut.leases.some(lease => lease.providerLeaseId === box)) return;
  const look = () => lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: newest.id, cut: true });
  if (!await look() || !await actsForTheSamePerson(db, input, cut.actedFor)) return;
  await input.prepared?.catch(() => undefined);
  // Last of all, so that nothing takes time between this look and the decision.
  const sandbox = await itsSandboxesStandStill(db, cut, input.inspect, runId, input.signal);
  if (!sandbox) return;
  const found = await look();
  if (!found) return;
  // Waiting for the old box can take a minute. Recheck the live wake and the source.
  const [current] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!current
    || !await actsForTheSamePerson(db, { ...input, requireCommentsOn: issueId, context: current.context ?? {} }, cut.actedFor)) return;
  const latest = await newestRealTurn(db, input);
  if (latest?.id !== newest.id || latest.turn !== "turn.started" || latest.actedFor !== cut.actedFor) return;
  input.signal?.throwIfAborted();
  const { from, ...turns } = found;
  await bindLastSavedTurn(db, { companyId, agentId, issueId, runId, lostRunId: newest.id }, { ...turns, sandbox, cutOff: true }, from);
}

/** How a turn ends. When only the connection to its Runner broke, this server writes a "turn.failed" itself, in the Runner's name: that is no end. */
const TURN_EVENTS = ["turn.started", "turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"];
export const lastTurnEvent = sql<string | null>`(select turn.event_type from heartbeat_run_events turn where turn.company_id = heartbeat_runs.company_id and turn.run_id = heartbeat_runs.id
  and turn.event_type in (${sql.join(TURN_EVENTS.map(type => sql`${type}`), sql`, `)})
  and coalesce(turn.payload#>>'{error,code}', turn.payload#>>'{prpEvent,payload,error,code}', '') <> ${ONLY_THE_CONNECTION} order by turn.seq desc limit 1)`;

/**
 * Whether nothing says yet that the turn before this start was given up, and it has to be looked at: a person stopped the start that
 * went back behind it, it fell before its turn, or the history store refused it. What follows counts as an ordinary start, and nobody would name the turn that is missing.
 */
export async function turnBeforeWantsALook(db: Db, { companyId, agentId, issueId, runId }: { companyId: string; agentId: string; issueId: string; runId: string }): Promise<boolean> {
  // Pick the ID before opening a saved profile or checking the turn's events, in the same snapshot.
  const latest = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, agentId),
      ne(heartbeatRuns.id, runId), isNotNull(heartbeatRuns.startedAt))).orderBy(...ranLast).limit(1);
  const [before] = await db.select({ status: heartbeatRuns.status, heardNothing, fellBeforeTurn,
    unconfirmed: sql<boolean>`case when ${heartbeatRuns.status} = 'failed' and ${heartbeatRuns.driverKind} = 'pi_rpc'
      then ${submittedAt} is not null and not (${worked}) else false end`,
    wentBack: sql<boolean>`${heartbeatRuns.runnerProfileJson} ? ${LAST_SAVED_TURN_KEY}::text` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, latest));
  return before !== undefined && (before.heardNothing || before.fellBeforeTurn || before.unconfirmed || before.status === "cancelled" && before.wentBack === true);
}

/**
 * The newest real turn of this conversation before this run, by when it ran. A start that failed without a turn is none, and neither is one that
 * the history store refused before the agent heard anything, whether it went back or not: those stand in `refused`. A start that went back, worked
 * and then fell is a real turn. `turn` is its last word: "turn.started" when it never ended. Null: no run of the conversation had a turn.
 */
export async function newestRealTurn(db: Db, { companyId, agentId, issueId, sessionId, runId }: Session & { runId: string }) {
  const earlier = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, driver: heartbeatRuns.driverKind,
    actedFor: heartbeatRuns.responsibleUserId, instance: heartbeatRuns.runnerInstanceId, heardNothing,
    turn: lastTurnEvent,
    // Not the run's own start: that can wake a sandbox that slept, and it is up only since then.
    turnBegan: sql<string | null>`(select extract(epoch from turn.created_at) * 1000 from heartbeat_run_events turn where turn.company_id = heartbeat_runs.company_id
      and turn.run_id = heartbeat_runs.id and turn.event_type = 'turn.started' order by turn.seq desc limit 1)` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, sessionId), ne(heartbeatRuns.id, runId)))
    .orderBy(...ranLast).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const at = earlier.findIndex(run => run.turn !== null && !run.heardNothing);
  return at < 0 ? null : { ...earlier[at]!, refused: earlier.slice(0, at).filter(run => run.heardNothing).map(run => run.id) };
}

/**
 * The newest turn was cut off: the disk is whole and its Runner and tools have ended. That turn
 * never ended, it is in no save, and its Runner's files are cut off at any point, so nobody opens them. The run after it used to
 * ask for a new conversation, only because the turn before had not ended. This finds the last saved turn it can go on from
 * instead. Proof is a restart since the turn began, a new boot, or a verified reap of every Runner on this boot.
 * Only for the person the cut turn acted for, and never with a save that the server has already refused.
 * No file may be missing on its disk.
 *
 * A start that went back and failed before its turn, or before the agent heard anything, left the cut turn as the newest one. The next start decides again here, also
 * when the server kept the session for it. "given_up": nothing opens that conversation any more. "again": the newest turn was not
 * cut but answered and lost, a start went back behind it (goBackToLastSavedTurn), and the next one may do so once more.
 */
export async function crashedTurn(db: Db, input: Session & { runId: string; context: Record<string, unknown>; lease: EnvironmentLease; environment: Environment;
  target: AdapterExecutionTarget | null | undefined; inspect?: Inspect; signal?: AbortSignal }): Promise<Awaited<ReturnType<typeof lastSavedTurn>> & { cutRunId: string; reapedOn?: Allocation } | "given_up" | "again" | null> {
  const { companyId, agentId, issueId, sessionId, runId, context, lease } = input;
  const kept = context.forceFreshSession !== true;
  // A watchdog delivery can repeat the step of its own failed opening, never request a different conversation.
  const exact = context.requireSameSession === true;
  const crash = exact && kept ? await readKeptPiCrash(db, input) : null;
  if (exact && crash?.nativeSessionId !== sessionId) return null;
  if (!kept && !onlyAfterUnfinishedRun(context) || context.refusedBackupSourceRunId) return null;
  // Do not weaken fellBeforeTurn: submission is not proof of silence. The old Runner must be gone,
  // and both the journal and the files must come from the writer *before* the submission.
  if (!exact && !context.preTurnRetrySession) {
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
        && !await turnEndedWithEveryFile(input, Number(prior.submittedAt))) return null;
      return { savedRunId, cutRunId: failedRunId, missingRunIds: [failedRunId], answers: 0, from: "store",
        retry: { failedRunId, manifestSha256 } };
    }
  }
  // A start that failed without a turn, or that was refused before the agent heard anything, can stand between.
  const cut = await newestRealTurn(db, input);
  if (!cut || cut.driver !== "pi_rpc") return null;
  const tries = await triesBehind(db, { companyId, agentId, issueId, turnRunId: cut.id, refused: cut.turn === "turn.started" ? cut.refused : [] });
  // The server can keep the session for the run after a cut turn. That run is refused in a sandbox that started again.
  const no = async () => {
    if (exact || !tries.length) return null;
    await tellPersonOfNewConversation(db, { companyId, issueId, runId, lostRunId: cut.id });
    return "given_up" as const;
  };
  // A save that was refused stays refused. Another failure gets one more try. Then the message is answered in a new conversation.
  // The Runner's own files refused on their way into the sandbox say nothing about the save, and a new conversation needs them as well.
  if (tries.filter(run => !failedAtRunnerStageUpload(run)).length >= MOST_TRIES || tries.some(run => run.errorCode !== null && OPENING_REFUSED.includes(run.errorCode))
    || !await actsForTheSamePerson(db, input, cut.actedFor)) return no();
  if (cut.turn !== "turn.started") return tries.length && !kept ? "again" : null;
  // Not a turn that a person stopped.
  if (!cut.startedAt || !["failed", "interrupted", "timed_out"].includes(cut.status)) return no();
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, cut.id)));
  // The line cut it off, and this start has another sandbox: it goes back once it chooses the run it follows (goBackToLastSavedTurn). So nobody
  // has to ask for a new conversation, and a second try may do the same.
  if (leases.length && leases.every(held => held.providerLeaseId !== lease.providerLeaseId)
    && await cutOffTurn(db, { companyId, issueId, runId: cut.id, folder: input.target?.kind === "remote" ? input.target.remoteCwd : null })
    && await lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: cut.id, cut: true })) return kept && !tries.length ? null : "again";
  if (!leases.length || leases.some(held => held.providerLeaseId !== lease.providerLeaseId)) return no();
  const found = await lastSavedTurn(db, { companyId, agentId, issueId, sessionId, currentRunId: runId, newestRunId: cut.id, cut: true });
  if (!found || crash && found.retry?.failedRunId !== crash.sourceRunId) return no();
  const ended = await turnEndedWithEveryFile(input, Number(cut.turnBegan ?? Number.NaN),
    cut.instance ? { db, companyId, sessionId, runId: cut.id, instance: cut.instance } : undefined);
  if (!ended) return no();
  const { id, provider, providerLeaseId } = lease;
  return { ...found, cutRunId: cut.id, ...(ended === "reaped" ? { reapedOn: { id, provider, providerLeaseId } } : {}) };
}

const OPENING_REFUSED = ["native_continuation_requires_reconciliation", "native_checkpoint_resume_refused", "runner_harness_state_mismatch"], MOST_TRIES = 2;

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

/** How long a start waits until the disk is whole, and how often it asks. */
const DISK_WAIT_MS = 60_000, DISK_LOOK_EVERY_MS = 3_000;
/** The provider names no restart, and "loading" can't be believed then: while the sandbox answers, it has this long to load its files. 5.8 GB took 67 s (December 30, 2026). */
const UNNAMED_DISK_WAIT_MS = 300_000;

/**
 * The sandbox restarted or its Runners were reaped, and every file is there. One that stopped while its
 * disk was still being loaded comes back without most of its files and without an error. Said nothing about them: nobody knows.
 * "loading": every file reads right, only slowly, and a program that starts now can fall. That is worth a short wait, not more.
 */
async function turnEndedWithEveryFile({ lease, environment, target, inspect, signal }: Pick<Parameters<typeof crashedTurn>[1], "lease" | "environment" | "target" | "inspect" | "signal">,
  turnBegan: number, cut?: Parameters<typeof sandboxRunnerEndForTurn>[2]): Promise<boolean | "reaped"> {
  // The provider's record does not name every restart: it misses those in the first seconds after a wake. It then says "loading"
  // for files that are gone for good. "whole" is right either way.
  let named = false, restarted = false, silent = 0, unseen = 0;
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
        // No submission-only retries, loading disks or different allocations on a reap receipt.
        const resumed = !target.runnerTask && lease.providerLeaseId && (!target.leaseId || target.leaseId === lease.id)
          && target.sandboxLeaseAcquisition?.outcome === "resumed"
          && target.sandboxLeaseAcquisition.providerLeaseId === lease.providerLeaseId;
        const proof = await sandboxRunnerEndForTurn(target.runner, posix.join(target.remoteCwd, ".paperclip-runtime", "paperclip-runner"),
          resumed && files === "whole" ? cut : undefined);
        if (proof !== "restarted") return proof;
      }
      restarted = true;
    }
    unseen = 0;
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
  const sandbox = reapedOn ? "reaped" : turns.retry?.failedRunId === cutRunId ? "unconfirmed" : "restarted";
  return bindLastSavedTurn(db, { ...input, lostRunId: cutRunId }, { ...turns, sandbox }, from, reapedOn);
}

/** Writes the decision into the run that goes on. It is said once the conversation has opened (missing-turns-handoff.fork.ts). */
async function bindLastSavedTurn(db: Db, input: { companyId: string; agentId: string; issueId: string; runId: string; /** The newest turn that is lost. */ lostRunId: string },
  turns: Omit<LastSavedTurnPin, "schema" | "lostRunId">, from: "store" | "server", reapedOn?: Allocation): Promise<boolean> {
  const { companyId, agentId, runId } = input, pin: LastSavedTurnPin = { schema: "paperclip.last-saved-turn.v1", lostRunId: input.lostRunId, ...turns };
  const bind = (writer: Pick<Db, "update">) => writer.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ [LAST_SAVED_TURN_KEY]: pin })}::jsonb` })
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "running"]))).returning({ id: heartbeatRuns.id });
  // Another server needs a lease before launch. Serialize the final holder check and pin with
  // acquisitions, not the remote probes. A handoff or another holder invalidates the inventory.
  const [bound] = reapedOn ? await db.transaction(async tx => {
    const { provider, providerLeaseId } = reapedOn;
    if (!provider || !providerLeaseId || !await lockLeaseAllocation(tx, { companyId, provider, providerLeaseId }, "try")) return [];
    const [own, other] = await tx.select({ id: environmentLeases.id, run: environmentLeases.heartbeatRunId,
      active: sql<boolean>`${environmentLeases.status} = 'active' and ${environmentLeases.releasedAt} is null
        and (${environmentLeases.expiresAt} is null or ${environmentLeases.expiresAt} > clock_timestamp())` }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.provider, provider), eq(environmentLeases.providerLeaseId, providerLeaseId),
      inArray(environmentLeases.status, [...SANDBOX_ALLOCATION_HOLDER_STATUSES]))).limit(2).for("share");
    if (other || !own?.active || own.id !== reapedOn.id || own.run !== runId) return [];
    return bind(tx);
  }) : await bind(db);
  if (!bound) return false;
  await appendHeartbeatRunEvent(db, { companyId, runId, agentId, eventType: "native.last_saved_turn.selected", stream: "system", level: "warn",
    message: pin.sandbox === "unconfirmed" ? "The last submission was not confirmed. The conversation goes on from the save before it."
      : pin.cutOff ? "The line to the last turn's sandbox broke in the middle of it, and it is in no save. The conversation goes on from the last saved turn."
      : pin.sandbox === "reaped" ? "The last turn was cut off and its processes have ended. The conversation goes on from the last saved turn."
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
    body: sql`regexp_replace(${issueComments.body}, ', but doesn’t remember what it did there[^.]*[.]', ' in a new conversation.')` })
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
