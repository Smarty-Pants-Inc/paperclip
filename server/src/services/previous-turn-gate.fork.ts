import { and, asc, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { PluginEnvironmentLeaseObservation } from "@paperclipai/plugin-sdk";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { nativeTurnState } from "./execution-blocker.js";
import { fenceSourceWorkspace } from "./fresh-continuation-fallback.js";
import { turnWasDispatchedSql } from "./heartbeat/restart-interrupted-turn.js";
import { failedWriterSaveIsSystems, failedWriterWorkspaceSave, pendingFailedWriterCapture, stoppedWriterOwesSave } from "./native-runtime/native-failed-workspace-recovery.js";
import { lastTurnEvent } from "./native-runtime/ended-turn-unsaved.fork.js";
import { hasNativeExecutionStartEvidence } from "./native-runtime/native-execution-start-evidence.js";
import { PreviousTurnAtWorkError, PREVIOUS_TURN_AT_WORK_CODE, PREVIOUS_TURN_PENDING_CODE, PREVIOUS_TURN_STOP_AFTER_WAITS,
  PREVIOUS_TURN_UNPROVEN_AFTER_MS, PREVIOUS_TURN_WAIT_CODES, RETRY_SANDBOX_STOP_ORDERED_CODE, waitedForTurnsMs } from "./previous-turn-wait.fork.js";
import { nativeManualAdmissionHoldsExecution } from "./native-runtime/native-runner-ownership.js";
import { readRemoteWorkspaceWriterHold, remoteWorkspaceHoldRefusesStart } from "./remote-workspace-writer-hold.js";
import { hasRemoteTerminationReceipt, remoteExecutionHasStopped } from "./remote-execution-termination.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, STOPPED_BY_RETRY_KEY } from "./reusable-sandbox-kept-marker.js";
import { readUpSince, restartNamedAfter } from "./native-runtime/last-saved-turn.fork.js";
import { readSandboxOpenInDoubt } from "./sandbox-open-in-doubt.fork.js";
import { prepareUnconfirmedSourceSandboxStop } from "./sandbox-stop-and-retain.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { lastSaveFallbackDue } from "./workspace-recovery-fallback.js";

type Lease = typeof environmentLeases.$inferSelect;
type Runtime = ReturnType<typeof import("./environment-runtime.js").environmentRuntimeService>;

/** How a start looks at the sandboxes of earlier turns. Nothing here wakes one. */
export function looksAtSandboxes(runtime: Runtime, environments: Pick<ReturnType<typeof import("./environments.js").environmentService>, "getById" | "getCompanyLeaseById">) {
  const stored = async (row: Lease) => {
    const environment = row.environmentId ? await environments.getById(row.environmentId) : null;
    const lease = environment && await environments.getCompanyLeaseById(row.companyId, row.id);
    return environment && lease ? { environment, lease } : null;
  };
  return {
    inspect: async (row: Lease) => { const at = await stored(row); return at ? runtime.inspectRunLeaseAllocation?.(at) : undefined; },
    upSince: async (row: Lease) => { const at = await stored(row).catch(() => null); return at ? readUpSince(command => runtime.execute({ ...at, ...command })) : Number.NaN; },
  };
}
/** `leases`: the last lease on each sandbox of that turn, its own or the one of a later start that took the sandbox over. `taken`: of these, the
 * ones where that later start is at work or has answered. The sandbox is its own now: no order to stop goes there, and no mark. */
type Turn = { id: string; agentId: string; leases: Lease[]; taken: Set<string>; saved: boolean; gaveUp: boolean;
  /** When the turn began, by this server's clock. */
  began: number;
  /** The server opened its stopped sandbox again, and nobody has confirmed a stop since: the old receipt is no proof (sandbox-open-in-doubt.fork.ts). */
  openInDoubt: boolean };
const ENDED_STATUSES = ["failed", "cancelled", "interrupted", "timed_out"];
/** A start that found the folder held waits under this code (workspace-preparation.ts). */
const FOLDER_HELD_CODE = "workspace_busy";
/** What an order to stop can still be given to. Every other row was replaced or is over. */
const STOPPABLE_STATUSES = ["active", "released", "retained", "pending_cleanup"];

/**
 * Asked before any start takes a folder or a sandbox, a Retry as well as a message: can an earlier turn of this task still be at work?
 * Its run is written off, and neither that nor a sandbox that somebody replaced says that the turn has ended. It counts whichever agent
 * worked there: a task can be given to another one in the meantime.
 *
 * Such a sandbox is asked to stop after 90 seconds, and keeps its disk. The start goes on once the stop is confirmed. Without that it
 * goes on after about an hour, whether that turn's files are saved or not: it can work on after its last save. Until then this throws, and
 * the same start is planned again (previous-turn-wait.fork.ts).
 *
 * A sandbox that is destroyed, or that started again after the turn had begun, has nothing of it at work any more. The second one is no case
 * for this at all: the start goes on in it, from the last saved turn (last-saved-turn.fork.ts).
 *
 * A folder with unsaved files is then taken from that turn, as when a person's Retry leaves them: the task goes on from its last save,
 * and the unsaved files stay where they are, recorded on the folder. Not before the rescue of these files has ended or given up, also when
 * it isn't written down yet: until then the start finds the folder held, and waits for it. That wait has the same end, about an hour.
 *
 * That sandbox is never started again: a provider can keep the programs of a stopped one, and a wake would let the old turn go on beside
 * the new one. So the new turn gets a sandbox of its own.
 *
 * Says whether such a turn was there, whether its files are saved, and whether it was this agent's. Its conversation has no end that a new
 * turn could go on from, so the same agent opens a new one, and says so where files are missing. Another agent keeps its own conversation.
 */
export async function settlePreviousTurn(db: Db, input: {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">; issueId: string; waits: number;
  /** The provider's own look at a sandbox. */
  inspect: (lease: Lease) => PluginEnvironmentLeaseObservation | undefined | Promise<PluginEnvironmentLeaseObservation | undefined>;
  /** Since when a sandbox is up that the provider sees at work. NaN: nobody knows. */
  upSince: (lease: Lease) => Promise<number>;
  /** Asks the provider now to carry out a stop that was ordered. */
  sendStop: (lease: Lease) => Promise<boolean>;
}): Promise<false | { saved: boolean; ownTurn: boolean }> {
  const { run, issueId, waits } = input, { companyId } = run;
  const authority = await folderAuthority(db, companyId, issueId);
  const holderId = authority?.writerRunId && authority.writerRunId !== run.id ? authority.writerRunId : null;
  // Its files are being rescued: the folder is free when that ends, by its own bound.
  if (holderId && await pendingFailedWriterCapture(db, { id: holderId, companyId })) return false;
  const turns: Turn[] = [], open: Turn[] = [];
  for (const turn of await unfinishedTurns(db, { companyId, issueId, exceptRunId: run.id, holderId })) {
    const now = await sandboxesNow(db, companyId, turn, input);
    if (now === "restarted") continue;
    turns.push(turn);
    if (now !== "stopped") open.push(turn);
  }
  if (!turns.length) return false;
  const unsaved = open.filter(turn => !turn.saved), waitFor = unsaved.length ? unsaved : open;
  const waited = (waiting: Turn[], codes?: readonly string[]) => waitedForTurnsMs(db, { companyId, issueId, turnIds: waiting.map(turn => turn.id), codes });
  const mayBeAtWork = open.length > 0 && await waited(open) < PREVIOUS_TURN_UNPROVEN_AFTER_MS;
  if (mayBeAtWork) {
    // A failed turn's rescue is written down by its own work, which hears of it here at the latest.
    if (waits === 0 && unsaved.length) await db.transaction(async tx => { for (const turn of unsaved) await notifyCancelledWorkspacePreservation(tx, { companyId, runId: turn.id }); });
    // Nobody finishes a turn that was given up. With its files saved, there is nothing to leave it time for.
    const order = waits >= PREVIOUS_TURN_STOP_AFTER_WAITS || !unsaved.length && open.every(turn => turn.gaveUp);
    let stopped = order;
    if (order) for (const turn of open) stopped = await stopNow(db, turn, run.id, input.sendStop) && stopped;
    if (!stopped) throw new PreviousTurnAtWorkError(waitFor.map(turn => turn.id), unsaved.length ? PREVIOUS_TURN_AT_WORK_CODE : order ? RETRY_SANDBOX_STOP_ORDERED_CODE : PREVIOUS_TURN_PENDING_CODE);
  } else if (open.length) {
    logger.warn({ runId: run.id, issueId, previousRunIds: open.map(turn => turn.id), saved: !unsaved.length }, "a start goes on although an earlier turn's sandbox was never proven to have stopped");
  }
  const holder = turns.find(turn => turn.id === holderId && !turn.saved);
  const waitIsOver = holder ? await waited([holder], [...PREVIOUS_TURN_WAIT_CODES, FOLDER_HELD_CODE]) >= PREVIOUS_TURN_UNPROVEN_AFTER_MS : true;
  const held = holder ? await db.transaction(async tx => {
    // The order in which every other owner of these rows takes them; the folder comes last, in the fence itself.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, holder.id))).for("update");
    const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, holder.id))).for("update");
    // Whoever writes the rescue down takes the same rows first, so this answer still holds when the folder is taken.
    if (!waitIsOver && source && await rescueGoesOn(tx as unknown as Db, source)) {
      await notifyCancelledWorkspacePreservation(tx, { companyId, runId: holder.id });
      return true;
    }
    if (source && ENDED_STATUSES.includes(source.status)) await fenceSourceWorkspace(tx as unknown as Db, source);
    return false;
  }) : false;
  if (held) {
    // The folder's own wait refuses a start outright behind a writer that has been silent for an hour. Nobody is to press for that: it waits here.
    const now = await folderAuthority(db, companyId, issueId);
    if (now && remoteWorkspaceHoldRefusesStart(await readRemoteWorkspaceWriterHold(db, { companyId, authority: now, runId: run.id })))
      throw new PreviousTurnAtWorkError([holder!.id], PREVIOUS_TURN_AT_WORK_CODE);
    return false;
  }
  for (const turn of turns) for (const lease of turn.leases) if (!turn.taken.has(lease.id)) await leaveSandbox(db, lease, run.id);
  return { saved: turns.every(turn => turn.saved), ownTurn: turns.some(turn => turn.agentId === run.agentId) };
}

/** Whether the server may still save these files, or go on from the last save by itself: the rescue isn't written down yet, it waits or is at
 * work, or it has given the files up and the server's own way on from the last save is still to come (workspace-recovery-fallback.ts). */
async function rescueGoesOn(tx: Db, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  if (await stoppedWriterOwesSave(tx, run)) return true;
  // A failed turn's only where that is the server's own work. Nobody else would ever write it down.
  if (await failedWriterWorkspaceSave(tx, run) === "owed") return failedWriterSaveIsSystems(tx, run);
  const [hold] = await tx.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.fingerprint, `native-workspace:${run.id}`)))
    .orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
  // Once a person has gone on without these files, or the server has, nobody brings them any more.
  if (!hold || hold.evidence.explicitUserContinuation || hold.evidence.retainedSourceFallback) return false;
  const rescue = readSystemRecovery(hold.evidence);
  // Written down, and the work on it hasn't begun.
  if (!rescue) return true;
  return ["scheduled", "running", "awaiting_evidence"].includes(rescue.state) || lastSaveFallbackDue(hold.evidence, rescue);
}

async function folderAuthority(db: Db, companyId: string, issueId: string): Promise<RemoteWorkspaceAuthority | null> {
  const [bound] = await db.select({ metadata: executionWorkspaces.metadata }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).limit(1);
  try { return readRemoteWorkspaceAuthority(bound?.metadata); } catch { return null; }
}

/** This task's written-off turns that really began, never handed in a result, and are not known to have ended: the one that still holds the
 * folder, and any later than the task's last good turn, which had to pass here itself. A run that succeeded without a turn says nothing about them, for
 * example /new in a chat. A sandbox that can't be asked to stop any more, because another one took its place, is nothing to wait for. Whoever has a result is only being saved; the folder's own hold waits for that. */
async function unfinishedTurns(db: Db, input: { companyId: string; issueId: string; exceptRunId: string; holderId: string | null }): Promise<Turn[]> {
  const ofTask = and(eq(heartbeatRuns.companyId, input.companyId), sql`coalesce(${heartbeatRuns.nativeIssueId}::text,
    ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`);
  const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, folder: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,state}'`,
    began: sql<string | null>`(select extract(epoch from turn.created_at) * 1000 from heartbeat_run_events turn where turn.company_id = ${input.companyId}
      and turn.run_id = heartbeat_runs.id and turn.event_type = 'turn.started' order by turn.seq desc limit 1)`,
    noEnd: sql<boolean>`coalesce(${lastTurnEvent(input.companyId, sql`${heartbeatRuns.id}`)}, 'turn.started') = 'turn.started'`,
    // HQ gave it up itself. Whatever that failure is called: only its Runner can say that the turn has ended, or the end of that Runner's own
    // process. A turn that a person stopped has its own way to end (person-stop-result.ts).
    endUnheard: sql<boolean>`${heartbeatRuns.status} = 'failed' and ${heartbeatRuns.resultJson}->'personStop' is null
      and coalesce(${heartbeatRuns.errorCode}, '') not in ('native_runner_process_exited', 'native_provider_process_crashed')
      and coalesce(${lastTurnEvent(input.companyId, sql`${heartbeatRuns.id}`)}, 'turn.started') = 'turn.started'` })
    .from(heartbeatRuns).where(and(ofTask, ne(heartbeatRuns.id, input.exceptRunId),
      eq(heartbeatRuns.runtimeMode, "native"), inArray(heartbeatRuns.status, ENDED_STATUSES),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,state}' is not null`,
      // A start that fell before its turn has nothing at work: the next one may go on in the same sandbox and conversation.
      sql`(${turnWasDispatchedSql})`,
      sql`not exists (select 1 from ${nativeRunFinalizations} done where done.company_id = ${input.companyId} and done.run_id = ${heartbeatRuns.id} and done.result_id is not null)`,
      sql`(${heartbeatRuns.id}::text is not distinct from ${input.holderId}::text or not exists (select 1 from ${heartbeatRuns} good where good.company_id = ${input.companyId}
        and good.runtime_mode = 'native' and good.status = 'succeeded' and good.created_at > ${heartbeatRuns.createdAt}
        and exists (select 1 from heartbeat_run_events answered where answered.company_id = good.company_id and answered.run_id = good.id and answered.event_type = 'turn.started')
        and coalesce(good.native_issue_id::text, good.issue_id::text, good.context_snapshot->>'issueId') = ${input.issueId}))`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(20);
  if (!rows.length) return [];
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    inArray(environmentLeases.heartbeatRunId, rows.map(row => row.id))));
  const turns: Turn[] = [];
  // A later start can have taken the sandbox over and failed. Then the lease of that turn is over, with a receipt of a stop before the wake.
  const last = await lastLeases(db, input.companyId, leases), taken = await takenLeases(db, input.companyId, last, rows.map(row => row.id));
  for (const row of rows) {
    const own = [...new Map(leases.filter(lease => lease.heartbeatRunId === row.id).map(lease => last.get(sandboxOf(lease)) ?? lease).map(lease => [lease.id, lease])).values()];
    if (!own.some(lease => STOPPABLE_STATUSES.includes(lease.status)) || !await hasNativeExecutionStartEvidence(db, row)) continue;
    const saved = row.folder !== "prepared", known = await nativeTurnState(db, input.companyId, row.id);
    // Given up, and "ended" only because its sandbox was stopped or because nobody hears from it any more: it can still be at work in there.
    const openInDoubt = [...own, ...leases.filter(lease => lease.heartbeatRunId === row.id)].some(lease => readSandboxOpenInDoubt(lease.metadata) !== null);
    const state = known === "ended" && (row.endUnheard || openInDoubt && row.noEnd || await nativeManualAdmissionHoldsExecution(db, { companyId: input.companyId, runId: row.id })) ? "gave_up" : known;
    if (state !== "ended" || row.id === input.holderId && !saved) turns.push({ id: row.id, agentId: row.agentId, leases: own, taken, saved, gaveUp: state === "gave_up",
      began: Number(row.began ?? Number.NaN), openInDoubt });
  }
  return turns;
}

const sandboxOf = (lease: Pick<Lease, "provider" | "providerLeaseId">) => JSON.stringify([lease.provider, lease.providerLeaseId]);

async function lastLeases(db: Db, companyId: string, leases: Lease[]): Promise<Map<string, Lease>> {
  const ids = [...new Set(leases.flatMap(lease => lease.providerLeaseId ? [lease.providerLeaseId] : []))];
  const rows = ids.length ? await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), inArray(environmentLeases.providerLeaseId, ids)))
    .orderBy(asc(environmentLeases.acquiredAt), asc(environmentLeases.createdAt)) : [];
  return new Map(rows.map(lease => [sandboxOf(lease), lease]));
}

/** The sandboxes where a later start than these turns is at work, or has answered. One that fell there left nothing that an order to stop could end. */
async function takenLeases(db: Db, companyId: string, last: Map<string, Lease>, turnIds: string[]): Promise<Set<string>> {
  const later = [...last.values()].filter(lease => lease.heartbeatRunId && !turnIds.includes(lease.heartbeatRunId));
  if (!later.length) return new Set();
  const atWork = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    inArray(heartbeatRuns.id, later.map(lease => lease.heartbeatRunId!)), sql`${heartbeatRuns.status} not in (${sql.join(ENDED_STATUSES.map(status => sql`${status}`), sql`, `)})`));
  return new Set(later.filter(lease => atWork.some(run => run.id === lease.heartbeatRunId)).map(lease => lease.id));
}

/** `stopped`: nothing of that turn is at work any more, and its sandbox is not for the next one: a wake can bring the old programs back.
 * `restarted`: every one of its sandboxes started again after the turn had begun, so none of its programs is left to come back. That holds for
 * one that was stopped after that, too, where the provider names the restart. Each is asked once. No answer means that nobody knows. */
async function sandboxesNow(db: Db, companyId: string, turn: Turn, { inspect, upSince }: Pick<Parameters<typeof settlePreviousTurn>[1], "inspect" | "upSince">): Promise<"stopped" | "restarted" | "open"> {
  const allStopped = !turn.openInDoubt && turn.leases.every(lease => lease.heartbeatRunId === turn.id) && await remoteExecutionHasStopped(db, companyId, turn.id, { acceptStopped: true });
  let restarted = true, stopped = true;
  for (const lease of turn.leases) {
    const proven = allStopped || !turn.openInDoubt && hasRemoteTerminationReceipt(lease);
    const look = await Promise.resolve().then(() => inspect(lease)).catch(() => undefined);
    const seen = look && lease.providerLeaseId !== null && look.providerLeaseId === lease.providerLeaseId ? look : null;
    if (!proven && seen?.state !== "destroyed") stopped = false;
    restarted &&= seen !== null && seen.state !== "destroyed" && !turn.taken.has(lease.id)
      && (restartNamedAfter(seen, turn.began) || !proven && seen.state === "active" && await upSince(lease) > turn.began);
  }
  return restarted ? "restarted" : stopped ? "stopped" : "open";
}

/** The sandbox keeps its disk. The order goes out at once, and the clean-up repeats it until the provider confirms it. One that stands
 * is not given twice, only sent again. True once every sandbox of that turn is stopped. One that a later start has taken gets no order. */
async function stopNow(db: Db, turn: Turn, retryRunId: string, sendStop: (lease: Lease) => Promise<boolean>): Promise<boolean> {
  let stopped = true;
  for (const lease of turn.leases) if (STOPPABLE_STATUSES.includes(lease.status) && (turn.openInDoubt || !hasRemoteTerminationReceipt(lease))) {
    // The server's own work asks for that stop already, and takes the note away with the answer (sandbox-open-in-doubt-stop.fork.ts).
    if (turn.openInDoubt) { stopped = false; continue; }
    if (turn.taken.has(lease.id)) { stopped = false; continue; }
    // Nobody may have taken it since it was read either.
    const ordered = await prepareUnconfirmedSourceSandboxStop(db, lease, { [STOPPED_BY_RETRY_KEY]: { runId: retryRunId } }, sql`not exists (
      select 1 from environment_leases later join heartbeat_runs taker on taker.id = later.heartbeat_run_id and taker.company_id = later.company_id
      where later.company_id = ${lease.companyId} and later.id <> ${lease.id} and later.provider is not distinct from ${lease.provider}
        and later.provider_lease_id = ${lease.providerLeaseId} and later.acquired_at > ${lease.acquiredAt.toISOString()}::timestamptz
        and taker.status not in (${sql.join(ENDED_STATUSES.map(status => sql`${status}`), sql`, `)}))`);
    stopped = await sendStop(ordered ?? lease) && stopped;
  }
  return stopped;
}

/** No start takes that sandbox any more, and nothing removes it: its disk can hold what was never saved. */
async function leaveSandbox(db: Db, lease: Lease, runId: string): Promise<void> {
  if (!lease.providerLeaseId || (lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state === "destroyed") return;
  const mark = { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: { runId, recordedAt: new Date().toISOString() } };
  await db.update(environmentLeases).set({ updatedAt: new Date(), metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify(mark)}::jsonb` })
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
      sql`not coalesce(${environmentLeases.metadata} ? ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, false)`));
}
