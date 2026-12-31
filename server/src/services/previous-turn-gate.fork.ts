import { and, asc, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { PluginEnvironmentLeaseObservation } from "@paperclipai/plugin-sdk";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { nativeTurnState } from "./execution-blocker.js";
import { fenceSourceWorkspace } from "./fresh-continuation-fallback.js";
import { turnWasDispatchedSql } from "./heartbeat/restart-interrupted-turn.js";
import { pendingFailedWriterCapture } from "./native-runtime/native-failed-workspace-recovery.js";
import { lastTurnEvent } from "./native-runtime/ended-turn-unsaved.fork.js";
import { hasNativeExecutionStartEvidence } from "./native-runtime/native-execution-start-evidence.js";
import { PreviousTurnAtWorkError, PREVIOUS_TURN_AT_WORK_CODE, PREVIOUS_TURN_LEFT_AFTER_WAITS, PREVIOUS_TURN_PENDING_CODE, PREVIOUS_TURN_STOP_AFTER_WAITS,
  PREVIOUS_TURN_UNPROVEN_AFTER_MS, PREVIOUS_TURN_WAIT_CODES, RETRY_SANDBOX_STOP_ORDERED_CODE } from "./previous-turn-wait.fork.js";
import { nativeManualAdmissionHoldsExecution } from "./native-runtime/native-runner-ownership.js";
import { hasRemoteTerminationReceipt, remoteExecutionHasStopped } from "./remote-execution-termination.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, STOPPED_BY_RETRY_KEY } from "./reusable-sandbox-kept-marker.js";
import { sandboxSeenDestroyed } from "./reusable-sandbox-resume-replacement.js";
import { prepareUnconfirmedSourceSandboxStop } from "./sandbox-stop-and-retain.js";

type Lease = typeof environmentLeases.$inferSelect;
/** `leases`: the last lease on each sandbox of that turn, its own or the one of a later start that took the sandbox over. */
type Turn = { id: string; leases: Lease[]; saved: boolean; gaveUp: boolean };
const ENDED_STATUSES = ["failed", "cancelled", "interrupted", "timed_out"];
/** What an order to stop can still be given to. Every other row was replaced or is over. */
const STOPPABLE_STATUSES = ["active", "released", "retained", "pending_cleanup"];

/**
 * Asked before any start takes a folder or a sandbox, a Retry as well as a message: can an earlier turn of this task still be at work?
 * Its run is written off, and neither that nor a sandbox that somebody replaced says that the turn has ended.
 *
 * Such a sandbox is asked to stop after 90 seconds, and keeps its disk. The start goes on once the stop is confirmed. Without that it
 * goes on after two minutes if that turn's files are saved, and after about an hour if they are not. Until then this throws, and the
 * same start is planned again (previous-turn-wait.fork.ts).
 *
 * A folder with unsaved files is then taken from that turn, as when a person's Retry leaves them: the task goes on from its last save,
 * and the unsaved files stay where they are, recorded on the folder.
 *
 * That sandbox is never started again: a provider can keep the programs of a stopped one, and a wake would let the old turn go on beside
 * the new one. So the new turn gets a sandbox of its own.
 *
 * Says whether such a turn was there, and whether its files are saved. Its conversation has no end that a new turn could go on from, so
 * the start opens a new one, and says so where files are missing.
 */
export async function settlePreviousTurn(db: Db, input: {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">; issueId: string; waits: number;
  /** The provider's own look at a sandbox. */
  inspect: (lease: Lease) => PluginEnvironmentLeaseObservation | undefined | Promise<PluginEnvironmentLeaseObservation | undefined>;
  /** Asks the provider now to carry out a stop that was ordered. */
  sendStop: (lease: Lease) => Promise<boolean>;
}): Promise<false | "saved" | "unsaved"> {
  const { run, issueId, waits } = input, { companyId } = run;
  const authority = await folderAuthority(db, companyId, issueId);
  const holderId = authority?.writerRunId && authority.writerRunId !== run.id ? authority.writerRunId : null;
  // Its files are being rescued: the folder is free when that ends, by its own bound.
  if (holderId && await pendingFailedWriterCapture(db, { id: holderId, companyId })) return false;
  const turns = await unfinishedTurns(db, { companyId, issueId, agentId: run.agentId, exceptRunId: run.id, holderId });
  if (!turns.length) return false;
  const open: Turn[] = [];
  for (const turn of turns) if (!await sandboxesStopped(db, companyId, turn, input.inspect)) open.push(turn);
  const unsaved = open.filter(turn => !turn.saved), waitFor = unsaved.length ? unsaved : open;
  const mayBeAtWork = open.length > 0 && (unsaved.length ? await waitedMs(db, run, issueId, unsaved) < PREVIOUS_TURN_UNPROVEN_AFTER_MS : waits < PREVIOUS_TURN_LEFT_AFTER_WAITS);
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
  if (holder) await db.transaction(async tx => {
    // The order in which every other owner of these rows takes them; the folder comes last, in the fence itself.
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, holder.id))).for("update");
    const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, holder.id))).for("update");
    if (source && ENDED_STATUSES.includes(source.status)) await fenceSourceWorkspace(tx as unknown as Db, source);
  });
  for (const lease of turns.flatMap(turn => turn.leases)) await leaveSandbox(db, lease, run.id);
  return turns.some(turn => !turn.saved) ? "unsaved" : "saved";
}

/** How long ago a start of this task was first refused because of one of these turns. */
async function waitedMs(db: Db, run: { companyId: string; agentId: string }, issueId: string, turns: Turn[]): Promise<number> {
  const [first] = await db.select({ ms: sql<string | null>`extract(epoch from (now() - min(${heartbeatRuns.finishedAt}))) * 1000` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), inArray(heartbeatRuns.errorCode, [...PREVIOUS_TURN_WAIT_CODES]),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`,
    // The newest of them has to be over, so an older refusal, because of an older turn, doesn't count.
    sql`${heartbeatRuns.createdAt} > (select max(source.created_at) from heartbeat_runs source where source.id in (${sql.join(turns.map(turn => sql`${turn.id}::uuid`), sql`, `)}))`));
  return first?.ms == null ? 0 : Number(first.ms);
}

async function folderAuthority(db: Db, companyId: string, issueId: string): Promise<RemoteWorkspaceAuthority | null> {
  const [bound] = await db.select({ metadata: executionWorkspaces.metadata }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).limit(1);
  try { return readRemoteWorkspaceAuthority(bound?.metadata); } catch { return null; }
}

/** This task's written-off turns that really began, never handed in a result, and are not known to have ended: the one that still holds the
 * folder, and any later than the task's last good turn. A sandbox that can't be asked to stop any more, because another one took its place,
 * is nothing to wait for. Whoever has a result is only being saved; the folder's own hold waits for that. */
async function unfinishedTurns(db: Db, input: { companyId: string; issueId: string; agentId: string; exceptRunId: string; holderId: string | null }): Promise<Turn[]> {
  const ofTask = and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), sql`coalesce(${heartbeatRuns.nativeIssueId}::text,
    ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${input.issueId}`);
  const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, folder: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,state}'`,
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
      sql`not exists (select 1 from ${nativeRunFinalizations} done where done.run_id = ${heartbeatRuns.id} and done.result_id is not null)`,
      sql`(${heartbeatRuns.id}::text is not distinct from ${input.holderId}::text or not exists (select 1 from ${heartbeatRuns} good where good.company_id = ${input.companyId}
        and good.agent_id = ${input.agentId} and good.status = 'succeeded' and good.created_at > ${heartbeatRuns.createdAt}
        and coalesce(good.native_issue_id::text, good.issue_id::text, good.context_snapshot->>'issueId') = ${input.issueId}))`))
    .orderBy(desc(heartbeatRuns.createdAt)).limit(20);
  if (!rows.length) return [];
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    inArray(environmentLeases.heartbeatRunId, rows.map(row => row.id))));
  const turns: Turn[] = [];
  // A later start can have taken the sandbox over and failed. Then the lease of that turn is over, with a receipt of a stop before the wake.
  const last = await lastLeases(db, input.companyId, leases);
  for (const row of rows) {
    const own = [...new Map(leases.filter(lease => lease.heartbeatRunId === row.id).map(lease => last.get(sandboxOf(lease)) ?? lease).map(lease => [lease.id, lease])).values()];
    if (!own.some(lease => STOPPABLE_STATUSES.includes(lease.status)) || !await hasNativeExecutionStartEvidence(db, row)) continue;
    const saved = row.folder !== "prepared", known = await nativeTurnState(db, input.companyId, row.id);
    // Given up, and "ended" only because its sandbox was stopped or because nobody hears from it any more: it can still be at work in there.
    const state = known === "ended" && (row.endUnheard || await nativeManualAdmissionHoldsExecution(db, { companyId: input.companyId, runId: row.id })) ? "gave_up" : known;
    if (state !== "ended" || row.id === input.holderId && !saved) turns.push({ id: row.id, leases: own, saved, gaveUp: state === "gave_up" });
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

async function sandboxesStopped(db: Db, companyId: string, turn: Turn, inspect: Parameters<typeof settlePreviousTurn>[1]["inspect"]): Promise<boolean> {
  if (turn.leases.every(lease => lease.heartbeatRunId === turn.id) && await remoteExecutionHasStopped(db, companyId, turn.id, { acceptStopped: true })) return true;
  for (const lease of turn.leases) {
    // Nothing is at work in a sandbox that the provider sees destroyed. No answer means that nobody knows.
    if (!hasRemoteTerminationReceipt(lease) && !await sandboxSeenDestroyed(lease, () => inspect(lease))) return false;
  }
  return true;
}

/** The sandbox keeps its disk. The order goes out at once, and the clean-up repeats it until the provider confirms it. One that stands
 * is not given twice, only sent again. True once every sandbox of that turn is stopped. */
async function stopNow(db: Db, turn: Turn, retryRunId: string, sendStop: (lease: Lease) => Promise<boolean>): Promise<boolean> {
  let stopped = true;
  for (const lease of turn.leases) if (STOPPABLE_STATUSES.includes(lease.status) && !hasRemoteTerminationReceipt(lease)) {
    const ordered = await prepareUnconfirmedSourceSandboxStop(db, lease, { [STOPPED_BY_RETRY_KEY]: { runId: retryRunId } });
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
