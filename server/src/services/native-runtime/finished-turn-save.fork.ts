// Fork: a turn has ended and the person has the answer, but its save never reached the store: the store was away for longer than the
// save's own tries last, or the server fell before the upload was through. Then the newest state of the conversation lay on that server's
// disk alone until somebody wrote again, and it was gone when the disk was. Here a server that finds such a copy on its disk stores it.
//
// It starts from the database, never from the folders: from the saves that failed or never ended, and from the last run of each
// conversation. It looks when it starts, when another server is gone, when a session ends or can't be closed here, and when a run ends
// without a save. Only a turn that ended in order counts, by its run and by the Runner's own state in the copy. A start of the task goes
// first, and a save of a later turn stays in front. A server without the copy does nothing and says nothing of it.
import { randomUUID } from "node:crypto";
import { existsSync, renameSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { basename, join } from "node:path";
import { and, eq, gt, isNull, ne, notExists, sql, type SQL } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { endStorageOutageWaitOn, isStorageUnavailableError, waitOutStorageOutages } from "../../storage/storage-unavailable.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { controllerInstanceEffectiveExpirySql } from "../controller-instance-lease.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { noteNativeHarnessBackupChange, onNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import { readRunControllerReadiness, subscribeRunControllerReadiness } from "../run-start-handover.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import type { UnsavedTurnScope } from "./finished-turn-save-notice.fork.js";
import { LAST_SAVED_TURN_KEY } from "./last-saved-turn-pin.fork.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { NativeHarnessBackupSourceError, readNativeHarnessBackupSource } from "./native-harness-backup-source.js";
import { nativeHarnessStateBase } from "./native-harness-backup-stamp.js";
import { durableNativeHarnessStorage, hasDurableNativeHarnessStorage, NATIVE_HARNESS_PERSIST_MAX_MS, NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS,
  persistNativeHarnessBackup, UPLOAD_FAILED, type FinishedTurnOwner } from "./native-harness-backup-storage.js";
import { liveWarmSessionOwnerRetryAt, persistedWarmLifecyclePolicy } from "./native-restart-recovery.js";
import { lastWorkedAt } from "./native-run-order.fork.js";
import { finishedTurnCopy, nativeSessionScopeDigest, savesConversationHere, stampFinishedTurn } from "./native-session-executor.js";

/** When to look again at a turn that can't be stored yet. `workMs`: the task is at work. `holdMs`: a server still has its session, or stores it
 * right now. `storeMs`: the store did not take it; the last pause repeats. A test can change these. */
export const finishedTurnSave = { workMs: 5 * 60_000, holdMs: 15_000, storeMs: [30_000, 60_000, 120_000, 300_000] };
/** So many of them are asked for at once. The rest comes right after, until there is none left. */
const PAGE = 1_000;
const PENDING = /^\.pending-/u;

type Turn = { companyId: string; issueId: string; runId: string; scopeDigest: string };
type Standing = "not_finished" | "at_work" | "went_on_without_it" | "saved" | "unsaved";

/** What the database says of this turn. With `lock`, in a transaction: nobody finishes the run or starts the task until it ends. */
async function standing(db: Pick<Db, "execute">, turn: Turn, lock = false): Promise<Standing> {
  const { companyId, issueId, runId, scopeDigest } = turn;
  if (lock) {
    await db.execute(sql`select 1 from native_run_finalizations where company_id = ${companyId}::uuid and run_id = ${runId}::uuid for update`);
    await db.execute(sql`select 1 from issues where company_id = ${companyId}::uuid and id = ${issueId}::uuid for share`);
  }
  const own = sql.raw("own"), saver = sql.raw("saver");
  const [row] = await db.execute<{ finished: boolean; at_work: boolean; without: boolean; saved: boolean }>(sql`select
    (own.status = 'succeeded' and own.finished_at is not null and own.result_json->>${RUN_CONTENT_DELETED_MARKER} is null
      and exists (select 1 from issues task where task.company_id = own.company_id and task.id = own.native_issue_id)
      and exists (select 1 from native_run_finalizations ended where ended.company_id = own.company_id and ended.run_id = own.id
        and ended.result_id is not null and ended.lease_owner is null
        and (ended.phase = 'committed' or ended.phase = 'retryable_failure' and ended.failure_code = 'completion_evidence_incomplete'))) as finished,
    (exists (select 1 from issues task join heartbeat_runs holder on holder.company_id = task.company_id and holder.id in (task.execution_run_id, task.checkout_run_id)
        where task.company_id = own.company_id and task.id = own.native_issue_id and holder.id <> own.id and holder.finished_at is null)
      or exists (select 1 from heartbeat_runs other where other.company_id = own.company_id and other.id <> own.id and other.status in ('queued', 'running')
        and (other.native_session_id = own.native_session_id or other.native_issue_id = own.native_issue_id or other.issue_id = own.native_issue_id))
      -- A later turn has just ended, and its own save is still to come.
      or exists (select 1 from heartbeat_runs later where later.company_id = own.company_id and later.native_session_id = own.native_session_id and later.id <> own.id
        and later.status = 'succeeded' and later.finished_at > own.finished_at and later.finished_at > now() - interval '1 hour'
        and not exists (select 1 from native_harness_backups kept where kept.company_id = own.company_id and kept.scope_digest = ${scopeDigest}
          and kept.run_id = later.id and kept.status in ('current', 'superseded')))) as at_work,
    exists (select 1 from heartbeat_runs later where later.company_id = own.company_id and later.native_issue_id = own.native_issue_id and later.id <> own.id
      and (later.finished_at is null or later.finished_at > own.finished_at)
      and later.runner_profile_json#>${`{${LAST_SAVED_TURN_KEY},missingRunIds}`} @> to_jsonb(array[own.id::text])) as without,
    exists (select 1 from native_harness_backups save join heartbeat_runs saver on saver.company_id = save.company_id and saver.id = save.run_id
      where save.company_id = own.company_id and save.scope_digest = ${scopeDigest}
        and (saver.id = own.id and save.status in ('current', 'superseded')
          or saver.id <> own.id and save.status = 'current' and ${lastWorkedAt(saver)} > coalesce(${lastWorkedAt(own)}, '-infinity'::timestamptz))) as saved
    from heartbeat_runs own where own.company_id = ${companyId}::uuid and own.id = ${runId}::uuid and own.native_issue_id = ${issueId}::uuid`);
  if (!row?.finished) return "not_finished";
  return row.at_work ? "at_work" : row.without ? "went_on_without_it" : row.saved ? "saved" : "unsaved";
}

/** An upload of this turn by another server that is alive. A save of the ordinary way names no uploader: its server was asked about before. */
const uploadedElsewhere = (db: Pick<Db, "select">, { companyId, runId, scopeDigest }: Omit<Turn, "issueId">) => db.select({ id: nativeHarnessBackups.id })
  .from(nativeHarnessBackups).innerJoin(controllerInstances, eq(controllerInstances.bootId, sql`${nativeHarnessBackups.reference}#>>'{uploader,bootId}'`))
  .where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.scopeDigest, scopeDigest), eq(nativeHarnessBackups.runId, runId),
    eq(nativeHarnessBackups.status, "pending"), gt(nativeHarnessBackups.createdAt, sql`now() - ${`${NATIVE_HARNESS_PERSIST_MAX_MS} milliseconds`}::interval`),
    ne(controllerInstances.bootId, currentControllerBootId()), isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
    sql`${controllerInstanceEffectiveExpirySql()} > now()`));

/** Asked when the upload is written down, and again when its save is put in front. The row of the upload is the claim: one server uploads. */
export async function assertFinishedTurnUnsaved(tx: Db, owner: FinishedTurnOwner): Promise<void> {
  const found = await standing(tx, owner, true);
  if (found !== "unsaved") throw new Error(`finished_turn_${found}`);
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${owner.companyId}:${owner.scopeDigest}`}, 0))`);
  if ((await uploadedElsewhere(tx, owner).limit(1)).length) throw new Error("finished_turn_upload_under_way");
}

/** The folders a save goes through on this disk, each with the run whose turn is the last one in it. One that is only half written can say that,
 * too. `runId` null: nobody can read it, and it can be one that a server is writing right now. */
async function copiesOnDisk(backups: string) {
  const folders = async (parent: string) => (await readdir(parent, { withFileTypes: true }).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT" || error.code === "ENOTDIR") return [];
    throw error;
  })).filter(entry => entry.isDirectory() && (PENDING.test(entry.name) || entry.name === "current" || entry.name === "previous")).map(entry => join(parent, entry.name));
  return Promise.all([...await folders(backups), ...await folders(join(backups, "warm"))].map(async root => {
    const files = await readNativeHarnessBackupSource(root).catch(error => { if (error instanceof NativeHarnessBackupSourceError) return null; throw error; });
    const completedAt = Date.parse(String(files?.manifest.completedAt));
    const state = files?.state ?? await readFile(join(root, "runner", "runner-state.json"), "utf8").then(text => JSON.parse(text) as Record<string, unknown> | null, () => null).catch(() => null);
    return { root, runId: typeof state?.runId === "string" ? state.runId : null, whole: Number.isFinite(completedAt),
      runnerInstanceId: files?.manifest.runnerInstanceId, completedAt, suspended: state?.lifecycle === "suspended" };
  }));
}

/**
 * The turn is in the store. The copy that was stored takes the place of this server's own last one, and what the lost upload left behind goes: the
 * row that still waits, and the folders that say they are of this turn. All of it while nobody can start the task. A folder of any other turn is
 * left alone, and so is one that nobody can read: a server can be writing it right now. What goes is only set aside under that lock, by a name
 * that the expiration removes as well. False: the task is at work.
 */
async function settle(db: Db, turn: Turn, backups: string, copy?: { id: string; root: string }): Promise<boolean> {
  const { companyId, runId, scopeDigest } = turn, current = join(backups, "current"), gone: string[] = [];
  const setAside = (root: string) => { const name = join(backups, `.expired-${randomUUID()}`); renameSync(root, name); gone.push(name); };
  const settled = await db.transaction(async tx => {
    await tx.execute(sql`set local lock_timeout = '5s'`);
    if (await standing(tx, turn, true) !== "saved") return false;
    const [front] = copy ? await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
      .where(and(eq(nativeHarnessBackups.id, copy.id), eq(nativeHarnessBackups.status, "current"))) : [];
    if (front && copy && copy.root !== current) {
      if (existsSync(current)) setAside(current);
      renameSync(copy.root, current);
    }
    for (const left of await copiesOnDisk(backups)) if (PENDING.test(basename(left.root)) && left.runId === runId) setAside(left.root);
    await tx.update(nativeHarnessBackups).set({ status: UPLOAD_FAILED, updatedAt: new Date() }).where(and(eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.scopeDigest, scopeDigest), eq(nativeHarnessBackups.runId, runId), eq(nativeHarnessBackups.status, "pending"),
      notExists(uploadedElsewhere(db, turn))));
    return true;
  });
  for (const name of gone) await removeNativeHarnessBackup(name);
  return settled;
}

/** One try, without the save's usual wait for a store that is away: this work has its own pauses, and others wait behind it. */
const withoutWaiting = <T>(work: () => Promise<T>) => waitOutStorageOutages(async () => { endStorageOutageWaitOn(AbortSignal.abort()); return work(); });

const storeIsAway = (error: unknown) => isStorageUnavailableError(error)
  || error instanceof Error && /^native_harness_storage_(?:upload_stalled|download_stalled|persist_deadline_exceeded)$/.test(error.message);

/** A copy that can't be stored is named once by each server, not at every look. */
const named = new Set<string>();

export type LookAgain = { why: "at_work" | "held" | "store_away"; scopeDigest: string };

/** One turn. Null: this server has nothing to do for it, or it is done. */
export async function saveFinishedTurn(db: Db, { companyId, runId }: UnsavedTurnScope, signal: AbortSignal): Promise<LookAgain | null> {
  const storage = durableNativeHarnessStorage();
  if (!storage) return null;
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId, sessionId: heartbeatRuns.nativeSessionId, runnerInstanceId: heartbeatRuns.runnerInstanceId,
    finishedAt: heartbeatRuns.finishedAt, profile: sql<{ nativeExecutionInput?: unknown }>`jsonb_build_object('nativeExecutionInput', ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput')`, owner: nativeRunFinalizations }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.driverKind, "pi_rpc")));
  if (!run?.issueId || !run.sessionId || !run.runnerInstanceId) return null;
  let execution: ReturnType<typeof parseNativeExecutionInput>;
  try { execution = parseNativeExecutionInput(run.profile?.nativeExecutionInput); } catch { return null; }
  if (execution.binding.runId !== runId || execution.binding.companyId !== companyId || execution.binding.issueId !== run.issueId) return null;
  const turn = { companyId, issueId: run.issueId, runId, scopeDigest: nativeSessionScopeDigest(execution) }, { scopeDigest } = turn;
  const backups = join(nativeHarnessStateBase(), scopeDigest, "failover-backups"), onDisk = await copiesOnDisk(backups);
  const found = await standing(db, turn);
  // Without a copy here there is nothing to wait for. A server that falls later is a question of its own.
  if (found !== "saved" && !onDisk.some(copy => copy.runId === runId || copy.runId === null)) return null;
  if (found === "not_finished" || found === "went_on_without_it") return null;
  if (found === "at_work") return { why: "at_work", scopeDigest };
  // Whoever still has the session saves it from its sandbox, and tries again by itself. Once it ends here unsaved, this is asked anew.
  // What a fallen server left of a turn that a later one holds by now is nobody's.
  const here = found === "saved" && run.owner.controllerBootId !== currentControllerBootId() ? false : savesConversationHere(scopeDigest);
  if (here) return here === "warm" ? null : { why: "held", scopeDigest };
  const elsewhere = await liveWarmSessionOwnerRetryAt({ owner: run.owner, finishedAt: run.finishedAt, idleTimeoutMs: persistedWarmLifecyclePolicy(run.profile)?.idleTimeoutMs ?? null });
  if (elsewhere) return { why: "held", scopeDigest };
  if (found === "saved") return await settle(db, turn, backups) ? null : { why: "at_work", scopeDigest };

  const copies = onDisk.filter(copy => copy.runId === runId && copy.whole && copy.runnerInstanceId === run.runnerInstanceId)
    .sort((a, b) => b.completedAt - a.completedAt || Number(b.suspended) - Number(a.suspended));
  const refuse = (reason: string) => {
    if (!named.has(runId)) logger.warn({ runId, scopeDigest, reason }, "a finished turn is in no save, and its copy on this server's disk can't be stored; the save before it stays");
    named.add(runId);
    return null;
  };
  if (!copies.length) return refuse("half_written");
  if ((await uploadedElsewhere(db, turn).limit(1)).length) return { why: "held", scopeDigest };
  const made = join(backups, `.pending-custody-${randomUUID()}`);
  try {
    let ready: Awaited<ReturnType<typeof finishedTurnCopy>> = null;
    for (const copy of copies) {
      signal.throwIfAborted();
      ready = await finishedTurnCopy({ db, execution, runnerInstanceId: run.runnerInstanceId, source: copy.root, target: made });
      if (ready) break;
    }
    if (!ready) return refuse("damaged");
    const { root, manifest } = ready;
    const stored = await withoutWaiting(() => persistNativeHarnessBackup({ db, storage, root, scopeDigest, signal, transferIdleTimeoutMs: NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS,
      owner: { kind: "finished_turn", ...turn, uploader: currentControllerBootId(), published: tx => stampFinishedTurn(tx, { execution, runId, root, manifest }) } }));
    noteNativeHarnessBackupChange(db, { companyId, scopeDigest });
    logger.info({ runId, scopeDigest, backupId: stored.id, byteSize: stored.byteSize }, "a finished turn that was in no save was stored from this server's disk");
    // A start that came meanwhile fetches it from the store and finds its own way with this disk. What is left is put in order after it.
    return await settle(db, turn, backups, { id: stored.id, root }) ? null : { why: "at_work", scopeDigest };
  } catch (error) {
    signal.throwIfAborted();
    const reason = error instanceof Error ? error.message : "";
    if (storeIsAway(error)) return { why: "store_away", scopeDigest };
    if (reason === "native_harness_archive_invalid" || reason === "native_harness_storage_size_limit_exceeded") return refuse(reason);
    // Somebody came first: a start, another server, or a later save.
    if (/^finished_turn_|^native_harness_storage_(?:owner_superseded|publication_retired)$/.test(reason)) {
      return { why: reason === "finished_turn_at_work" ? "at_work" : "held", scopeDigest };
    }
    throw error;
  } finally { await removeNativeHarnessBackup(made); }
}

type Entry = { id: string; companyId: string; dueAt: number; finishedAt: number };

type Page = { rows: Entry[]; after?: { at: string; id: string } };
/** The finished turns that may be in no save, the newest first, a page at a time. With a run: that one, and the newest finished turn of its
 * conversation. Every change of a run's status asks with `fell`: that question ends at the run itself unless it failed. */
async function unsavedTurns(db: Db, scope?: UnsavedTurnScope, after?: Page["after"]): Promise<Page> {
  const finished = (run: SQL) => sql`${run}.runtime_mode = 'native' and ${run}.driver_kind = 'pi_rpc' and ${run}.status = 'succeeded' and ${run}.finished_at is not null
    and ${run}.native_session_id is not null and ${run}.native_issue_id is not null`;
  const rows = await db.execute<{ id: string; company_id: string; finished_at: string; at: string }>(scope
    ? sql`select r.id, r.company_id, extract(epoch from r.finished_at) * 1000 as finished_at, r.finished_at::text as at from heartbeat_runs r where r.company_id = ${scope.companyId}::uuid and ${finished(sql.raw("r"))}
        and (r.id = (select newest.id from heartbeat_runs asked join heartbeat_runs newest on newest.company_id = asked.company_id and newest.native_session_id = asked.native_session_id
            where asked.company_id = ${scope.companyId}::uuid and asked.id = ${scope.runId}::uuid and ${finished(sql.raw("newest"))}
              and ${scope.fell ? sql`asked.status in ('failed', 'cancelled', 'interrupted', 'timed_out')` : sql`true`} order by newest.finished_at desc limit 1)
          or ${scope.fell ? sql`false` : sql`r.id = ${scope.runId}::uuid`})`
    : sql`select r.id, r.company_id, extract(epoch from r.finished_at) * 1000 as finished_at, r.finished_at::text as at from (
        select failed.company_id, failed.run_id from native_harness_backups failed where failed.status = 'pending'
          or failed.status = ${UPLOAD_FAILED} and not exists (select 1 from native_harness_backups later where later.company_id = failed.company_id
            and later.scope_digest = failed.scope_digest and later.status = 'current' and later.created_at > failed.created_at)
        -- A server can fall before it has written the upload down.
        union select session.company_id, session.last_run_id from agent_task_sessions session where session.adapter_type = 'paperclip_runner' and session.last_run_id is not null
      ) open join heartbeat_runs r on r.company_id = open.company_id and r.id = open.run_id where ${finished(sql.raw("r"))}
        and (not exists (select 1 from native_harness_backups saved where saved.company_id = r.company_id and saved.run_id = r.id and saved.status in ('current', 'superseded'))
          or exists (select 1 from native_harness_backups waiting where waiting.company_id = r.company_id and waiting.run_id = r.id and waiting.status = 'pending'))
        ${after ? sql`and (r.finished_at, r.id) < (${after.at}::timestamptz, ${after.id}::uuid)` : sql``}
      order by r.finished_at desc, r.id desc limit ${PAGE}`);
  const last = !scope && rows.length === PAGE ? rows.at(-1) : undefined;
  return { rows: rows.map(row => ({ id: row.id, companyId: row.company_id, dueAt: 0, finishedAt: Number(row.finished_at) })), after: last && { at: last.at, id: last.id } };
}

/** Each server looks for itself: nobody else can say what is on its disk. */
export function registerFinishedTurnSaves(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
  const waiting = new Map<string, LookAgain & { companyId: string; tries: number }>();
  /** Where the question for all of them stands. */
  let after: Page["after"];
  const worker = registerScopedDeadlineWork<Entry, UnsavedTurnScope>(coordinator, {
    queue: DELIVERY_QUEUES.finishedTurnSaves,
    // Most of them have no copy on this disk, and that is known at once.
    batchSize: 100,
    resetScan: () => { after = undefined; },
    decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint) as UnsavedTurnScope,
    matches: (entry, scope) => !scope || entry.id === scope.runId,
    scopeEntryId: scope => scope.runId,
    priority: entry => entry.finishedAt,
    // A turn that waits is asked about again itself, and goes then. What one question doesn't name can still be owed.
    async load(scope) {
      if (!hasDurableNativeHarnessStorage()) return { rows: [], complete: true, keepUnseen: true };
      const page = await unsavedTurns(db, scope, scope ? undefined : after);
      if (!scope) after = page.after;
      return { rows: page.rows, complete: !page.after, keepUnseen: true };
    },
    async check(entry, signal) {
      const again = await saveFinishedTurn(db, { companyId: entry.companyId, runId: entry.id }, signal ?? new AbortController().signal);
      if (!again) { waiting.delete(entry.id); return null; }
      const before = waiting.get(entry.id), tries = again.why === "store_away" && before?.why === "store_away" ? before.tries + 1 : 0;
      if (again.why === "store_away" && !tries) logger.warn({ runId: entry.id }, "the store did not take a finished turn from this server's disk; it is tried again");
      waiting.set(entry.id, { ...again, companyId: entry.companyId, tries });
      const { workMs, holdMs, storeMs } = finishedTurnSave;
      return { ...entry, dueAt: Date.now() + (again.why === "at_work" ? workMs : again.why === "held" ? holdMs : storeMs[Math.min(tries, storeMs.length - 1)]!) };
    },
  }, canRun);
  const others = () => readRunControllerReadiness().peers.map(peer => peer.bootId);
  let peers = others();
  const unsubscribe = [subscribeRunControllerReadiness(() => {
    const now = others(), gone = peers.some(bootId => !now.includes(bootId));
    peers = now;
    if (gone) worker.invalidate();
  }), onNativeHarnessBackupChange(db, saved => {
    // A save went through: the store is there again. And a later turn's save ends the wait of the one before it.
    for (const [runId, { companyId, why, scopeDigest }] of waiting) {
      if (why === "store_away" || scopeDigest === saved.scopeDigest) worker.invalidate(JSON.stringify({ companyId, runId }));
    }
  })];
  return { ...worker, async stop() { for (const end of unsubscribe) end(); await worker.stop(); } };
}
