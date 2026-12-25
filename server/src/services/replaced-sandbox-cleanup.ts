import { and, desc, eq, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, withDedicatedDbConnection, type Db } from "@paperclipai/db";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql, ABANDONED_WORKSPACE_FILES_PARKED_KEY, ABANDONED_WORKSPACE_FILES_RELEASE_KEY } from "./remote-workspace-abandoned-files-hold.js";
import { lockLeaseAllocation } from "./environment-lease-handoff.js";
import { nativeRunNeverLaunchedRunner, runLeftNoTurnInSandbox } from "./environment-lease-release-deferral.js";
import { withWorkspaceLockKeepalive } from "./native-runtime/native-workspace-lock-keepalive.js";
import { readNativeHarnessBackupStamp, runOfSaveOnThisServer, type NativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./native-runtime/failed-before-provider-turn.js";
import { LAST_SAVED_TURN_KEY } from "./native-runtime/last-saved-turn-pin.fork.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, reusableSandboxRetired, reusableSandboxRetiredSql, reusableSandboxTriedBySql } from "./reusable-sandbox-kept-marker.js";
import { prepareOwedWarmSandboxStop, SANDBOX_PUT_AWAY_KEY } from "./sandbox-stop-and-retain.js";
import { logger } from "../middleware/logger.js";

/** Failure reason of a replaced sandbox whose last hold or owner ended after the replacement. */
export const REPLACED_SANDBOX_CLEANUP_REASON = "replaced_sandbox_unowned";

/**
 * Fork: a running sandbox that was replaced while its own run or its held files still needed it. The replacement only
 * marked it, and no run ever resumes a marked sandbox. The warm expiry leaves it out, so this is its only way down.
 * Listed are the sandboxes to be removed, and one kind that is kept: the one whose save of a turn's files was refused. That one is
 * only stopped until the hold on its files has ended and the date of that end is over (releaseAbandonedWorkspaceFiles). Other
 * kept sandboxes are never listed, nor one with an operation in progress, held files or another live lease.
 * One that its provider put away without a word about a stop is listed as well: the cleanup comes back to it at `until`.
 */
const refusedSaveKept = () => sql`(${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'replacementLeaseId' is not null
  and ${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'disposition' is null
  and ${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' is distinct from 'destroyed'
  and ${environmentLeases.metadata}#>'{replaceBeforeReuse,refusedSave}' = 'true'::jsonb
  and ${environmentLeases.metadata}#>>'{replaceBeforeReuse,runId}' = ${environmentLeases.heartbeatRunId}::text)`;

/**
 * A provider hands its lease's metadata back and can put a date of its own there. Only the form that this server writes (UTC with
 * milliseconds) is a date; anything else is none. It is compared as text, where the order of the bytes is that of time: a cast to
 * a timestamp throws at one bad value, and the cleanup of all replaced sandboxes would stop with it.
 */
const SERVER_DATE = "^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9][.][0-9]{3}Z$";
const serverDateSql = (text: SQL) => sql`((case when ${text} ~ ${SERVER_DATE} then ${text} end) collate "C")`;
const putAwayUntilSql = () => serverDateSql(sql`${environmentLeases.metadata}#>>${`{${SANDBOX_PUT_AWAY_KEY},until}`}`);
/** The date that the end of the hold wrote on this very lease, or null: also while another hold on the sandbox is open. */
const filesKeptUntilSql = () => serverDateSql(sql`(case when ${refusedSaveKept()} and not ${abandonedWorkspaceFilesHeldOnLeaseRowSql()}
  and ${environmentLeases.metadata}->${ABANDONED_WORKSPACE_FILES_RELEASE_KEY}->>'runId' = ${environmentLeases.heartbeatRunId}::text
  and ${environmentLeases.metadata}->${ABANDONED_WORKSPACE_FILES_RELEASE_KEY}->>'workspaceId' = ${environmentLeases.executionWorkspaceId}::text
  then ${environmentLeases.metadata}->${ABANDONED_WORKSPACE_FILES_RELEASE_KEY}->>'until' end)`);
/** When the cleanup comes back to a sandbox that is down. Null for one that may still run: now. */
const reviewAtSql = () => sql`(case when ${environmentLeases.status} = 'released' then ${filesKeptUntilSql()}
  when ${putAwayUntilSql()} is not null then least(${putAwayUntilSql()}, ${filesKeptUntilSql()}) end)`;

function replacedSandboxCondition() {
  return and(
    sql`((${environmentLeases.status} = 'retained' and (${reusableSandboxRetiredSql()} or ${refusedSaveKept()}))
      or (${environmentLeases.status} = 'released' and ${refusedSaveKept()} and ${filesKeptUntilSql()} is not null))`,
    sql`${environmentLeases.provider} is not null and ${environmentLeases.provider} <> 'local'`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    sql`not (${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'sandboxStopAndRetain',
      'workspaceRestoreRecovery', 'workspaceRecoveryCleanup'])`,
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'`,
    sql`coalesce(${environmentLeases.metadata}#>>'{legacyShutdownWorkspaceSettlement,state}', '') <> 'pending'`,
    sql`((${environmentLeases.status} = 'retained' and ${refusedSaveKept()}) or not ${abandonedWorkspaceFilesHeldOnLeaseRowSql()})`,
    sql`not ${heldByAnotherLeaseSql()}`,
  );
}

const heldByAnotherLeaseSql = () => sql`exists (select 1 from environment_leases other where other.id <> ${environmentLeases.id}
  and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId}
  and other.status in ('active', 'retained', 'pending_cleanup'))`;

/** Its own run, or the one that tries it once more. */
const ownRunLiveSql = () => sql`exists (select 1 from heartbeat_runs run where (run.id = ${environmentLeases.heartbeatRunId}
  and run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))
  or (run.id::text = ${reusableSandboxTriedBySql()} and run.status = 'running'))`;

/** Whether a replaced sandbox is in use: its own run is live, again or still, or another lease holds the same sandbox. */
export const replacedSandboxInUseSql = () => sql`(${ownRunLiveSql()} or ${heldByAnotherLeaseSql()})`;

/** The same question for one lease. */
export async function replacedSandboxInUse(db: Pick<Db, "select">, leaseId: string): Promise<boolean> {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, leaseId), sql`(${reusableSandboxRetiredSql()} or ${refusedSaveKept()})`, replacedSandboxInUseSql()));
  return Boolean(row);
}

let takingDown: Promise<unknown> = Promise.resolve();

/**
 * Makes the provider call that takes a replaced sandbox down, unless the sandbox is in use: then it answers null. The
 * question and the call are under the lock that every new lease of the sandbox takes, so a new lease is seen here, or it
 * waits until the call is over. The lock has its own connection and is kept alive when the database limits idle
 * transactions. One call at a time in this process.
 */
export function whileReplacedSandboxUnused<T>(db: Db, lease: { id: string; companyId: string; provider: string | null; providerLeaseId: string | null },
  call: () => Promise<T>): Promise<{ result: T } | null> {
  const next = () => withDedicatedDbConnection(db, lock => lock.transaction(async tx => {
    await lockLeaseAllocation(tx, lease);
    const [limit] = await tx.execute<{ ms: string | null }>(sql`select
      (select setting::bigint from pg_settings where name = 'idle_in_transaction_session_timeout') as ms`);
    return await replacedSandboxInUse(tx, lease.id) ? null
      : withWorkspaceLockKeepalive(tx, Number(limit?.ms), async () => ({ result: await call() }));
  }));
  const mine = takingDown.then(next);
  takingDown = mine.catch(() => undefined);
  return mine;
}

/**
 * A claimed cleanup of a replaced sandbox can have waited for minutes. In that time its run can go on in it, or another
 * lease can take it. Then this gives the sandbox back in one write, with a stop that was already decided, and answers
 * true. The pass below takes it down when that use has ended.
 */
export async function handBackReplacedSandboxInUse(db: Db, lease: { id: string; companyId: string; heartbeatRunId: string | null },
  attemptId: string): Promise<boolean> {
  const back = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: "retained", cleanupStatus: "success", failureReason: null, updatedAt: new Date(),
    metadata: sql`(${environmentLeases.metadata} - 'sandboxStopAndRetain') || ${JSON.stringify({
      pendingCleanupInFlight: false, pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb`,
  }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "pending_cleanup"), reusableSandboxRetiredSql(),
    sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${attemptId}`,
    sql`${environmentLeases.metadata}->>'pendingCleanupInFlight' = 'true'`,
    // A recovery that works on the sandbox keeps its own rules.
    sql`not (${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'workspaceRestoreRecovery', 'workspaceRecoveryCleanup'])`,
    sql`not coalesce(${environmentLeases.metadata}->'sandboxStopAndRetain' ? 'priorStop', false)`,
    replacedSandboxInUseSql())).returning({ id: environmentLeases.id }),
  { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined, leaseId: lease.id });
  return back.length > 0;
}

/** Every run that held this very sandbox under a lease, the latest first. Each run that takes a sandbox over has its own row. */
async function runsThatHeldSandbox(db: Db, lease: Pick<typeof environmentLeases.$inferSelect, "companyId" | "provider" | "providerLeaseId">) {
  const rows = await db.select({ id: heartbeatRuns.id, startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt, runtimeMode: heartbeatRuns.runtimeMode })
    .from(environmentLeases).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider!),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.id));
  return [...new Map(rows.map(run => [run.id, run])).values()];
}

/** The start of the last native run that started a runner in this sandbox. A run that never did has no work in it, but the runs before it can. */
export async function lastRunnerStartInSandbox(db: Db, lease: Parameters<typeof runsThatHeldSandbox>[1]): Promise<Date | null> {
  for (const run of await runsThatHeldSandbox(db, lease)) {
    if (run.runtimeMode === "native" && run.startedAt && !(await runLeftNoTurnInSandbox(db, run.id, lease.companyId))) return run.startedAt;
  }
  return null;
}

/**
 * Whether a replaced sandbox can hold the only copy of a run's last turn. Its session counts as saved only when the
 * verified save of this very sandbox was made after the end of every run that worked in it, and after the last turn
 * these recorded. A save from the middle of a run says nothing about the turns that followed, and the lease's own run
 * can have ended before it did anything in a sandbox that others used for days. Such a sandbox is stopped and keeps its
 * disk; it is never destroyed by itself. A run that never started a runner left nothing in it.
 */
export async function replacedSandboxUnsaved(db: Db, lease: Pick<typeof environmentLeases.$inferSelect,
  "companyId" | "heartbeatRunId" | "provider" | "providerLeaseId" | "metadata">): Promise<boolean> {
  if (!reusableSandboxRetired({ metadata: lease.metadata ?? {} }) || !lease.heartbeatRunId || !lease.providerLeaseId
    || !lease.provider || lease.provider === "local") return false;
  if ((lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state === "destroyed") return false;
  // A save that is written down here can be damaged or gone: the start that gave the sandbox up had tried to open it.
  if ((lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as { onlyCopy?: unknown }).onlyCopy === true) return true;
  const savedAt = Date.parse(readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId)?.completedAt ?? "");
  const runs = await runsThatHeldSandbox(db, lease);
  for (const run of runs) {
    if (Number.isFinite(savedAt) && run.finishedAt && savedAt >= run.finishedAt.getTime()) continue;
    if (run.runtimeMode !== "native" || !(await runLeftNoTurnInSandbox(db, run.id, lease.companyId))) return true;
  }
  // The start that gave the sandbox up asked more than this: what it kept is never destroyed later.
  if (await turnsInSandbox(db, lease) === "only here") return true;
  if (!runs.length || !Number.isFinite(savedAt)) return false;
  // The last turn that each of them recorded, whatever its saved end says.
  const [later] = await db.execute(sql`select 1 from unnest(${sql.param(runs.map(run => run.id))}::uuid[]) held(run_id)
    cross join lateral (select turn.created_at from ${heartbeatRunEvents} turn where turn.company_id = ${lease.companyId}::uuid
      and turn.run_id = held.run_id and turn.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[])
      order by turn.seq desc limit 1) last_turn
    where date_trunc('milliseconds', last_turn.created_at) > ${new Date(savedAt).toISOString()}::timestamptz limit 1`);
  return Boolean(later) || await earlierConversationUnsaved(db, lease);
}

/**
 * Whether an earlier conversation can have its last lines in this sandbox alone. A new one can be opened there in the
 * same session (the Runner's receipt `session.started`; a resume writes none) or in another one, for whatever reason,
 * and more than once. The save of the newest says nothing about those before it. Each of them counts as saved only by a
 * verified save of its own session from this sandbox, made after its last turn here and before its session opened the
 * next one. Every lease of the sandbox still has its save's stamp. Without such a save the answer is yes.
 *
 * The receipt of one conversation can be stored twice, when another server took its run over. That replaces nothing.
 *
 * A run can have 10,000 events. Its last turn is read from the end by the index on (run, seq). Receipts are looked for
 * only in runs that name another conversation than the run of the session before or after them, or none.
 */
export async function earlierConversationUnsaved(db: Db, lease: Parameters<typeof runsThatHeldSandbox>[1]): Promise<boolean> {
  const here = and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider!),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!));
  const conversations = await db.execute<{ session: string; last_turn: string; replaced: string | null; newest: boolean }>(sql`with held as (
      select run_id, session, talk is null or talk is distinct from lag(talk) over runs or talk is distinct from lead(talk) over runs as changes from (
        select distinct ${heartbeatRuns.id} as run_id, ${heartbeatRuns.nativeSessionId}::text as session, ${heartbeatRuns.sessionIdAfter} as talk,
          ${heartbeatRuns.startedAt} as started_at from ${environmentLeases}
        join ${heartbeatRuns} on ${heartbeatRuns.id} = ${environmentLeases.heartbeatRunId} and ${heartbeatRuns.companyId} = ${environmentLeases.companyId}
        where ${here} and ${heartbeatRuns.nativeSessionId} is not null) run window runs as (partition by session order by started_at, run_id)),
    receipts as (select held.run_id, held.session, receipt.*, lag(receipt.talk) over (partition by held.session order by receipt.created_at, receipt.seq) as earlier
      from held cross join lateral (select event.seq, event.created_at, coalesce(event.payload#>>'{prpEvent,payload,driverSessionId}',
        event.payload#>>'{prpEvent,payload,providerSessionId}') as talk from ${heartbeatRunEvents} event where event.run_id = held.run_id
        and event.event_type = 'session.started' and event.source_event_id is not null order by event.seq limit 100) receipt where held.changes),
    opened as (select * from receipts where talk is null or talk is distinct from earlier),
    ended as (select held.session, turn.created_at, (select min(opened.created_at) from opened
        where opened.session = held.session and opened.created_at > turn.created_at) as replaced
      from held cross join lateral (select 9223372036854775807 as before union all select seq from opened where opened.run_id = held.run_id) part
      cross join lateral (select event.created_at from ${heartbeatRunEvents} event where event.run_id = held.run_id and event.seq < part.before
        and event.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[]) order by event.seq desc limit 1) turn)
    select session, floor(extract(epoch from max(created_at)) * 1000)::text as last_turn, floor(extract(epoch from replaced) * 1000)::text as replaced,
      max(created_at) = max(max(created_at)) over () as newest from ended group by session, replaced`);
  const earlier = conversations.filter(({ newest }) => !newest);
  if (!earlier.length) return false;
  const saves = (await db.select({ stamp: sql<unknown>`${environmentLeases.metadata}->'nativeHarnessBackup'` }).from(environmentLeases).where(here))
    .map(({ stamp }) => readNativeHarnessBackupStamp(stamp, lease.providerLeaseId!));
  return earlier.some(({ session, last_turn, replaced }) => !saves.some(save => save?.normalizedSessionId === session
    && Date.parse(save.completedAt) >= Number(last_turn) && Date.parse(save.completedAt) <= (replaced === null ? Infinity : Number(replaced))));
}

/**
 * The first question of every destroy, whatever date, notice or mark there is: does this sandbox have the only copy of a turn?
 * A sandbox that refused a save is asked before it is replaced too: a save from the middle of its last run says nothing about the turn.
 */
export async function sandboxHasOnlyCopy(db: Db, lease: Parameters<typeof replacedSandboxUnsaved>[1]): Promise<boolean> {
  if (await replacedSandboxUnsaved(db, lease)) return true;
  const mark = lease.metadata?.replaceBeforeReuse as { refusedSave?: unknown; runId?: unknown } | undefined;
  return mark?.refusedSave === true && mark.runId === lease.heartbeatRunId
    && (lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state !== "destroyed"
    && await turnsInSandbox(db, lease) === "only here";
}

/** The answer that the cleanup of a sandbox kept for its files will get once their time is over: from then on it is one to be removed. */
export function staysWhenReplaced(db: Db, lease: Parameters<typeof replacedSandboxUnsaved>[1]): Promise<boolean> {
  return replacedSandboxUnsaved(db, { ...lease, metadata: { ...lease.metadata, [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: {
    ...lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as object | undefined, disposition: "retire" } } });
}

/** The time of a turn is the database's, that of a save the clock of the server that made it. */
const CLOCKS_DIFFER_MS = 5 * 60_000;

/**
 * Whether a save has this turn. The runs are in their own order, and both their times are the database's: a save of an earlier run
 * never has it, whatever its own time says. When nobody knows whose save it is, it has to be clearly later than the turn.
 */
async function saveHasTurn(db: Db, companyId: string, stamp: NativeHarnessBackupStamp | undefined, turn: { at: number; runId: string; runCreatedAt: Date }): Promise<boolean> {
  if (!stamp) return false;
  const later = Date.parse(stamp.completedAt) - turn.at;
  const [stored] = await db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.scopeDigest, stamp.sessionScopeSha256), eq(nativeHarnessBackups.manifestSha256, stamp.manifestSha256))).limit(1);
  const savedRunId = stored?.runId ?? runOfSaveOnThisServer(stamp);
  const [saved] = savedRunId ? await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, savedRunId))) : [];
  if (!saved) return later >= CLOCKS_DIFFER_MS;
  const ofThisRunOrLater = savedRunId === turn.runId || saved.createdAt > turn.runCreatedAt;
  // It can be a save from the middle of that run. But when this is said of every sandbox, this server's clock is behind the database's.
  if (ofThisRunOrLater && later < 0) logger.warn({ companyId, turnRunId: turn.runId, savedRunId, saveBeforeTurnMs: -later },
    "a sandbox is kept: its last save is of the right run, but by the clocks it is older than the last turn");
  return ofThisRunOrLater && later >= 0;
}

/**
 * What this sandbox has of its conversations, for a start that would otherwise destroy it at once: "none" when no turn was ever sent
 * there, "only here" when the last turn of one of them is in no save out of this sandbox, else the last save of each. Every run that
 * takes a sandbox over has its own row, and the last save can stand on the row of the run before: all of them count, each for its own
 * conversation. A runner that never got a turn left nothing of a conversation.
 *
 * A run that went on from a save after a crash put the files of the turn that was cut aside in the same sandbox (putCrashedSessionAside).
 * They are in no save, and no later save of the conversation has them either.
 */
export async function turnsInSandbox(db: Db, lease: Pick<typeof environmentLeases.$inferSelect, "companyId" | "provider" | "providerLeaseId">): Promise<"none" | "only here" | { stamp: NativeHarnessBackupStamp; lastTurn: Date }[]> {
  if (!lease.provider || !lease.providerLeaseId) return "none";
  const rows = await db.select({ runId: heartbeatRuns.id, runCreatedAt: heartbeatRuns.createdAt, mode: heartbeatRuns.runtimeMode, session: heartbeatRuns.nativeSessionId, metadata: environmentLeases.metadata,
    cutTurnAside: sql<boolean>`coalesce(${heartbeatRuns.runnerProfileJson}->${LAST_SAVED_TURN_KEY}->>'sandbox', '') = 'restarted'`,
    lastTurn: sql<string | null>`(select date_trunc('milliseconds', max(turn.created_at)) from heartbeat_run_events turn where turn.company_id = ${heartbeatRuns.companyId} and turn.run_id = ${heartbeatRuns.id}
      and (turn.event_type like 'turn.%' or turn.event_type = any(${sql.param(PROVIDER_TURN_EVENT_TYPES)}::text[])))` })
    .from(environmentLeases).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId)));
  const turns = new Map<string, { at: number; runId: string; runCreatedAt: Date }>(), saves = new Map<string, NativeHarnessBackupStamp>();
  for (const { runId, runCreatedAt, mode, session, metadata, lastTurn, cutTurnAside } of rows) {
    if (cutTurnAside) return "only here";
    if (mode !== "native" && !await nativeRunNeverLaunchedRunner(db, runId, lease.companyId)) return "only here";
    const known = turns.get(session ?? runId), at = lastTurn ? new Date(lastTurn).getTime() : 0;
    // Each run of a conversation has its own turns, and the last of them is that of the last run.
    if (lastTurn) turns.set(session ?? runId, known && known.runCreatedAt > runCreatedAt ? { ...known, at: Math.max(known.at, at) } : { at: Math.max(known?.at ?? 0, at), runId, runCreatedAt });
    const stamp = readNativeHarnessBackupStamp(metadata?.nativeHarnessBackup, lease.providerLeaseId);
    const before = stamp && saves.get(stamp.normalizedSessionId);
    if (stamp && !(before && Date.parse(before.completedAt) >= Date.parse(stamp.completedAt))) saves.set(stamp.normalizedSessionId, stamp);
  }
  if (!turns.size) return "none";
  const last: { stamp: NativeHarnessBackupStamp; lastTurn: Date }[] = [];
  for (const [session, turn] of turns) {
    const stamp = saves.get(session);
    if (!await saveHasTurn(db, lease.companyId, stamp, turn)) return "only here";
    last.push({ stamp: stamp!, lastTurn: new Date(turn.at) });
  }
  return last;
}

/** When the cleanup next looks for replaced sandboxes: now, or after `waitMs` while their own runs are still live. */
export async function nextReplacedSandboxCleanupAt(db: Db, waitMs: number, now = Date.now()): Promise<number | null> {
  const later = sql`coalesce(${reviewAtSql()} > ${new Date(now).toISOString()}, false)`;
  const [row] = await db.select({ waiting: sql<boolean | null>`bool_and(${ownRunLiveSql()}) filter (where not ${later})`,
    reviewAt: sql<string | null>`min(${reviewAtSql()}) filter (where ${later})` })
    .from(environmentLeases).where(replacedSandboxCondition());
  if (row?.waiting != null) return row.waiting ? now + waitMs : now;
  return row?.reviewAt ? Date.parse(row.reviewAt) : null;
}

/** Hand every replaced sandbox that nothing needs any more to the pending cleanup. Its usual checks still decide between
 * a destroy and a stop that keeps an unsaved session. */
export async function cleanUpReplacedSandboxes(db: Db, now = new Date()): Promise<void> {
  const due = and(replacedSandboxCondition(), sql`not ${ownRunLiveSql()}`,
    sql`coalesce(${reviewAtSql()} <= ${now.toISOString()}, true)`);
  const filesTimeOver = sql<boolean>`coalesce(${filesKeptUntilSql()} <= ${now.toISOString()}, false)`;
  const leases = await db.select({ lease: environmentLeases, over: filesTimeOver }).from(environmentLeases).where(due).limit(100);
  for (const { lease, over } of leases) {
    // Its files are held, or their time is not over: it is only stopped.
    if (!over && !reusableSandboxRetired(lease)) {
      await prepareOwedWarmSandboxStop(db, lease, { condition: due });
      continue;
    }
    const metadata = over
      ? sql`jsonb_set(${environmentLeases.metadata}, array[${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, 'disposition']::text[], '"retire"'::jsonb)`
      : sql`${environmentLeases.metadata}`;
    await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
      status: "pending_cleanup", cleanupStatus: "failed", failureReason: REPLACED_SANDBOX_CLEANUP_REASON, releasedAt: now, updatedAt: now,
      metadata: sql`(${metadata} - ${ABANDONED_WORKSPACE_FILES_PARKED_KEY}::text - ${SANDBOX_PUT_AWAY_KEY}::text) || ${JSON.stringify({
        pendingCleanupInFlight: false, pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb`,
    }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.status, lease.status),
      over ? filesTimeOver : reusableSandboxRetiredSql(), due)),
    { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined, leaseId: lease.id });
  }
}
