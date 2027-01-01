import { and, asc, desc, eq, getTableColumns, getTableName, inArray, or, sql, Subquery, type SQL, type SQLWrapper } from "drizzle-orm";
import type { PgTable } from "drizzle-orm/pg-core";
import { companies, environmentLeases, heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { databaseWorkScopeKey, subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { logger } from "../middleware/logger.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { readEnvironmentLeaseController } from "./environment-lease-controller.js";
import { nativeRunNeverLaunchedRunner } from "./environment-lease-release-deferral.js";
import { environmentService } from "./environments.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { reusableSandboxAwaitsRun } from "./reusable-sandbox-kept-marker.js";
import { getRegisteredPluginWorkerManager } from "./plugin-worker-registry.js";
import { getSandboxProvider } from "./sandbox-provider-runtime.js";
import { keptSandboxRunning, notedAndNotStopped, prepareUnconfirmedSourceSandboxStop, SANDBOX_ALLOCATION_HOLDER_STATUSES, sandboxOfItsHolder, sendHoldersStopForHim,
  SANDBOX_WAKE_KEY, STOPPED_FOR_HOLDER_KEY } from "./sandbox-stop-and-retain.js";

/**
 * Fork: the sandboxes of a company on Emergency STOP. The server that holds an agent ends its turn and stops its sandbox
 * itself, or closes its idle session. The press leaves the lease alone: once it had moved a lease, nobody could write the
 * note "stop only, keep the files" on it any more, and nobody stopped that sandbox. Other servers leave it alone too: they
 * would take it from under a program that is still ending. What still runs after EMERGENCY_STOP_HOLDER_MS gets the note
 * from the worker below, on any server, also when the holder is gone. The stop itself can take another 20 s.
 */
export const EMERGENCY_STOP_HOLDER_MS = 20_000;

export function emergencyStopped() {
  return and(eq(companies.status, "paused"), eq(companies.pauseReason, "emergency_stop"));
}

const due = sql<string | null>`(extract(epoch from greatest(${companies.stoppedAt}, ${environmentLeases.acquiredAt})) * 1000 + ${EMERGENCY_STOP_HOLDER_MS})`;
const ofStoppedCompany = eq(companies.id, environmentLeases.companyId);
const stillRunning = () => or(keptSandboxRunning(), notedAndNotStopped());

async function nextEmergencySandboxStopAt(db: Db): Promise<number | null> {
  const rows = await db.select({ next: sql<string>`min(${due})` }).from(environmentLeases).innerJoin(companies, ofStoppedCompany)
    .where(and(emergencyStopped(), stillRunning()))
    .unionAll(db.select({ next: sql<string>`min(${wakeEndsAt})` }).from(environmentLeases).innerJoin(companies, ofStoppedCompany).where(sandboxWakeUnsettled()));
  const deadlines = rows.flatMap(row => row.next === null ? [] : [Number(row.next)]);
  return deadlines.length ? Math.min(...deadlines) : null;
}

const wakeEndsAt = sql`(${environmentLeases.metadata}#>>'{sandboxWakeAttempt,until}')::numeric`;

/** A sandbox of a stopped company that says it is stopped, while a wake is on its way to it or got no answer. A start tries for
 * six minutes at most, so an older mark isn't of this STOP. The date comes first: it spares reading the long column. */
function recentRelease(stoppedAt: SQLWrapper) {
  return and(eq(environmentLeases.status, "released"),
    sql`${environmentLeases.updatedAt} > ${stoppedAt} - interval '10 minutes'`);
}

function wakeInFlight() {
  return and(
    sql`${environmentLeases.metadata}->${SANDBOX_WAKE_KEY}->>'leaseId' = ${environmentLeases.id}::text`,
    sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' is distinct from 'destroyed'`,
  );
}

export function sandboxWakeUnsettled() {
  return and(emergencyStopped(), recentRelease(companies.stoppedAt), wakeInFlight());
}

// Read the company's STOP time once in the lease query's own snapshot. CASE keeps the metadata
// closed on old releases and when there is no such STOP (the scalar subquery returns NULL).
export function sandboxWakeUnsettledForCompany(db: Db, companyId: string) {
  const stop = db.select({ at: companies.stoppedAt }).from(companies).where(and(eq(companies.id, companyId), emergencyStopped()));
  return and(eq(environmentLeases.companyId, companyId),
    sql`case when ${recentRelease(sql`(${stop})`)} then ${wakeInFlight()} else false end`);
}

/** The company is on Emergency STOP: a start may not wake a sandbox again, nor take a new one instead. */
export class StartRefusedByEmergencyStop extends Error {}

export async function refuseStartOnEmergencyStop(db: Db, companyId: string): Promise<void> {
  // A press holds this row until it commits. Read by its id alone, and with the lock a press minds, so that this waits for it and sees it.
  const [company] = await db.select({ status: companies.status, reason: companies.pauseReason }).from(companies)
    .where(eq(companies.id, companyId)).for("share");
  if (company?.status === "paused" && company.reason === "emergency_stop") throw new StartRefusedByEmergencyStop("Emergency STOP: no sandbox is woken.");
}

/** One try to wake a sandbox. Its mark is committed first, so a press sees either the mark, or the start sees the press. */
export async function wakeSandboxUnlessStopped<T>(db: Db, lease: { id: string; companyId: string }, timeoutMs: number, wake: () => Promise<T>): Promise<T> {
  const mark = (tx: Db, until: number) => tx.update(environmentLeases).set({ updatedAt: new Date(),
    metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [SANDBOX_WAKE_KEY]: { leaseId: lease.id, until } })}::jsonb` })
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId)));
  await db.transaction(async tx => {
    await mark(tx as unknown as Db, Date.now() + timeoutMs + 5_000);
    await refuseStartOnEmergencyStop(tx as unknown as Db, lease.companyId);
  });
  try { return await wake(); }
  catch (error) {
    // It can have started all the same. During a STOP the worker below stops it, and until then nobody reads that it is.
    await db.transaction(async tx => {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.emergencyStop, lease.companyId);
      await mark(tx as unknown as Db, 0);
    }).catch(() => undefined);
    throw error;
  }
}

/** As the lease is now, under its lock: the note is only written on the row that was read. */
async function runningSandboxOfStoppedCompany(tx: Db, leaseId: string, wokenToo = false) {
  const [row] = await tx.select({ lease: environmentLeases }).from(environmentLeases).innerJoin(companies, ofStoppedCompany)
    .where(and(eq(environmentLeases.id, leaseId), emergencyStopped(), or(stillRunning(), wokenToo ? sandboxWakeUnsettled() : undefined))).for("update", { of: environmentLeases });
  return row?.lease;
}

/** The holder's own note, when somebody has written on the lease since the holder read it. During a STOP other servers do. */
export async function prepareHoldersEmergencyStop(db: Db, leaseId: string) {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db, lease = await runningSandboxOfStoppedCompany(tx, leaseId);
    return lease && lease.status !== "pending_cleanup" && heldHere(lease.metadata) ? prepareUnconfirmedSourceSandboxStop(tx, lease) : null;
  });
}

const heldHere = (metadata: unknown) => readEnvironmentLeaseController(metadata)?.bootId === currentControllerBootId();

/** Writes the notes. The sweep of pending cleanups sends the stops. Returns whether there is a new one. */
async function stopSandboxesOfStoppedCompanies(db: Db): Promise<boolean> {
  const rows = await db.select({ id: environmentLeases.id }).from(environmentLeases).innerJoin(companies, ofStoppedCompany)
    .where(or(and(emergencyStopped(), stillRunning(), sql`${due} <= ${Date.now()}`), and(sandboxWakeUnsettled(), sql`${wakeEndsAt} <= ${Date.now()}`)))
    .orderBy(asc(environmentLeases.acquiredAt));
  let handed = false;
  // One that fails must not keep those behind it running: it is still due, so the next look tries it again.
  for (const { id } of rows) await db.transaction(async transaction => {
    const tx = transaction as unknown as Db, lease = await runningSandboxOfStoppedCompany(tx, id, true);
    if (!lease) return;
    // A sandbox that was only being woken is never removed for want of a stop. The page goes on saying that it isn't confirmed.
    if (lease.status === "released" && stopUnsupported(db, lease)) return;
    const moved = lease.status === "pending_cleanup" ? await sendHoldersStopForHim(tx, lease) : stopUnsupported(db, lease)
      ? await environmentService(tx).releaseLease(id, "pending_cleanup", { failureReason: "company_emergency_stop", cleanupStatus: "pending" })
      : await prepareUnconfirmedSourceSandboxStop(tx, lease, { [STOPPED_FOR_HOLDER_KEY]: { leaseId: id } });
    if (moved) handed = true;
  }).catch(error => logger.warn({ err: error, leaseId: id }, "Emergency STOP could not note a sandbox"));
  return handed;
}

/** The agent's program can still be in this sandbox, and goes on when it wakes: nobody has seen it end. */
export function stoppedForHolder(lease: { id: string; metadata: unknown }): boolean {
  return ((lease.metadata as Record<string, unknown> | null)?.[STOPPED_FOR_HOLDER_KEY] as { leaseId?: unknown } | undefined)?.leaseId === lease.id;
}

/** Whether this run's sandbox still belongs to another server, or to nobody, during a STOP. It does until it is down. */
export async function leftToHolderOnEmergencyStop(db: Db, runId: string): Promise<boolean> {
  const [held] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).innerJoin(companies, ofStoppedCompany)
    .where(and(eq(environmentLeases.heartbeatRunId, runId), emergencyStopped(), sandboxOfItsHolder())).limit(1);
  return held !== undefined && !heldHere(held.metadata);
}

/** Whether a stop of this run's sandbox has to wait for the worker below. The holder sends it only when he has seen the agent's
 * program end: a sandbox that goes down with the program in it needs the mark that says so. */
export async function stopWaitsOnEmergencyStop(db: Db, runId: string): Promise<boolean> {
  const [held] = await db.select({ companyId: environmentLeases.companyId, metadata: environmentLeases.metadata,
    endSeen: sql<boolean>`coalesce(${nativeRunFinalizations.failureDetail}#>>'{warmSessionClosed,controllerBootId}' = ${nativeRunFinalizations.controllerBootId}::text, false)`,
    native: sql<boolean>`${nativeRunFinalizations.controllerBootId} is not null` }).from(environmentLeases).innerJoin(companies, ofStoppedCompany)
    .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, environmentLeases.heartbeatRunId))
    .where(and(eq(environmentLeases.heartbeatRunId, runId), emergencyStopped(), sandboxOfItsHolder())).limit(1);
  if (!held) return false;
  return !heldHere(held.metadata) || held.native && !held.endSeen && !await nativeRunNeverLaunchedRunner(db, runId, held.companyId);
}

/** Turns that the STOP cut on a server that is gone. Another one could only cancel the run, so nothing has recorded that its files
 * are to be saved, and nobody else would get the folder for up to an hour. That is recorded once the sandbox is down and the
 * server's claim on the turn has run out: a server that was only slow does it itself. Whichever server closed the run wrote its
 * own reason on it, so this asks when: a run that somebody had stopped before the STOP is not of it. */
function turnsLeftByTheirServer(db: Db) {
  // Every run has a company, even after Resume. OFFSET 0 keeps the company/status lookup
  // and each run-key lookup separate so a sweep needn't scan all finalizations or leases.
  const lookup = <T extends PgTable>(table: T, condition: SQL) => new Subquery<T["_"]["name"], T["_"]["columns"]>(
    sql`select * from ${table} where ${condition} offset 0`, getTableColumns(table), getTableName(table),
  );
  return db.select({ runId: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, ownedUntil: nativeRunFinalizations.leaseExpiresAt, down: sql<boolean>`${environmentLeases.status} = 'released'` })
    .from(companies)
    .crossJoinLateral(lookup(heartbeatRuns, sql`${heartbeatRuns.companyId} = ${companies.id} and ${heartbeatRuns.status} = 'cancelled'
      and ${heartbeatRuns.finishedAt} > now() - interval '1 day'`))
    .crossJoinLateral(lookup(nativeRunFinalizations, sql`${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
      and ${nativeRunFinalizations.phase} = 'observed' and ${nativeRunFinalizations.resultId} is null`))
    .crossJoinLateral(lookup(environmentLeases, eq(environmentLeases.heartbeatRunId, nativeRunFinalizations.runId)))
    .where(and(
      sql`${heartbeatRuns.finishedAt} >= (${environmentLeases.metadata}#>>'{stoppedForHolder,stoppedAt}')::timestamptz - interval '1 second'`,
      inArray(environmentLeases.status, ["pending_cleanup", "released"]), sql`${environmentLeases.metadata}->${STOPPED_FOR_HOLDER_KEY}->>'leaseId' = ${environmentLeases.id}::text`));
}

/** On every server that runs agents, so that it depends on none of them. It looks at a STOP, at a Resume and when a sandbox is due. */
export function registerEmergencySandboxStops(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean,
  sweepPendingCleanups: () => Promise<unknown>, releaseRun: (run: { runId: string; companyId: string; agentId: string; status: string }) => Promise<unknown>) {
  const spacingMs = 5_000;
  let looked = false, next: number | null = null;
  return coordinator.register(DELIVERY_QUEUES.emergencyStop, {
    retryMs: spacingMs,
    onSettled: () => { looked = false; },
    async run() {
      if (!canRun()) return;
      looked = true;
      if (await stopSandboxesOfStoppedCompanies(db)) await sweepPendingCleanups();
      const due = await nextEmergencySandboxStopAt(db);
      // A sandbox can still be on its way when its server dies. Nothing says when it is there, so a STOP is looked at again for a while.
      const [fresh] = due === null ? await db.select({ id: companies.id }).from(companies)
        .where(and(emergencyStopped(), sql`${companies.stoppedAt} > now() - interval '15 minutes'`)).limit(1) : [];
      next = due === null ? fresh ? Date.now() + 30_000 : null : Math.max(due, Date.now() + spacingMs);
      for (const { ownedUntil, down, ...run } of await turnsLeftByTheirServer(db)) {
        const waitMs = (ownedUntil?.getTime() ?? 0) - Date.now();
        if (down && waitMs <= 0) {
          // The server that closed it can have said only that its agent is paused. The check of assigned work never continues
          // such a run: it would put the task to a person as soon as the agent is ready again.
          await db.update(heartbeatRuns).set({ errorCode: "company_emergency_stop" })
            .where(and(eq(heartbeatRuns.id, run.runId), eq(heartbeatRuns.errorCode, "agent_not_invokable")));
          await releaseRun({ ...run, status: "cancelled" });
        }
        next = Math.min(next ?? Infinity, Date.now() + Math.max(waitMs, 30_000));
      }
    },
    hasPending: async () => !looked,
    nextRunAt: () => next,
  });
}

/** Only a provider that runs here can say that it has no stop. */
function stopUnsupported(db: Db, lease: typeof environmentLeases.$inferSelect): boolean {
  if (!lease.metadata?.sandboxProviderPlugin) return !getSandboxProvider(lease.provider!)?.stopLease;
  const pluginId = String(lease.metadata.pluginId), manager = getRegisteredPluginWorkerManager(db);
  return manager?.isRunning(pluginId) === true && !manager.getWorker(pluginId)?.supportedMethods.includes("environmentStopLease");
}

/** A save of the files stops a running sandbox first, also one that has its note: until it is down it is its holder's. And it
 * wakes a stopped one: where the agent's program was still in it, the turn would go on, so that save waits for Resume. It waits
 * for the agent's own Resume too, when he is held himself, by hand or by his budget. Not once somebody else has the task. */
export function saveWaitsOnEmergencyStop() {
  const programInIt = sql`held.metadata->${STOPPED_FOR_HOLDER_KEY}->>'leaseId' = held.id::text`;
  return sql`(exists (select 1 from environment_leases held join companies company on company.id = held.company_id
    where held.heartbeat_run_id = ${heartbeatRuns.id} and company.status = 'paused' and company.pause_reason = 'emergency_stop'
      and (held.status in ('active', 'pending_cleanup') or ${programInIt}))
    or exists (select 1 from environment_leases held join agents agent on agent.id = ${heartbeatRuns.agentId} and agent.company_id = held.company_id
      join issues task on task.id = ${issueRecoveryActions.sourceIssueId} and task.assignee_agent_id = agent.id
    where held.heartbeat_run_id = ${heartbeatRuns.id} and ${programInIt}
      and agent.status = 'paused' and agent.lifecycle_holds - 'company_paused'::text <> '[]'::jsonb))`;
}

const stoppedCompanies = new WeakMap<object, { ids: Promise<Set<string>> | null; readAt: number }>();

/** The holder may still be at work when its sandbox is stopped for it, and its next command would wake the sandbox. Every
 * command asks here, so the database is only read for a stopped company, after a STOP or a Resume was heard, and every 5 s:
 * a server that hung through the STOP sends its first command before it hears of it. */
export async function refuseAfterEmergencyStop(db: Db, lease: { companyId: string; provider: string | null; providerLeaseId: string | null }) {
  const scope = databaseWorkScopeKey(db);
  if (scope === db || !lease.provider || !lease.providerLeaseId) return;
  const known = stoppedCompanies.get(scope) ?? { ids: null, readAt: 0 };
  if (!stoppedCompanies.has(scope)) {
    stoppedCompanies.set(scope, known);
    subscribeDatabaseWork(db, DELIVERY_QUEUES.emergencyStop, event => { if (event === "settled") known.ids = null; });
  }
  if (performance.now() - known.readAt > 5_000) known.ids = null;
  if (!known.ids) known.readAt = performance.now();
  const read = known.ids ??= db.select({ id: companies.id }).from(companies).where(emergencyStopped())
    .then(rows => new Set(rows.map(row => row.id)));
  const stopped = await read.catch(() => { if (known.ids === read) known.ids = null; return null; });
  if (!stopped?.has(lease.companyId)) return;
  const [row] = await db.select({ id: environmentLeases.id, status: environmentLeases.status, metadata: environmentLeases.metadata })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId)))
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt)).limit(1);
  if (row && row.status !== "active" && row.status !== "retained" && stoppedForHolder(row)) {
    throw new Error("Emergency STOP: this sandbox is stopped.");
  }
}

/** Fork: a sandbox that the server has stopped itself refuses every command, and who asks it again and again learns nothing more.
 * Marks such a refusal with `sandboxStopConfirmed`. A sandbox that is just being woken refuses with the same words, so the refusal
 * alone says nothing. No lease may hold the sandbox, and its newest one needs the receipt of the stop, which a wake for file recovery
 * takes away first. (A Runner that stays warm goes on under the leases of later runs.) Nor is it the last word of a sandbox that holds
 * the only copy of a turn: the task's next run wakes it once more, and its session goes on there. The mark proves nothing about the
 * Runner's work, and nobody may start another Runner because of it. */
export async function markOwnSandboxStop(db: Db, lease: { companyId: string; provider: string | null; providerLeaseId: string | null }, error: unknown): Promise<void> {
  if (!lease.provider || !lease.providerLeaseId || !(error instanceof Error) || sandboxProviderFailureLabel(error).label !== "sandbox_not_running") return;
  try {
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId))).orderBy(desc(environmentLeases.acquiredAt));
    if (!leases[0] || !hasRemoteTerminationReceipt(leases[0]) || reusableSandboxAwaitsRun(leases[0])
      || leases.some(row => (SANDBOX_ALLOCATION_HOLDER_STATUSES as readonly string[]).includes(row.status))) return;
    Object.assign(error, { sandboxStopConfirmed: true });
  } catch { /* Without an answer from the database the refusal stays what it was. */ }
}
