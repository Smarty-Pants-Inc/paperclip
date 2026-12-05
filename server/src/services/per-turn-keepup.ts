import { and, eq, ne, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { notifyRetainedNativeSessionCleanup } from "./retained-native-session-cleanup-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS } from "@paperclipai/adapter-utils";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
// Read at call time only (this module and warm-sandbox-expiry import each other).
import { WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS, WARM_SANDBOX_IDLE_TIMEOUT_KEY } from "./warm-sandbox-expiry.js";

/**
 * Per-turn keep-up.
 *
 * A per-turn run on a reusable sandbox ends with a mandatory stop of its box,
 * so the next run on the task restores an archived box (about 20 s) instead of
 * resuming an idle one (about 2 s). For the environments a deployment lists,
 * a per-turn run that ENDED WELL defers that same stop by N minutes: its lease
 * is released `retained` with the stop owed on the lease row (due time, owner
 * `server`), and the warm sandbox expiry (`warm-sandbox-expiry.ts`) performs
 * the stop at the due time through the existing stop-only contract. That
 * scheduler is durable: the environment cleanup sweep runs at boot, so an
 * overdue stop runs at once after a restart.
 *
 * The next run of the same task takes the kept-up lease atomically before it
 * resumes the box (`takeKeptUpLease`), so the due stop can no longer claim it.
 *
 * Deploy-time settings only, read from the server's process environment:
 * - PAPERCLIP_PER_TURN_KEEPUP_MINUTES: whole minutes; 0, missing or invalid is
 *   today's behaviour (stop at the end of every per-turn run).
 * - PAPERCLIP_PER_TURN_KEEPUP_ENVIRONMENT_IDS: comma list of environment ids;
 *   empty means none.
 */

export const PER_TURN_KEEPUP_KEY = "perTurnKeepUp";
export const PER_TURN_KEEPUP_TAKEN_KEY = "perTurnKeepUpTaken";
export const PER_TURN_KEEPUP_SCHEMA = "paperclip.per-turn-keepup.v1";
/** Longest keep-up a deployment may set. */
export const PER_TURN_KEEPUP_MAX_MINUTES = 120;
/** A taken lease whose taker never recorded its own lease is still owed a stop this long after the take. */
export const PER_TURN_KEEPUP_TAKEN_FALLBACK_MS = 15 * 60_000;

export type PerTurnKeepUpSettings = { minutes: number; environmentIds: ReadonlySet<string> };

export function readPerTurnKeepUpSettings(env: NodeJS.ProcessEnv = process.env): PerTurnKeepUpSettings {
  const raw = (env.PAPERCLIP_PER_TURN_KEEPUP_MINUTES ?? "").trim();
  const parsed = /^\d+$/.test(raw) ? Number(raw) : 0;
  const minutes = Number.isSafeInteger(parsed) && parsed > 0 ? Math.min(parsed, PER_TURN_KEEPUP_MAX_MINUTES) : 0;
  const environmentIds = new Set((env.PAPERCLIP_PER_TURN_KEEPUP_ENVIRONMENT_IDS ?? "")
    .split(",").map(value => value.trim()).filter(Boolean));
  return { minutes, environmentIds };
}

/** Keep-up minutes for one environment; 0 means stop now, as today. */
export function perTurnKeepUpMinutesFor(environmentId: string | null | undefined,
  settings: PerTurnKeepUpSettings = readPerTurnKeepUpSettings()): number {
  if (!environmentId || settings.minutes <= 0 || !settings.environmentIds.has(environmentId)) return 0;
  return settings.minutes;
}

export type PerTurnKeepUpRecord = {
  schema: typeof PER_TURN_KEEPUP_SCHEMA;
  stopOwed: true;
  owner: "server";
  runId: string;
  keepUpMinutes: number;
  deferredAt: string;
  dueAt: string;
  dueAtMs: number;
};

export function readPerTurnKeepUp(metadata: Record<string, unknown> | null | undefined): PerTurnKeepUpRecord | null {
  const value = metadata?.[PER_TURN_KEEPUP_KEY];
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (record.schema !== PER_TURN_KEEPUP_SCHEMA || record.stopOwed !== true || record.owner !== "server"
    || typeof record.dueAtMs !== "number" || !Number.isFinite(record.dueAtMs)
    || typeof record.runId !== "string" || typeof record.dueAt !== "string") return null;
  return record as PerTurnKeepUpRecord;
}

export function perTurnKeepUpRecord(input: { runId: string; minutes: number; now?: Date }): PerTurnKeepUpRecord {
  const now = input.now ?? new Date();
  const dueAtMs = now.getTime() + input.minutes * 60_000;
  return { schema: PER_TURN_KEEPUP_SCHEMA, stopOwed: true, owner: "server", runId: input.runId,
    keepUpMinutes: input.minutes, deferredAt: now.toISOString(), dueAt: new Date(dueAtMs).toISOString(), dueAtMs };
}

/** SQL epoch ms of the owed stop on a kept-up (or taken) lease, or null. */
export function perTurnKeepUpDueAtSql() {
  const due = sql`${environmentLeases.metadata}->${PER_TURN_KEEPUP_KEY}->'dueAtMs'`;
  const fallback = sql`${environmentLeases.metadata}->${PER_TURN_KEEPUP_TAKEN_KEY}->'fallbackDueAtMs'`;
  return sql`(case when jsonb_typeof(${due}) = 'number' then (${due})::numeric
    when jsonb_typeof(${fallback}) = 'number' then (${fallback})::numeric end)`;
}

/** The run row says the run committed; read under the lease's company. */
export async function runCommittedForKeepUp(db: Db, input: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
  return run?.status === "succeeded";
}

/**
 * The next run of the same task takes a kept-up lease before it resumes the box:
 * one compare-and-swap on the exact retained row and its exact owed stop. A due
 * stop that read the row earlier then misses its own exact-metadata swap. A
 * taken row keeps a fallback due time, so it is never left without an owed stop
 * if the taker dies before it records its own lease.
 */
export async function takeKeptUpLease(db: Db, lease: {
  id: string; companyId: string; status: string; metadata: Record<string, unknown> | null;
}, input: { runId: string; now?: Date }): Promise<{ taken: true; metadata: Record<string, unknown>; waitedMs: number }
  | { taken: false }> {
  const keepUp = readPerTurnKeepUp(lease.metadata);
  if (lease.status !== "retained" || !keepUp) return { taken: false };
  const now = input.now ?? new Date();
  const waitedMs = Math.max(0, now.getTime() - Date.parse(keepUp.deferredAt));
  const taken = { runId: input.runId, takenAt: now.toISOString(), waitedMs, dueAt: keepUp.dueAt,
    fallbackDueAtMs: now.getTime() + PER_TURN_KEEPUP_TAKEN_FALLBACK_MS };
  const [updated] = await db.update(environmentLeases).set({
    updatedAt: now,
    metadata: sql`(${environmentLeases.metadata} - ${PER_TURN_KEEPUP_KEY}) || ${JSON.stringify({ [PER_TURN_KEEPUP_TAKEN_KEY]: taken })}::jsonb`,
  }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
    eq(environmentLeases.status, "retained"),
    sql`${environmentLeases.metadata}->${PER_TURN_KEEPUP_KEY} = ${JSON.stringify(lease.metadata![PER_TURN_KEEPUP_KEY])}::jsonb`,
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'`,
    // Never take a box whose stop is in flight (a sibling row's due stop or
    // any other stop-only cleanup on the same box).
    sql`not exists (select 1 from environment_leases stopping where stopping.id <> ${environmentLeases.id}
      and stopping.provider = ${environmentLeases.provider}
      and stopping.provider_lease_id = ${environmentLeases.providerLeaseId} and stopping.status = 'pending_cleanup')`,
  )).returning({ metadata: environmentLeases.metadata });
  if (!updated) return { taken: false };
  logger.info({ leaseId: lease.id, runId: input.runId, waitedMs, dueAt: keepUp.dueAt }, "deferred stop taken by next run");
  return { taken: true, metadata: updated.metadata ?? {}, waitedMs };
}

/** A take that missed means a stop on the box was claimed first (this row's
 * due stop, or a sibling row's stop of the same box). Wait, bounded, until no
 * stop is in flight on the box. `stopping` true at the bound means the caller
 * must not resume the box. */
export async function waitForKeptUpStopToSettle(db: Db, input: { leaseId: string; companyId: string; timeoutMs?: number;
  pollMs?: number }): Promise<{ status: string | null; stopping: boolean }> {
  const deadline = Date.now() + (input.timeoutMs ?? 90_000);
  for (;;) {
    const [row] = await db.select({ status: environmentLeases.status, provider: environmentLeases.provider,
      providerLeaseId: environmentLeases.providerLeaseId }).from(environmentLeases)
      .where(and(eq(environmentLeases.id, input.leaseId), eq(environmentLeases.companyId, input.companyId))).limit(1);
    const [stopping] = row?.provider && row.providerLeaseId ? await db.select({ id: environmentLeases.id })
      .from(environmentLeases).where(and(eq(environmentLeases.provider, row.provider),
        eq(environmentLeases.providerLeaseId, row.providerLeaseId), eq(environmentLeases.status, "pending_cleanup"))).limit(1)
      : [];
    if (!row || !stopping || Date.now() >= deadline) return { status: row?.status ?? null, stopping: Boolean(stopping) };
    await new Promise(resolve => setTimeout(resolve, input.pollMs ?? 500));
  }
}

/** Marker on the next run's own lease: it resumed a box that was kept up
 * (`taken`) or whose kept-up stop it waited out (`missed`). */
export const PER_TURN_KEEPUP_RESUMED_KEY = "perTurnKeepUpResumed";

/** Keep-up records are the server's own lease state: never sent to a provider
 * and never accepted back from one (a provider may echo lease metadata into
 * its resume result, which would copy the predecessor's owed stop onto the
 * next run's lease and block that run's own deferral). */
export const PER_TURN_KEEPUP_SERVER_KEYS = [PER_TURN_KEEPUP_KEY, PER_TURN_KEEPUP_TAKEN_KEY, PER_TURN_KEEPUP_RESUMED_KEY,
  "perTurnKeepUpSettled"] as const;

export function withoutPerTurnKeepUpKeys<T extends Record<string, unknown> | null | undefined>(metadata: T): T {
  if (!metadata || !PER_TURN_KEEPUP_SERVER_KEYS.some(key => Object.prototype.hasOwnProperty.call(metadata, key))) return metadata;
  const copy: Record<string, unknown> = { ...metadata };
  for (const key of PER_TURN_KEEPUP_SERVER_KEYS) delete copy[key];
  return copy as T;
}

/** Column references of one lease row by SQL alias (`environment_leases` for the unaliased table). */
function rowColumns(alias: string) {
  const c = (name: string) => sql.raw(`${alias}.${name}`);
  return { status: c("status"), metadata: c("metadata"), leasePolicy: c("lease_policy"), heartbeatRunId: c("heartbeat_run_id"),
    provider: c("provider"), providerLeaseId: c("provider_lease_id"), lastUsedAt: c("last_used_at") };
}

/**
 * Epoch ms at which a row's hold on its box ends: the owed per-turn keep-up
 * stop (or a dead taker's fallback), else the row's warm window end (the same
 * expression as `warmWindowEndsAtSql`).
 */
export function rowStopDueSql(alias: string) {
  const r = rowColumns(alias);
  const windowValue = sql`${r.metadata}->${WARM_SANDBOX_IDLE_TIMEOUT_KEY}`;
  const window = sql`least(coalesce(case when jsonb_typeof(${windowValue}) = 'number' and (${windowValue})::numeric > 0
    then (${windowValue})::numeric end, ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS}), ${PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS})`;
  return sql`coalesce(${owedKeptUpDueSql(r.metadata)},
    (extract(epoch from ${r.lastUsedAt}) * 1000 + ${window} + ${WARM_SANDBOX_IDLE_CLOSE_MARGIN_MS}))`;
}

/**
 * One per-box stop rule for warm and kept-up rows: a row no longer holds its
 * box against a stop when it is an ended run's retained reusable row, nothing
 * is in flight on it, and either it still owes its per-turn keep-up stop, or
 * its own stop is due (a warm row past its warm end, or a taken row whose taker
 * died). Live runs, stops in flight and every other row keep holding the box.
 * Never NULL.
 */
export function boxStopNonHolderSql(alias: string) {
  const r = rowColumns(alias);
  return sql`coalesce((${r.status} = 'retained' and ${r.leasePolicy} = 'reuse_by_environment'
    and coalesce(${r.metadata}->>'driver', '') <> 'plugin' and ${r.heartbeatRunId} is not null
    and ${r.provider} is not null and ${r.provider} <> 'local' and ${r.providerLeaseId} is not null
    and not (coalesce(${r.metadata}, '{}'::jsonb) ?| array['nativeWorkspaceExportResume',
      'sandboxStopAndRetain', 'workspaceRestoreRecovery', 'workspaceRecoveryCleanup', 'runnerTaskSourceConsumer',
      'portableTaskSuccessor', 'reusableLeaseSuccessor', 'reusableSandboxLeaseSuperseded',
      ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}])
    and coalesce(${r.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'
    and coalesce(${r.metadata}#>>'{legacyShutdownWorkspaceSettlement,state}', '') <> 'pending'
    and not exists (select 1 from heartbeat_runs holder_run where holder_run.id = ${r.heartbeatRunId}
      and holder_run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))
    and (jsonb_typeof(${r.metadata}->${PER_TURN_KEEPUP_KEY}->'dueAtMs') = 'number'
      or ${rowStopDueSql(alias)} <= extract(epoch from now()) * 1000)), false)`;
}

/** Epoch ms of an owed row's due stop (alias form of `perTurnKeepUpDueAtSql`). */
export function owedKeptUpDueSql(metadata: SQL) {
  return sql`(case when jsonb_typeof(${metadata}->${PER_TURN_KEEPUP_KEY}->'dueAtMs') = 'number'
    then (${metadata}->${PER_TURN_KEEPUP_KEY}->>'dueAtMs')::numeric
    else (${metadata}->${PER_TURN_KEEPUP_TAKEN_KEY}->>'fallbackDueAtMs')::numeric end)`;
}

/**
 * The box's confirmed stop settles every other row that still owed its
 * keep-up stop on the same box: one stop, every owed row released with a stop
 * receipt bound to itself, exactly as its own stop would have left it. Runs in
 * the stop's settle transaction.
 */
export async function settleKeptUpSiblingsAfterStop(tx: Db, lease: { id: string; companyId: string;
  provider: string | null; providerLeaseId: string | null }, stop: { state: "stopped" | "destroyed"; confirmedAt: string;
  requestId: string; pluginId: string | null; builtinProvider: string | null }): Promise<string[]> {
  if (!lease.provider || !lease.providerLeaseId) return [];
  const owed = await tx.select().from(environmentLeases).where(and(ne(environmentLeases.id, lease.id),
    eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    boxStopNonHolderSql("environment_leases"))).for("update");
  const settled: string[] = [];
  const now = new Date();
  for (const sibling of owed) {
    const bound = remoteTerminationReceipt(sibling, { providerLeaseId: sibling.providerLeaseId, state: stop.state });
    if (!bound || !sibling.heartbeatRunId) continue;
    const termination = { ...bound, confirmedAt: stop.confirmedAt };
    const stopped = stop.state === "stopped";
    const [updated] = await tx.update(environmentLeases).set({
      status: "released", cleanupStatus: "success", failureReason: stopped ? null : "workspace_source_unavailable",
      releasedAt: now, lastUsedAt: now, updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - ${PER_TURN_KEEPUP_KEY} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt') || ${JSON.stringify({
        remoteExecutionTermination: termination,
        ...(stopped ? { sandboxStopAndRetainReceipt: {
          schema: "paperclip.sandbox-stop-and-retain-receipt.v1", requestId: stop.requestId,
          companyId: sibling.companyId, runId: sibling.heartbeatRunId, leaseId: sibling.id,
          provider: sibling.provider, providerLeaseId: sibling.providerLeaseId,
          ...(stop.pluginId ? { pluginId: stop.pluginId, method: "environmentStopLease" }
            : { builtinProvider: stop.builtinProvider, method: "builtin.stopLease" }),
          confirmedAt: stop.confirmedAt,
        } } : {}),
        perTurnKeepUpSettled: { byLeaseId: lease.id, requestId: stop.requestId, state: stop.state, settledAt: now.toISOString() },
        pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0,
      })}::jsonb`,
    }).where(and(eq(environmentLeases.id, sibling.id), eq(environmentLeases.status, "retained"),
      sql`${environmentLeases.metadata} is not distinct from ${JSON.stringify(sibling.metadata)}::jsonb`))
      .returning({ id: environmentLeases.id });
    if (!updated) continue;
    await notifyRetainedNativeSessionCleanup(tx, { companyId: sibling.companyId, runId: sibling.heartbeatRunId });
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeRunProjection,
      JSON.stringify({ companyId: sibling.companyId, runId: sibling.heartbeatRunId }));
    settled.push(sibling.id);
  }
  if (settled.length) logger.info({ leaseId: lease.id, providerLeaseId: lease.providerLeaseId, settledLeaseIds: settled,
    state: stop.state }, "per-turn keep-up: box stop settled every owed row on the box");
  return settled;
}

/** This run took a kept-up box, or resumed one after waiting out its stop:
 * the previous per-turn Runner of the same session may still hold its ingress
 * there. The caller treats a lookup error as true (fail closed). */
export async function runTookKeptUpBox(db: Db, input: { companyId: string; runId: string;
  providerLeaseId: string | null }): Promise<boolean> {
  if (!input.providerLeaseId) return false;
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.providerLeaseId, input.providerLeaseId),
    sql`(${environmentLeases.metadata}->${PER_TURN_KEEPUP_TAKEN_KEY}->>'runId' = ${input.runId}
      or (${environmentLeases.heartbeatRunId} = ${input.runId}
        and ${environmentLeases.metadata}->${PER_TURN_KEEPUP_RESUMED_KEY}->>'runId' = ${input.runId}))`)).limit(1);
  return Boolean(row);
}
