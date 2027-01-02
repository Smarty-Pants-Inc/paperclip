import { setTimeout as delay } from "node:timers/promises";
import { and, eq, isNotNull, isNull, sql, type SQL } from "drizzle-orm";
import {
  DATABASE_CONNECTION_FENCED, afterTransactionCommit, assertDeclaredDatabaseEndpoints, controllerBootApplicationName, controllerInstanceLeaseDb,
  controllerInstanceLeaseDbWithoutStatementTimeout, controllerInstances, parseDirectDatabaseEndpoints,
  setDatabaseConnectionFence, type Db,
} from "@paperclipai/db";
import { readRepositoryBuildCommit } from "../build-commit.js";
import { publishDatabaseWorkHint } from "@paperclipai/db/work-signals";
import { logger } from "../middleware/logger.js";
import {
  UNKNOWN_PROCESS_SPACE, currentControllerBootId, currentProcessSpaceHash, onControllerStamp,
} from "./controller-process-identity.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { lockControllerRowForUpdate, readRunControllerReadiness } from "./run-start-handover.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import {
  normalizePeerInternalUrl,
  resolveControllerPeerMetadata,
  type ControllerPeerMetadata,
} from "./peer-ipc.js";
import { preparedStatement, supportsPreparedStatements } from "./prepared-statements.js";
import { idleWorkSnapshot, setControllerLeaseQuiesce, subscribeIdleWorkSettled } from "./task-admission.js";

export const CONTROLLER_LEASE_TTL_MS = 90_000;
export const CONTROLLER_LEASE_RENEW_MS = 30_000;
/** Renewal attempts start failing from their own start; this boot stops after this long while holding work. */
export const CONTROLLER_LEASE_SELF_FENCE_MS = 60_000;
/** A prover fences a boot only this long after the boot's last sign of life. */
export const CONTROLLER_LEASE_FENCE_GRACE_MS = 30_000;

const MAX_CONFIGURED_LEASE_MS = 24 * 60 * 60_000;

function readPositiveMsEnv(name: string, fallback: number, minMs: number): number {
  const raw = process.env[name]?.trim();
  if (!raw || !/^\d+$/.test(raw)) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isSafeInteger(parsed) && parsed >= minMs && parsed <= MAX_CONFIGURED_LEASE_MS ? parsed : fallback;
}

export function effectiveControllerLeaseTtlMs(): number {
  return readPositiveMsEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", CONTROLLER_LEASE_TTL_MS, 1_000);
}

export function effectiveControllerLeaseRenewMs(): number {
  const ttlMs = effectiveControllerLeaseTtlMs();
  const maxSafeRenewMs = Math.max(250, Math.floor(ttlMs / 2));
  const defaultRenewMs = Math.min(CONTROLLER_LEASE_RENEW_MS, Math.max(250, Math.floor(ttlMs / 3)));
  return Math.min(readPositiveMsEnv("PAPERCLIP_CONTROLLER_LEASE_RENEW_MS", defaultRenewMs, 250), maxSafeRenewMs);
}

export function effectiveControllerLeaseFenceGraceMs(): number {
  const ttlMs = effectiveControllerLeaseTtlMs();
  const defaultFenceGraceMs = Math.min(CONTROLLER_LEASE_FENCE_GRACE_MS, Math.max(250, Math.floor(ttlMs / 3)));
  return readPositiveMsEnv("PAPERCLIP_CONTROLLER_LEASE_FENCE_GRACE_MS", defaultFenceGraceMs, 250);
}

export function effectiveControllerLeaseSelfFenceMs(): number {
  const ttlMs = effectiveControllerLeaseTtlMs();
  const renewMs = effectiveControllerLeaseRenewMs();
  // Ensure renewMs + selfFenceMs <= ttlMs < ttlMs + fenceGraceMs so a failing owner
  // always stops before any peer can fence it after its last successful renewal.
  const maxSafeSelfFenceMs = Math.max(500, ttlMs - renewMs);
  const defaultSelfFenceMs = Math.min(CONTROLLER_LEASE_SELF_FENCE_MS, maxSafeSelfFenceMs);
  return Math.min(readPositiveMsEnv("PAPERCLIP_CONTROLLER_LEASE_SELF_FENCE_MS", defaultSelfFenceMs, 500), maxSafeSelfFenceMs);
}

/** A stamp counts as held work for a full lease, so a slow ownership write commits before the lease can lapse. */
const effectiveStampCommitGraceMs = () => effectiveControllerLeaseTtlMs();
/** A settle of other work re-checks holdings at most this often. */
const effectiveSettleRecheckMinMs = () => Math.min(5_000, effectiveControllerLeaseRenewMs());
/** A renewal that has not answered within this bound counts as failed. */
const RENEW_TIMEOUT_MS = 10_000;
const effectiveRenewTimeoutMs = () => Math.min(RENEW_TIMEOUT_MS, Math.max(500, effectiveControllerLeaseSelfFenceMs()));
/** Server-side cancel for a renewal statement, below the client timeout. */
export const RENEW_STATEMENT_TIMEOUT_MS = 8_000;
const effectiveRenewStatementTimeoutMs = () => Math.min(RENEW_STATEMENT_TIMEOUT_MS, Math.max(250, effectiveRenewTimeoutMs() - 250));
const effectiveRetryMs = () => Math.min(5_000, effectiveControllerLeaseRenewMs());

export type ControllerInstanceState = "live" | "grace" | "expired" | "fenced" | "stopped";
/** "holding" saw an in-progress record held by this boot; "holding_stamp" held only for a recent stamp. */
type RenewResult = "holding" | "holding_stamp" | "idle" | "fenced";
/** A stamp whose record no renewal has seen keeps the lease held until the server's tracked work next settles
 * (its write then committed or rolled back), and at most this long. */
const UNOBSERVED_STAMP_CAP_MS = 10 * 60_000;
const effectiveUnobservedStampCapMs = () => {
  const overrideTtlMs = readPositiveMsEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", -1, 1_000);
  if (overrideTtlMs < 0) return UNOBSERVED_STAMP_CAP_MS;
  return Math.min(UNOBSERVED_STAMP_CAP_MS, Math.max(overrideTtlMs * 2, 1_000));
};

type LeaseState = {
  onLost: (reason: "fenced" | "lease_lost") => void;
  now: () => number;
  renew: (stampedRecently: boolean) => Promise<RenewResult>;
  lastStampAt: number;
  /** Start of the first renewal attempt in the current failing streak. */
  failingSince: number | null;
  /** Renewal is due: this boot stamped work, or its last renewal found work it still holds. */
  active: boolean;
  epoch: number | null;
  stopped: boolean;
  /** Wall-clock time of the last stamp (the stamp window follows the server's clock). */
  lastStampWallAt: number;
  lastTickAt: number;
  /** Counts stamps, so a stamp taken while a renewal is in flight is never lost. */
  stampSeq: number;
  /** Wall time of the oldest stamp no renewal has yet seen a held record for. */
  unobservedStampSince: number | null;
  /** Another tracked unit of work overlapped the last renewal, so its settle invalidates the holding check at once. */
  sawOtherWorkDuringTick: boolean;
  /** True while running inside the coordinator worker wrapper (which holds one active tracked token for this run). */
  coordinatorRunActive: boolean;
  /** Worker handle registered with the coordinator, compared against settle owner identity to absorb self-settles. */
  workerHandle: object | null;
  /** End-of-tick generation recorded when only the coordinator run token remained active. */
  ownRunEndGeneration: number | null;
  /** Bounded settle-recheck deadline when a non-self settle fell inside the 5 s rate-limit window. */
  settleRecheckAt: number | null;
  unsubscribe: () => void;
  wake: () => void;
  reschedule: () => void;
};

let state: LeaseState | null = null;
let registeredDb: Db | null = null;

export function controllerInstanceLeaseEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env.PAPERCLIP_CONTROLLER_INSTANCE_LEASE !== "off";
}

function exitOnLostLease(reason: "fenced" | "lease_lost") {
  logger.fatal({ reason }, "controller instance lease lost while holding work; stopping so a newer server can recover it");
  process.exit(1);
}

/**
 * With cross-process work, every database connection of this process carries the boot's exact tag,
 * goes to an endpoint declared in PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS, and is refused
 * once another server has fenced this boot; the server then stops. The configured connection
 * strings are checked at once. Without the switch nothing is installed and the setting is not read.
 * Call before the first database connection.
 */
export function installControllerConnectionFence(connectionStrings: readonly (string | undefined)[]): void {
  if (!crossProcessWorkEnabled()) {
    setDatabaseConnectionFence(null);
    return;
  }
  setDatabaseConnectionFence({
    bootId: currentControllerBootId(),
    buildCommit: readRepositoryBuildCommit(),
    directEndpoints: parseDirectDatabaseEndpoints(process.env.PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS),
    onRefused: (error) => {
      if ((error as { code?: unknown } | null)?.code !== DATABASE_CONNECTION_FENCED) {
        logger.error({ err: error }, "database connection refused at admission");
        return;
      }
      const current = state;
      setControllerLeaseQuiesce(true);
      if (current) current.stopped = true;
      (current?.onLost ?? exitOnLostLease)("fenced");
    },
  });
  // Every configured endpoint is checked now, before any work; an unlisted one stops startup.
  assertDeclaredDatabaseEndpoints(connectionStrings.filter((value): value is string => Boolean(value)));
}

/** In-progress records stamped with this boot id: the process-owned kinds of the ownership registry. */
function holdsStampedWorkSql(bootId: string) {
  // An import or plugin job claim: the claim table exists only with cross-process work.
  const claims = crossProcessWorkEnabled()
    ? sql`
    or exists (select 1 from process_work_claims where boot_id = ${bootId}::uuid)` : sql``;
  return sql`(
    exists (select 1 from environment_leases where
      (status = 'active' and metadata->'leaseController'->>'bootId' = ${bootId})
      or (status = 'pending_cleanup' and metadata->>'pendingCleanupInFlight' = 'true'
        and metadata->'pendingCleanupController'->>'bootId' = ${bootId}))
    or exists (select 1 from sandbox_creation_operations where state = 'pending' and metadata->'creationController'->>'bootId' = ${bootId})
    or exists (select 1 from workspace_operations where status in ('running', 'pending') and metadata->'finalizeOwner'->>'bootId' = ${bootId})
    or exists (select 1 from workspace_operations where status = 'running' and metadata->'commandOwner'->>'bootId' = ${bootId})
    or exists (select 1 from workspace_operations, jsonb_each(case when jsonb_typeof(metadata#>'{saveWork,owners}') = 'object'
        then metadata#>'{saveWork,owners}' else '{}'::jsonb end) as save_owner(invocation_id, stamp)
      where status in ('running', 'pending') and phase = 'remote_workspace_snapshot' and save_owner.stamp->>'bootId' = ${bootId})
    or exists (select 1 from agents where lifecycle_operation->'leaseHolder'->>'bootId' = ${bootId})
    or exists (select 1 from native_run_finalizations where lease_owner is not null
      and lease_holder->>'token' = lease_owner and lease_holder->>'bootId' = ${bootId})
    or exists (select 1 from native_run_finalizations where controller_boot_id = ${bootId}
      and phase not in ('committed', 'terminal_failure', 'applied'))
    or exists (select 1 from heartbeat_runs where status = 'running' and controller_boot_id::text = ${bootId})
    or exists (select 1 from company_skill_repository_snapshots where maintenance_at is not null
      and storage is null
      and upload->'ownerStamp'->>'bootId' = ${bootId}
      and (upload->>'expiresAt')::timestamptz > now())${claims})`;
}

function validatedPeerMetadata(
  override?: Partial<ControllerPeerMetadata>,
): ControllerPeerMetadata {
  const fromEnv = resolveControllerPeerMetadata();
  if (!override) return fromEnv;
  const internalUrl = override.internalUrl !== undefined
    ? (override.internalUrl === null ? null : normalizePeerInternalUrl(override.internalUrl))
    : fromEnv.internalUrl;
  return {
    internalUrl,
    processRole: override.processRole !== undefined ? override.processRole : fromEnv.processRole,
    cohortId: override.cohortId !== undefined ? override.cohortId : fromEnv.cohortId,
  };
}

/**
 * One statement: create this boot's row on first use, and extend its lease only while the boot
 * holds work (a stamp within the TTL, or an in-progress record stamped with its boot id).
 * Returns whether it still holds work, or that a newer boot fenced it.
 */
function renewInDatabase(
  db: Db,
  peerMetadataOverride?: Partial<ControllerPeerMetadata>,
): (stampedRecently: boolean) => Promise<RenewResult> {
  return async stampedRecently => {
    const bootId = currentControllerBootId();
    const peerMetadata = validatedPeerMetadata(peerMetadataOverride);
    const records = holdsStampedWorkSql(bootId);
    const holds = sql`(${stampedRecently} or ${records})`;
    const expires = sql`now() + ${`${effectiveControllerLeaseTtlMs()} milliseconds`}::interval`;
    // Cross-process work: a boot that a prover decided to fence ("closing") renews nothing.
    const notClosing = crossProcessWorkEnabled() ? sql` and controller_instances.fenced_by_epoch is null` : sql``;
    // Its own connection: a busy main pool (request bursts at a traffic switch,
    // a replacement's startup pass) must not delay the proof that this boot is
    // alive. One statement per renewal, so an idle boot's last check stays a
    // single round trip. The connection's own statement_timeout (below the
    // client timeout) makes the server cancel a slow renewal, so it never holds
    // the connection the next renewal needs.
    const renew = (lease: Db) => lease.execute(sql`
      insert into controller_instances (boot_id, process_space, pid, lease_expires_at, internal_url, process_role, cohort_id)
      values (${bootId}, ${currentProcessSpaceHash()}, ${process.pid}, ${expires}, ${peerMetadata.internalUrl}, ${peerMetadata.processRole}, ${peerMetadata.cohortId})
      on conflict (boot_id) do update set
        lease_expires_at = case when ${holds} then ${expires} else controller_instances.lease_expires_at end,
        renewed_at = case when ${holds} then now() else controller_instances.renewed_at end,
        internal_url = coalesce(${peerMetadata.internalUrl}, controller_instances.internal_url),
        process_role = coalesce(${peerMetadata.processRole}, controller_instances.process_role),
        cohort_id = coalesce(${peerMetadata.cohortId}, controller_instances.cohort_id)
      where controller_instances.fenced_at is null and controller_instances.stopped_at is null${notClosing}
      returning epoch, ${holds} as holds, ${records} as records`) as unknown as Promise<Array<{ epoch: string | number; holds: boolean; records: boolean }>>;
    let rows: Awaited<ReturnType<typeof renew>>;
    try {
      rows = await renew(controllerInstanceLeaseDb(db, { statementTimeoutMs: effectiveRenewStatementTimeoutMs() }));
    } catch (error) {
      // A connection pooler may refuse the startup parameter: renew without it.
      if (!/unsupported startup parameter/i.test(error instanceof Error ? error.message : String(error))) throw error;
      logger.warn({ err: error }, "controller instance lease connection refused statement_timeout; renewing without it");
      rows = await renew(controllerInstanceLeaseDbWithoutStatementTimeout(db));
    }
    const row = rows[0];
    if (!row) return "fenced";
    if (state) state.epoch = Number(row.epoch);
    return row.records ? "holding" : row.holds ? "holding_stamp" : "idle";
  };
}

function withTimeout<T>(work: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([work, new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("controller instance lease renewal timed out")), ms);
  })]).finally(() => clearTimeout(timer));
}

/**
 * Registers this boot's lease with the shared delivery coordinator. The lease is renewed only
 * while the boot holds work, so an idle boot issues no statements and its database can sleep.
 */
export function registerControllerInstanceLeaseWork(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  options: {
    onLost?: (reason: "fenced" | "lease_lost") => void;
    now?: () => number;
    renew?: (stampedRecently: boolean) => Promise<RenewResult>;
    peerMetadata?: Partial<ControllerPeerMetadata>;
  } = {}) {
  registeredDb = db;
  const current: LeaseState = {
    onLost: options.onLost ?? exitOnLostLease, now: options.now ?? (() => performance.now()),
    renew: options.renew ?? renewInDatabase(db, options.peerMetadata), lastStampAt: Number.NEGATIVE_INFINITY, failingSince: null,
    active: false, epoch: null, stopped: false,
    sawOtherWorkDuringTick: false, coordinatorRunActive: false, workerHandle: null, ownRunEndGeneration: null, settleRecheckAt: null,
    unsubscribe: () => {}, wake: () => {}, reschedule: () => {},
    lastStampWallAt: Number.NEGATIVE_INFINITY, lastTickAt: Number.NEGATIVE_INFINITY, stampSeq: 0,
    unobservedStampSince: null,
  };
  state = current;
  const worker = coordinator.register(DELIVERY_QUEUES.controllerInstanceLease, {
    retryMs: effectiveRetryMs(),
    runDuringDrain: true,
    bypassConcurrencyLimit: true,
    run: async () => {
      current.coordinatorRunActive = true;
      try { await tickControllerInstanceLease(); }
      finally { current.coordinatorRunActive = false; }
    },
    hasPending: async () => false,
    nextRunAt: () => nextLeaseDeadline(current),
  });
  current.workerHandle = worker;
  current.wake = worker.wake;
  current.reschedule = worker.reschedule;
  const unsubscribeStamp = onControllerStamp(() => {
    const wasActive = current.active;
    current.lastStampAt = current.now();
    current.lastStampWallAt = Date.now();
    current.stampSeq += 1;
    current.unobservedStampSince ??= Date.now();
    current.active = true;
    // The first stamp after an idle lapse renews at once, without delaying the stamping write.
    if (!wasActive && !current.stopped) worker.wake();
  });
  // When the server's work settles, check holdings now rather than one renewal later,
  // so an idle server issues no statement after its last work.
  // Absorb our own run's settle, wake immediately when concurrent work settles, and
  // clamp non-self settles within the rate-limit window to at most effectiveSettleRecheckMinMs().
  const unsubscribeSettle = subscribeIdleWorkSettled((settlingOwner, settlingGeneration) => {
    // All tracked work finished: any ownership write it made has committed or rolled back,
    // so the holdings query is authoritative from here on.
    current.unobservedStampSince = null;
    current.lastStampWallAt = Number.NEGATIVE_INFINITY;
    const expectedOwnGen = current.ownRunEndGeneration;
    current.ownRunEndGeneration = null;
    if (!current.active || current.stopped || current.failingSince !== null) return;
    if (current.sawOtherWorkDuringTick) {
      current.sawOtherWorkDuringTick = false;
      current.settleRecheckAt = null;
      worker.wake();
      return;
    }
    if (
      current.workerHandle !== null
      && settlingOwner === current.workerHandle
      && expectedOwnGen !== null
      && settlingGeneration === expectedOwnGen + 1
    ) {
      return;
    }
    if (Date.now() - current.lastTickAt >= effectiveSettleRecheckMinMs()) {
      current.settleRecheckAt = null;
      worker.wake();
      return;
    }
    current.settleRecheckAt = current.lastTickAt + effectiveSettleRecheckMinMs();
    current.reschedule();
  });
  current.unsubscribe = () => { unsubscribeStamp(); unsubscribeSettle(); };
  return {
    ready: worker.ready,
    stop: async () => {
      current.unsubscribe();
      await worker.stop();
    },
  };
}

function nextLeaseDeadline(current: LeaseState): number | null {
  if (current.stopped) return null;
  if (current.failingSince !== null) {
    const remainingMs = Math.max(0, effectiveControllerLeaseSelfFenceMs() - (current.now() - current.failingSince));
    return Date.now() + Math.min(effectiveRetryMs(), remainingMs);
  }
  if (!current.active) return null;
  const renewAt = Date.now() + effectiveControllerLeaseRenewMs();
  return current.settleRecheckAt !== null ? Math.min(renewAt, current.settleRecheckAt) : renewAt;
}

/** Renew while holding work; quiesce on failure; stop only if the failure outlasts the self-fence window with work held. */
export async function tickControllerInstanceLease(): Promise<void> {
  const current = state;
  if (!current || current.stopped || (!current.active && current.failingSince === null)) return;
  const ownActive = current.coordinatorRunActive ? 1 : 0;
  const startSnapshot = idleWorkSnapshot();
  current.sawOtherWorkDuringTick = false;
  current.ownRunEndGeneration = null;
  current.settleRecheckAt = null;
  const attemptStartedAt = current.now();
  const stampSeqAtStart = current.stampSeq;
  current.lastTickAt = Date.now();
  // Held until a renewal sees the stamped record committed (or rolled back past the cap).
  const stampedRecently = Date.now() - current.lastStampWallAt < effectiveStampCommitGraceMs()
    || (current.unobservedStampSince !== null && Date.now() - current.unobservedStampSince < effectiveUnobservedStampCapMs());
  const attemptTimeoutMs = current.failingSince !== null
    ? Math.min(
        effectiveRenewTimeoutMs(),
        Math.max(250, effectiveControllerLeaseSelfFenceMs() - (attemptStartedAt - current.failingSince)),
      )
    : effectiveRenewTimeoutMs();
  let result: RenewResult | "failed";
  try { result = await withTimeout(current.renew(stampedRecently), attemptTimeoutMs); } catch (error) {
    logger.warn({ err: error }, "controller instance lease renewal failed");
    result = "failed";
  }
  if (result === "holding" || result === "holding_stamp" || result === "idle") {
    current.failingSince = null;
    // Idle: the lease lapses with no further statements until the next stamp wakes it.
    // A stamp taken during this attempt was not seen by its snapshot: check again now.
    const stampedDuringAttempt = current.stampSeq !== stampSeqAtStart;
    // A held record does not show that every stamped write has committed: another stamp's
    // write may still be pending. Only the work-settled signal (or the cap) clears it.
    current.active = result !== "idle" || stampedDuringAttempt;
    if (result === "idle" && !stampedDuringAttempt) {
      current.unobservedStampSince = null;
    }
    if (result === "idle" && stampedDuringAttempt) current.wake();
    else if (current.active) {
      const endSnapshot = idleWorkSnapshot();
      const otherWorkDuringTick = startSnapshot.active > ownActive
        || endSnapshot.active > ownActive
        || endSnapshot.generation !== startSnapshot.generation;
      if (otherWorkDuringTick) {
        if (endSnapshot.active === 0) current.wake();
        else current.sawOtherWorkDuringTick = true;
      } else if (current.coordinatorRunActive && endSnapshot.active === ownActive) {
        current.ownRunEndGeneration = endSnapshot.generation;
      }
    }
    setControllerLeaseQuiesce(false);
    return;
  }
  // Fenced or unreachable: dispatch nothing new while the outcome is open.
  setControllerLeaseQuiesce(true);
  if (result === "fenced") { current.stopped = true; current.onLost("fenced"); return; }
  current.failingSince ??= attemptStartedAt;
  if (current.now() - current.failingSince >= effectiveControllerLeaseSelfFenceMs() && (current.active || stampedRecently)) {
    current.stopped = true;
    current.onLost("lease_lost");
    return;
  }
  const endSnapshot = idleWorkSnapshot();
  if (current.coordinatorRunActive && endSnapshot.active === ownActive && endSnapshot.generation === startSnapshot.generation) {
    current.ownRunEndGeneration = endSnapshot.generation;
  }
}

/** Graceful shutdown: this boot no longer owns anything, so its stamps are gone at once. */
export async function stopControllerInstanceLease(db: Db | null = registeredDb): Promise<void> {
  const current = state;
  if (current) { current.stopped = true; current.unsubscribe(); }
  state = null;
  if (!db || current?.epoch == null) return;
  const bootId = currentControllerBootId();
  await db.update(controllerInstances).set({ stoppedAt: sql`now()` })
    .where(crossProcessWorkEnabled() ? and(eq(controllerInstances.bootId, bootId), lockControllerRowForUpdate(bootId))
      : eq(controllerInstances.bootId, bootId))
    .catch(error => logger.warn({ err: error }, "controller instance stop record failed"));
  if (crossProcessWorkEnabled()) await publishDatabaseWorkHint(db, DELIVERY_QUEUES.githubMonitors)
    .catch(() => logger.warn("Could not announce a stopped server to version monitors"));
}

const MAX_TERMINAL_BOOT_CACHE_ENTRIES = 1024;
let terminalBootCacheGeneration = 0;
const terminalBootStatesByDb = new WeakMap<Db, { generation: number; entries: Map<string, "stopped" | "fenced"> }>();

function getCachedTerminalBootState(db: Db, bootId: string): "stopped" | "fenced" | null {
  const bucket = terminalBootStatesByDb.get(db);
  if (!bucket || bucket.generation !== terminalBootCacheGeneration) return null;
  const cached = bucket.entries.get(bootId);
  if (!cached) return null;
  // Refresh LRU order
  bucket.entries.delete(bootId);
  bucket.entries.set(bootId, cached);
  return cached;
}

function recordTerminalBootState(db: Db, bootId: string, terminal: "stopped" | "fenced"): void {
  let bucket = terminalBootStatesByDb.get(db);
  if (!bucket || bucket.generation !== terminalBootCacheGeneration) {
    bucket = { generation: terminalBootCacheGeneration, entries: new Map() };
    terminalBootStatesByDb.set(db, bucket);
  }
  if (bucket.entries.has(bootId)) {
    bucket.entries.delete(bootId);
  } else if (bucket.entries.size >= MAX_TERMINAL_BOOT_CACHE_ENTRIES) {
    const oldestKey = bucket.entries.keys().next().value;
    if (oldestKey !== undefined) bucket.entries.delete(oldestKey);
  }
  bucket.entries.set(bootId, terminal);
}

const proveControllerInstanceSelectStatement = preparedStatement((db: Db) =>
  db.select({
    fenced: sql<boolean>`${controllerInstances.fencedAt} is not null`,
    stopped: sql<boolean>`${controllerInstances.stoppedAt} is not null`,
    live: sql<boolean>`${controllerInstances.leaseExpiresAt} > now()`,
    pastGrace: sql<boolean>`greatest(${controllerInstances.leaseExpiresAt},
      (${sql.placeholder("touchedAtIso")})::timestamptz + (${sql.placeholder("leaseTtlInterval")})::interval)
      < now() - (${sql.placeholder("fenceGraceInterval")})::interval`,
  })
    .from(controllerInstances)
    .where(eq(controllerInstances.bootId, sql.placeholder("bootId")))
    .prepare("controller_instance_prove_select"),
);

/**
 * Cross-process work: a write that extends a lease held by boot `bootId` calls
 * this in its own transaction, after the locks of the leased rows. It refuses
 * when the boot is fenced, closing or stopped; otherwise it extends the boot's own
 * lease, as the write shows the boot is alive and holds work. A prover's fence
 * takes the same row lock and re-checks its grace after it, so exactly one
 * side wins: the fence, and every later lease write of the boot fails; or the
 * write, and the boot is not fenced. A boot without a record (the instance
 * lease is off) has nothing a prover could fence.
 */
export async function holdControllerInstanceForLeaseWrite(tx: Pick<Db, "execute">, bootId: string): Promise<boolean> {
  const rows = await tx.execute<{ held: boolean }>(sql`
    with held as (
      update controller_instances set renewed_at = clock_timestamp(), lease_expires_at = greatest(lease_expires_at,
        clock_timestamp() + ${`${effectiveControllerLeaseTtlMs()} milliseconds`}::interval)
      where boot_id = ${bootId} and fenced_at is null and stopped_at is null and fenced_by_epoch is null
      returning boot_id)
    select exists (select 1 from held) or not exists (select 1 from controller_instances where boot_id = ${bootId}) as held`);
  return (rows as unknown as Array<{ held: boolean }>)[0]?.held === true;
}

/**
 * Cross-process work: a process claim or shared scan admission calls this first in its own
 * transaction. It creates this boot's instance row or extends its lease under the lock a fence
 * takes. False when the boot is fenced or stopped, or a fence of it has begun: the caller writes
 * nothing.
 */
export async function holdOwnControllerInstanceForClaim(tx: Pick<Db, "execute">): Promise<boolean> {
  const ttl = sql`${`${effectiveControllerLeaseTtlMs()} milliseconds`}::interval`;
  const [row] = await tx.execute<{ epoch: string | number }>(sql`
    insert into controller_instances (boot_id, process_space, pid, lease_expires_at)
    values (${currentControllerBootId()}, ${currentProcessSpaceHash()}, ${process.pid}, clock_timestamp() + ${ttl})
    on conflict (boot_id) do update set renewed_at = clock_timestamp(),
      lease_expires_at = greatest(controller_instances.lease_expires_at, clock_timestamp() + ${ttl})
    where controller_instances.fenced_at is null and controller_instances.stopped_at is null
      and controller_instances.fenced_by_epoch is null
    returning epoch`);
  if (!row) return false;
  const current = state;
  // A scan can establish this row without waking the renewal worker. Let graceful shutdown mark it stopped.
  if (current?.epoch === null) afterTransactionCommit(() => { current.epoch ??= Number(row.epoch); });
  return true;
}


/**
 * A boot fences an older boot. A ready dispatching controller also fences a newer dispatching
 * sibling or, when the decision holds a claim that records the target as an `api` process
 * (`apiOnly`), a newer `api` boot: no older controller could otherwise prove that claim's owner gone.
 */
function mayFenceBoot(epoch: number, crossProcess: boolean, now: SQL = sql`now()`, apiOnly = false) {
  const older = sql`${controllerInstances.epoch} < ${epoch}`;
  const self = crossProcess ? readRunControllerReadiness().self : null;
  if (!self || self.epoch !== epoch) return older;
  return sql`(${older} or (${controllerInstances.bootId} <> ${self.bootId}
    ${apiOnly ? sql`` : sql`and ${controllerInstances.dispatchingAt} is not null`}
    and exists (select 1 from controller_instances prover where prover.boot_id = ${self.bootId}
      and prover.dispatching_at is not null and prover.dispatch_lease_expires_at > ${now}
      and prover.fenced_at is null and prover.fenced_by_epoch is null and prover.stopped_at is null)))`;
}

/** `pg_terminate_backend` waits up to this long for each session's process to exit. */
const FENCE_TERMINATE_WAIT_MS = 5_000;
const FENCE_EXIT_CONFIRM_MS = 10_000;
const FENCE_EXIT_POLL_MS = 100;

async function rowsOf<T>(query: PromiseLike<unknown>): Promise<T[]> {
  return await query as T[];
}

/**
 * Ends every session of this database that carries the boot's tag and waits until each process is
 * gone. Each read of pg_stat_activity follows pg_stat_clear_snapshot(): otherwise a transaction
 * keeps showing the activity it saw first. True when no ended session is left.
 */
async function endBootSessions(tx: Pick<Db, "execute">, bootId: string): Promise<boolean> {
  await tx.execute(sql`select pg_stat_clear_snapshot()`);
  const ended = await rowsOf<{ pid: number; started: string }>(tx.execute(sql`with tagged as materialized (
      select pid, backend_start from pg_stat_activity where datname = current_database()
        and application_name = ${controllerBootApplicationName(bootId)} and pid <> pg_backend_pid())
    select pid, backend_start::text as started, pg_terminate_backend(pid, ${FENCE_TERMINATE_WAIT_MS}) as exited from tagged`));
  if (ended.length === 0) return true;
  const sessions = JSON.stringify(ended.map(({ pid, started }) => ({ pid, started })));
  const deadline = Date.now() + FENCE_EXIT_CONFIRM_MS;
  for (;;) {
    await tx.execute(sql`select pg_stat_clear_snapshot()`);
    const [left] = await rowsOf<{ count: number }>(tx.execute(sql`select count(*)::int as count from pg_stat_activity a
      join jsonb_to_recordset(${sessions}::jsonb) as s(pid int, started text)
        on a.pid = s.pid and a.backend_start = s.started::timestamptz`));
    if (!left?.count) return true;
    if (Date.now() >= deadline) return false;
    await delay(FENCE_EXIT_POLL_MS);
  }
}

/**
 * With cross-process work a fence has two steps. The decision is one transaction: it locks this
 * boot's own row (the decision can rely on its readiness), then the target's row, and its guarded
 * statement re-checks eligibility by the database clock and records "closing" (fenced_by_epoch set,
 * fenced_at null). From then on the target's renewals, lease holds, claims and new connections
 * refuse it. Then any prover ends the target's sessions, confirms that each one has exited, and
 * publishes fenced_at. So a boot loses its sessions only after a decision was committed, and once
 * fenced_at is published none of its sessions can commit. It says nothing about its process.
 */
async function fenceBootSessions(db: Db, bootId: string, epoch: number, eligible: (apiOnly: boolean) => SQL,
  apiClaim?: ApiProcessClaim): Promise<ControllerInstanceState> {
  const target = eq(controllerInstances.bootId, bootId);
  await db.transaction(async (tx) => {
    await tx.execute(sql`select 1 from controller_instances where boot_id = ${currentControllerBootId()} for key share`);
    // The lock the target's lease writes take, so one of them wins. Not FOR UPDATE: a claim of a
    // paused target holds its row FOR KEY SHARE and would hold the decision; the sweep ends it.
    await tx.execute(sql`select 1 from controller_instances where boot_id = ${bootId} for no key update`);
    // The exact claim this proof is for, still held by the target as an api process. If its owner
    // settled it first, the target is judged by the other rules.
    const apiOnly = apiClaim !== undefined && (await rowsOf(tx.execute(sql`select 1 from process_work_claims
      where id = ${apiClaim.id} and boot_id = ${bootId} and claimant_role = 'api' and ${"transferRunId" in apiClaim
        ? sql`transfer_run_id = ${apiClaim.transferRunId}` : sql`plugin_job_run_id = ${apiClaim.pluginJobRunId}`}
      for key share`))).length > 0;
    await tx.update(controllerInstances).set({ fencedByEpoch: epoch })
      .where(and(target, isNull(controllerInstances.fencedByEpoch), eligible(apiOnly)));
  });
  return finishBootFence(db, bootId);
}

/** Carries out a committed decision: ends the boot's sessions, confirms each exited, publishes fenced_at. */
async function finishBootFence(db: Db, bootId: string): Promise<"fenced" | "expired"> {
  const target = eq(controllerInstances.bootId, bootId);
  const closing = and(target, isNotNull(controllerInstances.fencedByEpoch), isNull(controllerInstances.fencedAt),
    isNull(controllerInstances.stoppedAt));
  const [decided] = await db.select({ bootId: controllerInstances.bootId }).from(controllerInstances).where(closing);
  if (decided && await db.transaction(async (tx) => await endBootSessions(tx, bootId))) {
    await db.update(controllerInstances).set({ fencedAt: sql`clock_timestamp()` }).where(closing);
  }
  const [after] = await db.select({ fenced: sql<boolean>`${controllerInstances.fencedAt} is not null` })
    .from(controllerInstances).where(target);
  return after?.fenced ? "fenced" : "expired";
}

/**
 * Cross-process work: a boot that died before it created its instance row has no lease to prove it
 * gone. In one transaction the caller's `premise` runs first: it locks the record that names the boot
 * and is true only if, by clock_timestamp() after that lock, the boot left it untouched past
 * the effective lease TTL plus its fence grace. Then the fence decision is recorded
 * as a closing row, unless the boot created its own row first (then proveControllerInstance judges
 * it), and the fence is finished as any other. Null when this boot has no lease to fence with.
 */
export async function fenceBootWithoutInstanceRow(db: Db, bootId: string,
  premise: (tx: Db) => Promise<boolean>): Promise<"fenced" | "expired" | null> {
  const epoch = await ownEpoch();
  if (epoch === null) return null;
  await db.transaction(async (tx) => {
    if (!await premise(tx as unknown as Db)) return;
    await tx.execute(sql`insert into controller_instances (boot_id, process_space, pid, lease_expires_at, fenced_by_epoch)
      values (${bootId}, ${UNKNOWN_PROCESS_SPACE}, 0, clock_timestamp(), ${epoch}) on conflict (boot_id) do nothing`);
  });
  return finishBootFence(db, bootId);
}

/** A process claim whose owner a fence decision may rely on being an `api` process. */
export type ApiProcessClaim = { id: string } & ({ transferRunId: string } | { pluginJobRunId: string });

/** When a controller's dispatch lease ends; null when it is not dispatching. */
export function controllerInstanceDispatchExpirySql(): SQL {
  return sql`case when ${controllerInstances.dispatchingAt} is not null then ${controllerInstances.dispatchLeaseExpiresAt} end`;
}

/** In split-process mode a live dispatch lease also covers controllers that hold no stamped work. */
export function controllerInstanceEffectiveExpirySql(): SQL {
  return sql`greatest(${controllerInstances.leaseExpiresAt}, ${controllerInstanceDispatchExpirySql()})`;
}

export async function proveControllerInstance(db: Db, bootId: string, touchedAt: Date | null,
  options: { readOnly?: boolean; apiClaim?: ApiProcessClaim } = {}): Promise<ControllerInstanceState | null> {
  // Stopped and fenced are monotonic terminal states for a boot id: once
  // observed, a boot can never become live again, so skip repeat DB round-trips.
  const cachedTerminal = getCachedTerminalBootState(db, bootId);
  if (cachedTerminal) return cachedTerminal;
  const leaseTtlMs = effectiveControllerLeaseTtlMs();
  const fenceGraceMs = effectiveControllerLeaseFenceGraceMs();
  const touchedAtIso = touchedAt?.toISOString() ?? null;
  const leaseTtlInterval = `${leaseTtlMs} milliseconds`;
  const fenceGraceInterval = `${fenceGraceMs} milliseconds`;
  const crossProcess = crossProcessWorkEnabled();
  const expires = crossProcess ? controllerInstanceEffectiveExpirySql() : controllerInstances.leaseExpiresAt;
  const pastGrace = sql<boolean>`greatest(${expires}, ${touchedAtIso}::timestamptz + ${leaseTtlInterval}::interval)
    < now() - ${fenceGraceInterval}::interval`;
  // A split-process boot also owns dispatch leases and can be closing ahead of the final fence.
  const [row] = !crossProcess && supportsPreparedStatements(db)
    ? await proveControllerInstanceSelectStatement(db).execute({
        bootId,
        touchedAtIso,
        leaseTtlInterval,
        fenceGraceInterval,
      })
    : await db.select({
        fenced: sql<boolean>`${controllerInstances.fencedAt} is not null`,
        stopped: sql<boolean>`${controllerInstances.stoppedAt} is not null`,
        live: sql<boolean>`${expires} > now()`,
        pastGrace,
        ...(crossProcess ? { closing: sql<boolean>`${controllerInstances.fencedByEpoch} is not null` } : {}),
      }).from(controllerInstances).where(eq(controllerInstances.bootId, bootId));
  if (!row) return null;
  if (row.stopped) {
    recordTerminalBootState(db, bootId, "stopped");
    return "stopped";
  }
  if (row.fenced) {
    recordTerminalBootState(db, bootId, "fenced");
    return "fenced";
  }
  if ("closing" in row && row.closing) {
    return options.readOnly || await ownEpoch() === null ? "expired" : finishBootFence(db, bootId);
  }
  if (row.live) return "live";
  if (!touchedAt) return "expired";
  if (!row.pastGrace) return "grace";
  // A read-only pass reports; only a mutating pass fences (or creates this boot's row).
  if (options.readOnly) return "expired";
  const epoch = await ownEpoch();
  if (epoch === null) return "expired";
  if (crossProcess) {
    // The database clock when the decision's guarded statement runs, after its lock waits.
    const now = sql`clock_timestamp()`;
    return fenceBootSessions(db, bootId, epoch, apiOnly => and(isNull(controllerInstances.fencedAt),
      isNull(controllerInstances.stoppedAt), sql<boolean>`greatest(${expires}, ${touchedAt.toISOString()}::timestamptz
        + ${`${leaseTtlMs} milliseconds`}::interval) < ${now} - ${`${fenceGraceMs} milliseconds`}::interval`,
      mayFenceBoot(epoch, crossProcess, now, apiOnly))!, options.apiClaim);
  }
  const [fenced] = await db.update(controllerInstances).set({ fencedAt: sql`now()`, fencedByEpoch: epoch })
    .where(and(eq(controllerInstances.bootId, bootId), isNull(controllerInstances.fencedAt), isNull(controllerInstances.stoppedAt),
      pastGrace, mayFenceBoot(epoch, crossProcess)))
    .returning({ bootId: controllerInstances.bootId });
  if (fenced) {
    recordTerminalBootState(db, bootId, "fenced");
    return "fenced";
  }
  const [after] = await db.select({ fenced: sql<boolean>`${controllerInstances.fencedAt} is not null` })
    .from(controllerInstances).where(eq(controllerInstances.bootId, bootId));
  if (after?.fenced) {
    recordTerminalBootState(db, bootId, "fenced");
    return "fenced";
  }
  return "expired";
}

/** This boot's epoch, creating its row on first need (one statement). Null when the lease is off or unreachable. */
async function ownEpoch(): Promise<number | null> {
  const current = state;
  if (!current || current.stopped) return null;
  if (current.epoch === null) {
    const result = await withTimeout(current.renew(false), effectiveRenewTimeoutMs()).catch(() => null);
    if (result === "fenced") return null;
  }
  return current.epoch;
}

/** Lets the owner proof read other boots' leases, whether or not this boot holds one. */
export function registerControllerInstanceDb(db: Db): void {
  registeredDb = db;
}

export function registeredControllerInstanceDb(): Db | null {
  return registeredDb;
}

export function resetControllerInstanceLeaseForTests(): void {
  state?.unsubscribe();
  state = null;
  registeredDb = null;
  terminalBootCacheGeneration += 1;
  setControllerLeaseQuiesce(false);
}
