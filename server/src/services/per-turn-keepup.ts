import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";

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
  )).returning({ metadata: environmentLeases.metadata });
  if (!updated) return { taken: false };
  logger.info({ leaseId: lease.id, runId: input.runId, waitedMs, dueAt: keepUp.dueAt }, "deferred stop taken by next run");
  return { taken: true, metadata: updated.metadata ?? {}, waitedMs };
}

/** A take that missed means the due stop claimed the row first: wait (bounded)
 * for that stop to settle, so the run resumes the stopped box (today's road). */
export async function waitForKeptUpStopToSettle(db: Db, input: { leaseId: string; companyId: string; timeoutMs?: number;
  pollMs?: number }): Promise<string | null> {
  const deadline = Date.now() + (input.timeoutMs ?? 90_000);
  for (;;) {
    const [row] = await db.select({ status: environmentLeases.status }).from(environmentLeases)
      .where(and(eq(environmentLeases.id, input.leaseId), eq(environmentLeases.companyId, input.companyId))).limit(1);
    if (!row || row.status !== "pending_cleanup" || Date.now() >= deadline) return row?.status ?? null;
    await new Promise(resolve => setTimeout(resolve, input.pollMs ?? 500));
  }
}

/** This run took a kept-up box: the box was never stopped, so the previous
 * per-turn Runner of the same session may still hold its ingress there. */
export async function runTookKeptUpBox(db: Db, input: { companyId: string; runId: string;
  providerLeaseId: string | null }): Promise<boolean> {
  if (!input.providerLeaseId) return false;
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.providerLeaseId, input.providerLeaseId),
    sql`${environmentLeases.metadata}->${PER_TURN_KEEPUP_TAKEN_KEY}->>'runId' = ${input.runId}`)).limit(1);
  return Boolean(row);
}
