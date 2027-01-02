import { and, asc, eq, gte, inArray, notInArray, sql } from "drizzle-orm";
import { agents, companies, heartbeatRuns, UNPREPARED_SELECT_HINT, type Db } from "@paperclipai/db";
import { instanceSettingsService, isTruthyRuntimeEnvValue, resolveWorktreeRunExecutionActivation } from "./instance-settings.js";
import { modelSlotWatchSql, type ModelSlotWatch } from "./heartbeat/run-slot-settings.js";
import { maxConcurrentRunsSql } from "./heartbeat/timer-policy.js";
import type { QueuedRunAgentScope } from "./run-dispatch-notifications.js";

export const QUEUED_RUN_REDRIVE_AFTER_MS = 60_000;
export const QUEUED_RUN_REDRIVE_MAX_INTERVAL_MS = 15 * 60_000;
export const QUEUED_RUN_REDRIVE_DELAY_MS = 1_000;
export const QUEUED_RUN_NOT_DISPATCHED = "queued_run_not_dispatched";

const NOT_READY_AGENT_STATUSES = ["paused", "terminated", "pending_approval"];
const UNDISPATCHED_PAGE_SIZE = 500;

export type UndispatchedQueuedRun = {
  modelWatch?: ModelSlotWatch | null;
  runId: string;
  companyId: string;
  agentId: string;
  issueId: string | null;
  createdAt: Date;
};

export type UndispatchedQueuedRunCursor = { at: string; runId: string };
type PageCursor = UndispatchedQueuedRunCursor;

/** One page of undispatched queued runs. Live runs are counted once per agent. */
export function undispatchedQueuedRunPageQuery(db: Db, companyId: string | undefined, createdAfter: Date | null | undefined,
  after: PageCursor | null, limit: number, agentId?: string, checkModels = false) {
  const liveRuns = db.select({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    count: sql<number>`count(*)`.as("live_count") }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.status, ["running", "scheduled_retry"]),
      companyId ? eq(heartbeatRuns.companyId, companyId) : undefined,
      agentId ? eq(heartbeatRuns.agentId, agentId) : undefined))
    .groupBy(heartbeatRuns.companyId, heartbeatRuns.agentId).as("agent_live_runs");
  return db.select({
    // Keep the hint first, even with the model watch. The plan depends on the bound run states.
    runId: sql<string>`${sql.raw(UNPREPARED_SELECT_HINT)} ${heartbeatRuns.id}`,
    ...(checkModels ? { modelWatch: modelSlotWatchSql() } : {}),
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    issueId: sql<string | null>`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')`,
    createdAt: heartbeatRuns.createdAt,
    cursorAt: sql<string>`to_char(${heartbeatRuns.createdAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`,
  }).from(heartbeatRuns)
    .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .leftJoin(liveRuns, and(eq(liveRuns.companyId, heartbeatRuns.companyId), eq(liveRuns.agentId, heartbeatRuns.agentId)))
    .where(and(
      eq(heartbeatRuns.status, "queued"),
      companyId ? eq(heartbeatRuns.companyId, companyId) : undefined,
      agentId ? eq(heartbeatRuns.agentId, agentId) : undefined,
      createdAfter ? gte(heartbeatRuns.createdAt, createdAfter) : undefined,
      eq(companies.status, "active"),
      eq(agents.lifecycleState, "ready"),
      notInArray(agents.status, NOT_READY_AGENT_STATUSES),
      after ? sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (${after.at}::timestamptz, ${after.runId}::uuid)` : undefined,
      sql`coalesce(${liveRuns.count}, 0) < ${maxConcurrentRunsSql()}`,
      // Probe the live context index first. OFFSET 0 prevents a stale estimate of zero
      // workers turning this into a scan of all running contexts per waiting run.
      // A queued row or a legacy taskId alone must not block dispatch.
      sql`not exists (select 1 from (
          select work.status, work.context_snapshot from ${heartbeatRuns} work
          where work.company_id = ${heartbeatRuns.companyId}
            and work.status in ('queued', 'running', 'scheduled_retry')
            and coalesce(work.context_snapshot->>'issueId', work.context_snapshot->>'taskId') =
              coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId')
          offset 0
        ) matching where matching.status in ('running', 'scheduled_retry')
          and matching.context_snapshot->>'issueId' = coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId'))`,
    ))
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id))
    .limit(limit);
}

/** Every undispatched queued run, read page by page with no cap; one
 * company's runs when `companyId` is given. `createdAfter` is the worktree
 * execution cutoff: dispatch never starts a run created before it. */
export async function listUndispatchedQueuedRuns(db: Db,
  options: { companyId?: string; agentId?: string; createdAfter?: Date | null; pageSize?: number } = {}):
  Promise<UndispatchedQueuedRun[]> {
  return (await readUndispatchedQueuedRuns(db, options)).runs;
}

/** Reads from `after` until the set ends or `maxRuns` rows were read. `next`
 * is where a later read continues, or null when the set was read to its end. */
export async function readUndispatchedQueuedRuns(db: Db, options: { companyId?: string; agentId?: string; createdAfter?: Date | null;
  pageSize?: number; after?: UndispatchedQueuedRunCursor | null; maxRuns?: number; checkModels?: boolean } = {}):
  Promise<{ runs: UndispatchedQueuedRun[]; next: UndispatchedQueuedRunCursor | null }> {
  const pageSize = options.pageSize ?? UNDISPATCHED_PAGE_SIZE;
  const maxRuns = options.maxRuns ?? Number.POSITIVE_INFINITY;
  const runs: UndispatchedQueuedRun[] = [];
  let after: PageCursor | null = options.after ?? null;
  for (;;) {
    const want = Math.min(pageSize, maxRuns - runs.length);
    const page = await undispatchedQueuedRunPageQuery(db, options.companyId, options.createdAfter, after, want, options.agentId, options.checkModels);
    runs.push(...page.map(({ cursorAt: _cursorAt, ...run }) => run));
    if (page.length < want) return { runs, next: null };
    const last = page[page.length - 1]!;
    after = { at: last.cursorAt, runId: last.runId };
    if (runs.length >= maxRuns) return { runs, next: after };
  }
}

export type QueuedRunRedrivePlan = { companyIds: string[]; nextAt: number | null };

const companyRedrivePlan = (companyIds: string[], nextAt: number | null) => ({ companyIds, nextAt });
const scopedRedrivePlan = (hints: string[], nextAt: number | null) => ({ hints, nextAt });

export function queuedRunScopeKey({ companyId, agentId }: QueuedRunAgentScope): string {
  return JSON.stringify(agentId === undefined ? { companyId } : { companyId, agentId });
}

/** Re-drive deadlines for undispatched queued runs. `refresh` replaces the
 * tracked runs of the companies a dispatch pass just read (or of every company
 * after an instance-wide pass) and keeps the others, so a company-scoped pass
 * never reads another company's queue. */
export function createQueuedRunRedriveSchedule(now: () => number = Date.now) {
  const tracked = new Map<string, { run: UndispatchedQueuedRun; count: number; dueAt: number }>();
  function refreshKeys<T>(scope: "all" | ReadonlySet<string>, runs: readonly UndispatchedQueuedRun[], byAgent: boolean,
    plan: (keys: string[], nextAt: number | null) => T): T {
    const current = now();
    const live = new Set(runs.map(run => run.runId));
    for (const [runId, entry] of tracked) {
      if (live.has(runId)) continue;
      if (scope === "all" || (byAgent
        ? scope.has(queuedRunScopeKey({ companyId: entry.run.companyId })) || scope.has(queuedRunScopeKey(entry.run))
        : scope.has(entry.run.companyId))) tracked.delete(runId);
    }
    for (const run of runs) {
      const prior = tracked.get(run.runId);
      tracked.set(run.runId, prior ? { ...prior, run }
        : { run, count: 0, dueAt: run.createdAt.getTime() + QUEUED_RUN_REDRIVE_AFTER_MS });
    }
    const due = new Set<string>();
    let nextAt: number | null = null;
    for (const [runId, entry] of tracked) {
      let dueAt = entry.dueAt;
      if (entry.dueAt <= current) {
        due.add(byAgent ? queuedRunScopeKey(entry.run) : entry.run.companyId);
        tracked.set(runId, { ...entry, count: entry.count + 1,
          dueAt: current + Math.min(QUEUED_RUN_REDRIVE_AFTER_MS * 2 ** entry.count, QUEUED_RUN_REDRIVE_MAX_INTERVAL_MS) });
        dueAt = current + QUEUED_RUN_REDRIVE_DELAY_MS;
      }
      nextAt = nextAt === null ? dueAt : Math.min(nextAt, dueAt);
    }
    return plan([...due], nextAt);
  }
  return {
    refresh(scope: "all" | ReadonlySet<string>, runs: readonly UndispatchedQueuedRun[]): QueuedRunRedrivePlan {
      return refreshKeys(scope, runs, false, companyRedrivePlan);
    },
    refreshScoped(scope: "all" | ReadonlySet<string>, runs: readonly UndispatchedQueuedRun[]) {
      return refreshKeys(scope, runs, true, scopedRedrivePlan);
    },
  };
}

/** Whether this runtime dispatches queued runs at all, and from which
 * creation time, read the way dispatch reads them: a worktree runtime starts
 * nothing until worktree execution is armed, and then only runs created after
 * its cutoff. */
export async function readQueuedRunExecutionWindow(db: Db, runtimeEnv: Record<string, string | undefined> = process.env):
  Promise<{ dispatches: boolean; createdAfter: Date | null }> {
  if (!isTruthyRuntimeEnvValue(runtimeEnv.PAPERCLIP_IN_WORKTREE)) return { dispatches: true, createdAfter: null };
  const activation = resolveWorktreeRunExecutionActivation(await instanceSettingsService(db).getExperimental(),
    runtimeEnv.PAPERCLIP_INSTANCE_ID?.trim() || null);
  const cutoff = activation.armed ? new Date(activation.cutoff) : null;
  return cutoff && !Number.isNaN(cutoff.getTime()) ? { dispatches: true, createdAfter: cutoff }
    : { dispatches: false, createdAfter: null };
}
