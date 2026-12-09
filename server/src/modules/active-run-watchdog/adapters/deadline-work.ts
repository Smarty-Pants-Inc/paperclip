import { and, asc, eq, gt, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../../services/delivery-work-notifications.js";
import type { LiveRunRecoveryScope } from "../../../services/live-run-recovery-notifications.js";
import { registerScopedDeadlineWork } from "../../../services/scoped-deadline-work.js";
import { crossProcessWorkEnabled } from "../../../services/cross-process-work.js";
import { currentControllerBootId } from "../../../services/controller-process-identity.js";
import { activeRunOwnerLiveUntil } from "../../../services/heartbeat/recovery-run-ownership.js";
import type { ScanSilentActiveRunsOptions } from "../application/use-cases.js";
import type { WatchdogRunReader } from "../application/ports.js";

type Entry = { id: string; companyId: string; issueId: string | null; dueAt: number; heldByPeer?: boolean };

export function registerActiveRunSilenceWork(db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  owner: { reader: WatchdogRunReader; scan(input: ScanSilentActiveRunsOptions): Promise<unknown>;
    suspicionThresholdMs: number; enabled(): Promise<boolean> },
  canRun: () => boolean,
) {
  const cursors = new Map<string, string>();
  const controllerBootId = crossProcessWorkEnabled() ? currentControllerBootId() : undefined;
  let enabled = false;
  async function load(scope?: LiveRunRecoveryScope) {
    const key = scope ? JSON.stringify({ companyId: scope.companyId, runId: scope.runId, issueId: scope.issueId }) : "*";
    if (!enabled) { cursors.delete(key); return []; }
    const cursor = cursors.get(key);
    const issueId = sql<string | null>`coalesce(${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId')`;
    const columns = { issueId, id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
      lastActivity: sql<Date>`coalesce(${heartbeatRuns.lastOutputAt}, ${heartbeatRuns.processStartedAt},
        ${heartbeatRuns.startedAt}, ${heartbeatRuns.createdAt})`.mapWith(heartbeatRuns.createdAt) };
    // With cross-process work, a run another live controller owns keeps its entry until that
    // owner stops counting as live, and is read again then; until then its owner watches it.
    const rows: Array<{ issueId: string | null; id: string; companyId: string; lastActivity: Date; heldUntil?: Date | null }> =
      await db.select(controllerBootId ? { ...columns, heldUntil: activeRunOwnerLiveUntil(controllerBootId) } : columns)
        .from(heartbeatRuns).where(and(eq(heartbeatRuns.status, "running"),
          scope ? eq(heartbeatRuns.companyId, scope.companyId) : undefined,
          scope?.runId ? eq(heartbeatRuns.id, scope.runId) : undefined,
          scope?.issueId ? eq(issueId, scope.issueId) : undefined,
          cursor ? gt(heartbeatRuns.id, cursor) : undefined,
        )).orderBy(asc(heartbeatRuns.id)).limit(100);
    const complete = rows.length < 100;
    if (complete) cursors.delete(key); else cursors.set(key, rows.at(-1)!.id);
    return { complete, rows: rows.map(row => {
      const dueAt = row.lastActivity.getTime() + owner.suspicionThresholdMs;
      return row.heldUntil ? { id: row.id, companyId: row.companyId, issueId: row.issueId,
        dueAt: Math.max(dueAt, row.heldUntil.getTime()), heldByPeer: true }
        : { id: row.id, companyId: row.companyId, issueId: row.issueId, dueAt };
    }) };
  }
  return registerScopedDeadlineWork<Entry, LiveRunRecoveryScope>(coordinator, {
    queue: DELIVERY_QUEUES.activeRunSilence,
    reconstructionIntervalMs: 30_000,
    beforePass: async () => { enabled = await owner.enabled(); },
    decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint),
    matches: (entry, scope) => !scope || entry.companyId === scope.companyId && (!scope.runId || entry.id === scope.runId) && (!scope.issueId || entry.issueId === scope.issueId),
    load,
    check: async entry => {
      if (!enabled) return null;
      const run = await (controllerBootId
        ? owner.reader.findRunForCompany(entry.companyId, entry.id, controllerBootId)
        : owner.reader.findRunForCompany(entry.companyId, entry.id));
      if (!run && controllerBootId) {
        // Not this controller's to watch now: keep the deadline at which its owner stops counting as live.
        const loaded = await load({ companyId: entry.companyId, runId: entry.id });
        const current = (Array.isArray(loaded) ? loaded : loaded.rows).find(row => row.id === entry.id);
        return current ?? null;
      }
      if (!run || run.status !== "running") return null;
      const started = run.lastOutputAt ?? run.processStartedAt ?? run.startedAt ?? run.createdAt;
      if (!started) return null;
      const due = started.getTime() + owner.suspicionThresholdMs;
      if (due > Date.now()) return { ...entry, dueAt: due };
      const decision = await owner.reader.findLatestDecision(entry.companyId, entry.id, new Date());
      if (decision.quietUntilDecision) return { ...entry, dueAt: decision.quietUntilDecision.snoozedUntil.getTime() };
      let next: number | null = null;
      await owner.scan({ companyId: entry.companyId, runId: entry.id, ...(controllerBootId ? { controllerBootId } : {}), onDeferredDeadline: at => {
        next = next === null ? at : Math.min(next, at);
      } });
      return next === null ? null : { ...entry, dueAt: next };
    },
  }, canRun);
}
