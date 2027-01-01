import { and, eq, inArray, sql } from "drizzle-orm";
import { executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import type { StorageService } from "../storage/types.js";
import { persistActivity } from "./activity-log.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { forgetDirectSaves } from "./remote-workspace-direct-save.js";
import { openSaveApart, type OpenedSave } from "./remote-workspace-save-opener.js";
import { directSaveMark, publishedSnapshotReference, type DirectSaveMark } from "./remote-workspace-snapshot-storage.js";

const ENTERED = ["uploaded", "committed", "superseded"] as const;
const CLAIM_MS = 45 * 60_000;
const SCAN_MS = 6 * 3_600_000;
const RETRY_MS = 15 * 60_000;
/** A save that nobody could open for this long is reported too: a checker that doesn't work would hide every bad save. */
const OVERDUE_MS = 12 * 3_600_000;

type Row = typeof executionWorkspaceSnapshots.$inferSelect;
const check = sql`${executionWorkspaceSnapshots.metadata}->'directSave'->'check'`;
const setCheck = (value: DirectSaveMark["check"]) => sql`jsonb_set(${executionWorkspaceSnapshots.metadata}, '{directSave,check}', ${JSON.stringify(value)}::jsonb)`;

/**
 * Opens one directly sent save in a process of its own and writes on its row what came out. A bad save is reported at
 * once, and closes the direct way for its company until the packing program changes.
 */
export async function openDirectSave(db: Db, storage: StorageService, row: Row, options: { signal?: AbortSignal; now?: () => Date } = {}): Promise<OpenedSave> {
  const answer = await openSaveApart(storage, publishedSnapshotReference(row), { signal: options.signal });
  if (answer.outcome === "unknown") return answer;
  const at = (options.now?.() ?? new Date()).toISOString(), mark = directSaveMark(row)!;
  await db.transaction(async tx => {
    const [current] = await tx.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, row.id)).for("update");
    if (!current || !directSaveMark(current) || current.sha256 !== row.sha256) return;
    await tx.update(executionWorkspaceSnapshots).set({ metadata: setCheck(answer.outcome === "opened" ? { state: "opened", at }
      : { state: "failed", at, reason: answer.reason }) }).where(eq(executionWorkspaceSnapshots.id, row.id));
    if (answer.outcome === "opened") return;
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.directSaveChecks, `closed:${row.companyId}`);
    await persistActivity(tx as unknown as Db, { companyId: row.companyId, actorType: "system", actorId: "remote-workspaces", action: "workspace.snapshot_check_failed",
      entityType: "execution_workspace", entityId: row.executionWorkspaceId, details: { snapshotId: row.id, generation: row.generation, reason: answer.reason } });
  });
  if (answer.outcome === "refused") {
    forgetDirectSaves(db);
    logger.error({ page: true, code: "direct_save_check_failed", companyId: row.companyId, workspaceId: row.executionWorkspaceId, snapshotId: row.id,
      reason: answer.reason, packer: mark.packer }, "A directly sent save is bad. Its company's folders go through the server again");
  }
  return answer;
}

/** Opens the saves that were chosen for it, one at a time. Several servers can run it: each save belongs to the first that claims it. */
export function directSaveCheckService(db: Db, options: { storage: StorageService; now?: () => Date }) {
  const now = options.now ?? (() => new Date()), waiting = new Set<string>();
  let scanAt = 0;
  async function scan() {
    // No index leads to these rows, so this runs at the start and every few hours. In between, each save announces itself.
    const rows = await db.select({ id: executionWorkspaceSnapshots.id, companyId: executionWorkspaceSnapshots.companyId, createdAt: executionWorkspaceSnapshots.createdAt })
      .from(executionWorkspaceSnapshots).where(and(inArray(executionWorkspaceSnapshots.status, [...ENTERED]), sql`${check}->>'state' = 'due'`));
    for (const row of rows) waiting.add(row.id);
    const overdue = rows.filter(row => now().getTime() - row.createdAt.getTime() > OVERDUE_MS);
    if (overdue.length) logger.error({ page: true, code: "direct_save_check_overdue", count: overdue.length }, "Directly sent saves wait too long to be opened");
    scanAt = now().getTime() + SCAN_MS;
  }
  async function claim(id: string) {
    return db.transaction(async tx => {
      const [row] = await tx.select().from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.id, id),
        inArray(executionWorkspaceSnapshots.status, [...ENTERED]), sql`${check}->>'state' = 'due'`)).for("update", { skipLocked: true });
      const due = row && directSaveMark(row)?.check;
      if (!row || !due || due.claimedUntil && Date.parse(due.claimedUntil) > now().getTime()) return null;
      const claimed = { ...due, attempts: (due.attempts ?? 0) + 1, claimedUntil: new Date(now().getTime() + CLAIM_MS).toISOString() };
      await tx.update(executionWorkspaceSnapshots).set({ metadata: setCheck(claimed) }).where(eq(executionWorkspaceSnapshots.id, id));
      return { row, claimed };
    });
  }
  async function tick(signal?: AbortSignal) {
    const result = { opened: 0, failed: 0, unknown: 0 };
    if (now().getTime() >= scanAt) await scan();
    for (const id of [...waiting]) {
      signal?.throwIfAborted();
      waiting.delete(id);
      const work = await claim(id);
      if (!work) continue;
      const answer = await openDirectSave(db, options.storage, work.row, { signal, now });
      if (answer.outcome === "opened") result.opened++;
      else if (answer.outcome === "refused") result.failed++;
      else {
        result.unknown++;
        logger.warn({ code: "direct_save_check_unknown", snapshotId: id, reason: answer.reason, attempts: work.claimed.attempts }, "A directly sent save could not be opened yet");
        // Free it again, and look for it sooner than the next full scan.
        await db.update(executionWorkspaceSnapshots).set({ metadata: setCheck({ state: "due", attempts: work.claimed.attempts }) })
          .where(and(eq(executionWorkspaceSnapshots.id, id), sql`${check}->>'claimedUntil' = ${work.claimed.claimedUntil}`));
        scanAt = Math.min(scanAt, now().getTime() + RETRY_MS);
      }
    }
    return result;
  }
  return { tick, nextRunAt: () => scanAt, announced: (hints?: ReadonlySet<string>) => {
    if (!hints) { scanAt = Math.min(scanAt, now().getTime()); return; }
    for (const hint of hints) {
      if (hint.startsWith("snapshot:")) waiting.add(hint.slice("snapshot:".length));
      // Another server found a bad save of this company.
      else if (hint.startsWith("closed:")) forgetDirectSaves(db);
    }
  } };
}

export function registerDirectSaveCheckWork(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, service: ReturnType<typeof directSaveCheckService>,
  onResult: (result: Awaited<ReturnType<typeof service.tick>>) => void) {
  return coordinator.register(DELIVERY_QUEUES.directSaveChecks, { retryMs: RETRY_MS, coalesceMs: 1_000, pausePassiveMaintenance: true,
    onSettled: hints => service.announced(hints), run: async signal => onResult(await service.tick(signal)),
    hasPending: async () => false, nextRunAt: () => service.nextRunAt() });
}
