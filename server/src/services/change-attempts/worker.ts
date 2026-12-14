import { and, asc, eq, gt, isNull } from "drizzle-orm";
import { changeRecords, changeWatchEpochs, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { readRetryRuleConfig } from "./config.js";
import { reconcileEpochs } from "./epochs.js";
import { foldChange } from "./fold.js";
import type { ChangeScope } from "./notify.js";

type Entry = { id: string; companyId: string; repositoryId: string; number: number; dueAt: number };

/**
 * The change-attempts worker (design r3 §4.8). Event-driven and idle: two producers hint it (the hand-in capture
 * and PCR's processed assessment commit), both inside their own transactions. The unscoped load, at startup and
 * on every unscoped resume the coordinator replays, reconciles the epochs and folds every change of each open
 * epoch, which replays lost hints from PCR's own rows. No deadline, no backstop, no timer: after settlement it
 * runs no SQL until the next hint.
 */
export function registerChangeAttemptsWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
) {
  return registerScopedDeadlineWork(coordinator, {
    queue: DELIVERY_QUEUES.changeAttempts,
    decodeScope: (hint: string): ChangeScope | undefined => hint === "*" ? undefined : JSON.parse(hint) as ChangeScope,
    matches: (entry: Entry, scope?: ChangeScope) => !scope || (entry.companyId === scope.companyId
      && entry.repositoryId === scope.repositoryId && entry.number === scope.number),
    load: async (scope?: ChangeScope, signal?: AbortSignal) => {
      if (!scope) {
        if (!canRun()) return { rows: null, complete: false };
        await reconcileEpochs(db, readRetryRuleConfig());
      } else if (readRetryRuleConfig().mode !== "watch") return [];
      const entries: Entry[] = [];
      let cursor: string | undefined;
      while (!signal?.aborted) {
        const rows = await db.select({ id: changeRecords.id, companyId: changeRecords.companyId,
          repositoryId: changeRecords.repositoryId, number: changeRecords.pullNumber })
          .from(changeRecords)
          .innerJoin(changeWatchEpochs, and(eq(changeWatchEpochs.id, changeRecords.epochId), isNull(changeWatchEpochs.endedAt)))
          .where(and(
            scope ? eq(changeRecords.companyId, scope.companyId) : undefined,
            scope ? eq(changeRecords.repositoryId, scope.repositoryId) : undefined,
            scope ? eq(changeRecords.pullNumber, scope.number) : undefined,
            cursor ? gt(changeRecords.id, cursor) : undefined,
          )).orderBy(asc(changeRecords.id)).limit(25);
        entries.push(...rows.map(row => ({ ...row, dueAt: 0 })));
        if (rows.length < 25) return entries;
        cursor = rows[rows.length - 1]!.id;
      }
      throw signal?.reason ?? new Error("change attempts load stopped");
    },
    check: async (entry: Entry, signal?: AbortSignal) => {
      if (!canRun() || signal?.aborted) return entry;
      await foldChange(db, entry.id);
      return null;
    },
  }, canRun);
}

