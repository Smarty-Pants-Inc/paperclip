import type { ChatChannelService } from "./chat-channels.js";
import type { InboundWakeNoticeCursor, InboundWakeNoticeScope } from "./chat-channels/inbound/wakeup-notices.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";

type Entry = {
  id: string; companyId: string; issueId: string; dueAt: number;
  cursor: InboundWakeNoticeCursor | null; contended: boolean;
};
const batchSize = 100;
const discoveryPageSize = 200;

/** Admission receipts own queued/not-started/removed notices. The channel
 * service retains authorization and publication policy; this owner schedules
 * only unfinished batches, contention, and failed reconciliation. */
export function chatInboundWakeNoticeWork(service: Pick<ChatChannelService,
  "loadInboundWakeNoticeScopes" | "reconcileInboundWakeNotices">) {
  // Fork: a wider discovery sweep spans bounded pages across load() passes. Keep
  // its keyset cursor per scope, and the tasks it must not give (again): a task
  // given twice would have the progress of its walk replaced with an empty cursor.
  const sweeps = new Map<string, { cursor: InboundWakeNoticeCursor; given: Set<string> }>();
  const scopeKey = (scope?: InboundWakeNoticeScope) =>
    scope ? `${scope.companyId}:${scope.issueId ?? ""}` : "*";
  // Fork: a scope naming one task is always complete (one row), so callers that pass it get the plain list.
  function load(scope: InboundWakeNoticeScope & { issueId: string }, signal?: AbortSignal): Promise<Entry[]>;
  function load(scope?: InboundWakeNoticeScope, signal?: AbortSignal): Promise<Entry[] | { rows: Entry[]; complete: false }>;
  async function load(scope?: InboundWakeNoticeScope, signal?: AbortSignal): Promise<Entry[] | { rows: Entry[]; complete: false }> {
    const key = scopeKey(scope);
    const sweep = sweeps.get(key);
    const page = await service.loadInboundWakeNoticeScopes(scope, signal, {
      cursor: sweep?.cursor ?? null, limit: discoveryPageSize,
    });
    // A load that names one task follows a change to it, and its walk starts again from the start.
    // A running sweep has nothing to add to that walk; the next change loads the task by name again.
    if (scope?.issueId) for (const running of sweeps.values()) running.given.add(key);
    const given = sweep?.given ?? new Set<string>();
    const rows = page.rows.map(row => ({
      ...row, id: `${row.companyId}:${row.issueId}`, dueAt: 0, cursor: null, contended: false,
    })).filter(row => !given.has(row.id));
    if (page.complete) {
      sweeps.delete(key);
      return rows;
    }
    for (const row of rows) given.add(row.id);
    if (page.nextCursor) sweeps.set(key, { cursor: page.nextCursor, given });
    return { rows, complete: false };
  }
  async function check(entry: Entry, signal?: AbortSignal): Promise<Entry | null> {
    const result = await service.reconcileInboundWakeNotices({
      scope: { companyId: entry.companyId, issueId: entry.issueId },
      limit: batchSize, cursor: entry.cursor, signal,
    });
    const contended = entry.contended || result.contended;
    if (result.nextCursor) return { ...entry, cursor: result.nextCursor, contended, dueAt: Date.now() };
    // Finish the pass before revisiting contention, so a locked prefix cannot
    // starve later candidates. Do not forget an earlier page's unresolved lock.
    return contended ? { ...entry, cursor: null, contended: false, dueAt: Date.now() + 1000 } : null;
  }
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    return registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.chatInboundWakeNotices,
      decodeScope: (hint: string): InboundWakeNoticeScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
      matches: (entry: Entry, scope?: InboundWakeNoticeScope) => !scope ||
        (entry.companyId === scope.companyId && (!scope.issueId || entry.issueId === scope.issueId)),
      load, check,
    }, canRun);
  }
  return { load, check, register };
}
