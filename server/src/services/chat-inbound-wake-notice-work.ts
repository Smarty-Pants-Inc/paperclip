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
  // Fork: retain the unscoped discovery keyset cursor per scope so each load()
  // pass does one bounded page and returns { rows, complete: false } until the
  // sweep has visited every candidate scope.
  const discoveryCursors = new Map<string, InboundWakeNoticeCursor | null>();
  const scopeKey = (scope?: InboundWakeNoticeScope) =>
    scope ? `${scope.companyId}:${scope.issueId ?? ""}` : "*";
  // Fork: a scope naming one task is always complete (one row), so callers that pass it get the plain list.
  function load(scope: InboundWakeNoticeScope & { issueId: string }, signal?: AbortSignal): Promise<Entry[]>;
  function load(scope?: InboundWakeNoticeScope, signal?: AbortSignal): Promise<Entry[] | { rows: Entry[]; complete: false }>;
  async function load(scope?: InboundWakeNoticeScope, signal?: AbortSignal): Promise<Entry[] | { rows: Entry[]; complete: false }> {
    const key = scopeKey(scope);
    const cursor = discoveryCursors.get(key) ?? null;
    const page = await service.loadInboundWakeNoticeScopes(scope, signal, { cursor, limit: discoveryPageSize });
    const rows = page.rows.map(row => ({
      ...row, id: `${row.companyId}:${row.issueId}`, dueAt: 0, cursor: null, contended: false,
    }));
    if (page.complete) discoveryCursors.delete(key);
    else if (page.nextCursor) discoveryCursors.set(key, page.nextCursor);
    return page.complete ? rows : { rows, complete: false };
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
