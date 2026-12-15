import type { Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";
import type { ChatRunMilestoneScope } from "./chat-run-milestone-notifications.js";
import { enqueueChatRunLifecycleMilestones, loadChatRunLifecycleMilestoneScopes } from "./chat-run-publications.js";

type Entry = { id: string; companyId: string; issueId: string; dueAt: number };
const batchSize = 100;

/** No periodic discovery: reconstruct on startup/committed changes, drain
 * current notices, and retain a retry only for failure or an unfinished batch. */
export function chatRunMilestoneWork(db: Db, publicBaseUrl?: string | null) {
  async function load(scope?: ChatRunMilestoneScope, signal?: AbortSignal): Promise<Entry[]> {
    return (await loadChatRunLifecycleMilestoneScopes(db, scope, signal)).map(row => ({
      ...row, id: `${row.companyId}:${row.issueId}`, dueAt: 0,
    }));
  }
  async function check(entry: Entry, signal?: AbortSignal): Promise<Entry | null> {
    let releaseAt: number | null = null;
    const inserted = await enqueueChatRunLifecycleMilestones(db, {
      scope: { companyId: entry.companyId, issueId: entry.issueId },
      publicBaseUrl, limit: batchSize, signal,
      onDeferred: at => { releaseAt = releaseAt === null ? at : Math.min(releaseAt, at); },
    });
    // A short batch exhausted the selector, including currently suppressed
    // candidates. Their dependencies must signal a later eligibility change.
    if (inserted === batchSize) return { ...entry, dueAt: Date.now() };
    // A run held back for its wait is looked at again when the wait ends.
    return releaseAt === null ? null : { ...entry, dueAt: releaseAt };
  }
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    return registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.chatRunMilestones,
      decodeScope: (hint: string): ChatRunMilestoneScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
      matches: (entry: Entry, scope?: ChatRunMilestoneScope) => !scope ||
        (entry.companyId === scope.companyId && (!scope.issueId || entry.issueId === scope.issueId)),
      load, check,
    }, canRun);
  }
  return { load, check, register };
}
