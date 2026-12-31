import { logger } from "../middleware/logger.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { DELIVERY_QUEUES as q, type DeliveryQueue } from "./delivery-work-notifications.js";
import { readRunControllerReadiness, subscribeRunControllerReadiness, RUN_START_HANDOVER_RENEW_MS } from "./run-start-handover.js";
import { readTaskDrain } from "./task-admission.js";

// Fork: only queues reconstructible from committed rows, never an execution or timer owner.
const shared = new Set<DeliveryQueue>([
  q.externalConversationSettlement, q.nativeRecoveryNotices, q.nativeRunProjection,
  q.nativeStatusReassessment, q.nativeReviewResponse, q.nativePendingEffects,
  q.automaticCompletionReviews, q.obsoletePolicyReviews, q.instructionCommit, q.providerLimitResume,
  q.strandedAssignments, q.assignedWorkInvariant, q.resolvedDependencies, q.staleIssueLocks,
  q.orphanBlockers, q.activeRecoveryActions, q.taskWatchdogs,
  q.deferredExecutionReceipts, q.taskRetryReceiptSettlement, q.nativeStatusWakeIntents,
]);
let count: number | undefined, said: boolean | undefined;
function carriers() {
  const value = process.env.PAPERCLIP_SERVER_SHARED_WORK;
  if (value === undefined) return 0;
  if (crossProcessWorkEnabled() && /^\d+$/.test(value) && Number.isSafeInteger(Number(value)) && Number(value) > 0) return Number(value);
  logger.warn("Ignoring PAPERCLIP_SERVER_SHARED_WORK");
  return 0;
}

export function watchSharedWork(queue: DeliveryQueue, change: (active: boolean, leased: boolean) => void) {
  if (!shared.has(queue)) return;
  const limit = count ??= carriers();
  if (!limit) return;
  let active: boolean | undefined, leased = false, timer: ReturnType<typeof setTimeout> | undefined;
  function update(stable = false) {
    const { self, peers } = readRunControllerReadiness();
    // Before the first lease there is no evidence anyone else will serve.
    const next = self ? peers.filter(p => p.epoch < self.epoch || p.epoch === self.epoch && p.bootId < self.bootId).length < limit
      : active === undefined && !readTaskDrain(new Date());
    // Take over immediately. Give a returning older peer one renewal before yielding.
    if (active && self && !next && !stable) {
      timer ??= setTimeout(() => update(true), RUN_START_HANDOVER_RENEW_MS + 250).unref();
      return;
    }
    clearTimeout(timer);
    timer = undefined;
    if (self && said !== next) {
      said = next;
      logger.info({ carries: next, epoch: self.epoch, carriers: limit }, next ? "This server carries the shared work" : "This server leaves the shared work to others");
    }
    // A server works before it has a lease. Its first one says whether it carries: tell that once, too.
    if (active !== next || self && !leased) {
      leased ||= !!self;
      change(active = next, leased);
    }
  }
  update();
  const unsubscribe = subscribeRunControllerReadiness(update);
  return () => { clearTimeout(timer); unsubscribe(); };
}
