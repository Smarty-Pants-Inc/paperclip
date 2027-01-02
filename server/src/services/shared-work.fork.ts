import { and, gt, isNotNull, isNull, ne, sql } from "drizzle-orm";
import { controllerInstances } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { registeredControllerInstanceDb } from "./controller-instance-lease.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { DELIVERY_QUEUES as q, type DeliveryQueue } from "./delivery-work-notifications.js";
import { readRunControllerReadiness, subscribeRunControllerReadiness, RUN_START_HANDOVER_RENEW_MS } from "./run-start-handover.js";

// Fork: only queues reconstructible from committed rows, never an execution or timer owner.
const shared = new Set<DeliveryQueue>([
  q.externalConversationSettlement, q.nativeRecoveryNotices, q.nativeRunProjection,
  q.nativeStatusReassessment, q.nativeReviewResponse, q.nativePendingEffects,
  q.automaticCompletionReviews, q.obsoletePolicyReviews, q.instructionCommit, q.providerLimitResume,
  q.strandedAssignments, q.assignedWorkInvariant, q.resolvedDependencies, q.staleIssueLocks,
  q.orphanBlockers, q.activeRecoveryActions, q.taskWatchdogs,
  q.deferredExecutionReceipts, q.taskRetryReceiptSettlement, q.nativeStatusWakeIntents,
  q.budgetEnforcement, q.strandedAgentStatus, q.attentionRetention, q.skillSourceSync,
  // Chat: what is sent over plain calls under a saved claim, and what only writes rows. Not the queues that can need a
  // live connection (chatInbound, chatPublications, chatProviderEffects, chatReceiptReactions, chatReceivers).
  q.chatGitHubPublications, q.chatGitHubTerminalResponses, q.chatGitHubAcknowledgements, q.chatGitHubReviewChecks,
  q.chatGitHubReviewProjection, q.chatGitHubIngress, q.chatNativeProgress, q.chatRunMilestones,
  q.chatInboundWakeNotices, q.chatFailedRetryNotices, q.chatTerminalConfirmations,
  q.chatBoardMessages, q.chatTaskStarts, q.chatSessionStops, q.chatSessionSyncs, q.chatReceipts, q.chatVerification,
]);
const ASK_MS = 10_000;
let count: number | undefined, said: boolean | undefined;
function carriers() {
  const value = process.env.PAPERCLIP_SERVER_SHARED_WORK;
  if (value === undefined) return 0;
  if (crossProcessWorkEnabled() && /^\d+$/.test(value) && Number.isSafeInteger(Number(value)) && Number(value) > 0) return Number(value);
  logger.warn("Ignoring PAPERCLIP_SERVER_SHARED_WORK");
  return 0;
}

// Without a lease of its own, while it starts or is being emptied, a server doesn't see the others' leases. So it asks
// whether another one is ready, once for all its queues, and goes on with the shared work while nobody is.
let others = false, asking = false, question: ReturnType<typeof setTimeout> | undefined;
const unleased = new Set<() => void>();
async function ask() {
  if (asking) return;
  clearTimeout(question);
  asking = true;
  // No answer: then nobody is known to do it.
  others = await anotherServerIsReady().catch(() => false);
  asking = false;
  for (const answer of [...unleased]) answer();
  if (unleased.size) question = setTimeout(() => void ask(), ASK_MS).unref();
}
async function anotherServerIsReady() {
  const [peer] = await registeredControllerInstanceDb()?.select({ bootId: controllerInstances.bootId }).from(controllerInstances)
    .where(and(ne(controllerInstances.bootId, currentControllerBootId()), isNotNull(controllerInstances.dispatchingAt),
      gt(controllerInstances.dispatchLeaseExpiresAt, sql`now()`), isNull(controllerInstances.stoppedAt),
      isNull(controllerInstances.fencedAt))).limit(1) ?? [];
  return peer !== undefined;
}

export function watchSharedWork(queue: DeliveryQueue, change: (active: boolean, leased: boolean) => void) {
  if (!shared.has(queue)) return;
  const limit = count ??= carriers();
  if (!limit) return;
  let active: boolean | undefined, leased = false, timer: ReturnType<typeof setTimeout> | undefined;
  function set(next: boolean, self: boolean) {
    // A server works before it has a lease. Its first one says whether it carries: tell that once, too.
    if (active === next && (!self || leased)) return;
    leased ||= self;
    change(active = next, leased);
  }
  const answer = () => { if (!readRunControllerReadiness().self) set(!others, false); };
  function update(stable = false) {
    const { self, peers } = readRunControllerReadiness();
    if (!self) {
      clearTimeout(timer);
      timer = undefined;
      // Until the answer it goes on with what it did.
      if (active === undefined) set(true, false);
      unleased.add(answer);
      void ask();
      return;
    }
    unleased.delete(answer);
    const next = peers.filter(p => p.epoch < self.epoch || p.epoch === self.epoch && p.bootId < self.bootId).length < limit;
    // Take over immediately. Give a returning older peer one renewal before yielding.
    if (active && !next && !stable) {
      timer ??= setTimeout(() => update(true), RUN_START_HANDOVER_RENEW_MS + 250).unref();
      return;
    }
    clearTimeout(timer);
    timer = undefined;
    if (said !== next) {
      said = next;
      logger.info({ carries: next, epoch: self.epoch, carriers: limit }, next ? "This server carries the shared work" : "This server leaves the shared work to others");
    }
    set(next, true);
  }
  update();
  const unsubscribe = subscribeRunControllerReadiness(update);
  return () => { clearTimeout(timer); unleased.delete(answer); unsubscribe(); };
}
