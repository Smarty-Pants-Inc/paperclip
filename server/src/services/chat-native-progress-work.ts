import { and, eq, exists, or, sql } from "drizzle-orm";
import { chatConversations, chatEndpoints, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";
import { allowsAutomaticRunPublication, type ChatRunProjectionScope } from "./chat-run-publication-policy.js";
import { loadNativeChatProgressScopes, reconcileNativeChatProgress } from "./chat-native-progress.js";

type Entry = { id: string; companyId: string; issueId: string; dueAt: number; revisit?: boolean };
const batchSize = 100;
const SERVICE_MEMORY_MS = 60_000;

export function nativeChatProgressWork(db: Db) {
  // Fork: every step of every run asks for progress to publish, and most companies have no chat service that could take
  // it. So first whether there is one, remembered for a short while. A new service wakes the whole company (load).
  // All it demands the search demands too, so it never rules out what the search would find. That is why a removed service
  // still counts while one of its conversations is open.
  const services = new Map<string, { any: boolean; until: number }>();
  async function hasService(companyId: string): Promise<boolean> {
    const known = services.get(companyId);
    if (known && known.until > Date.now()) return known.any;
    // The states stand in the text, as in the search: with values PostgreSQL can't use an index on them for a plan it keeps.
    const rows = await db.select({ id: chatEndpoints.id }).from(chatEndpoints)
      .where(and(eq(chatEndpoints.companyId, companyId), sql`${chatEndpoints.publicationMode} = 'automatic'`, allowsAutomaticRunPublication(),
        or(sql`${chatEndpoints.status} <> 'archived'`, exists(db.select({ id: chatConversations.id }).from(chatConversations).where(and(
          eq(chatConversations.companyId, companyId), eq(chatConversations.endpointId, chatEndpoints.id),
          sql`${chatConversations.state} in ('active', 'waiting')`)))))).limit(1);
    services.set(companyId, { any: rows.length > 0, until: Date.now() + SERVICE_MEMORY_MS });
    return rows.length > 0;
  }
  async function load(scope?: ChatRunProjectionScope, signal?: AbortSignal): Promise<Entry[]> {
    signal?.throwIfAborted();
    if (scope?.issueId) {
      return [{ companyId: scope.companyId, issueId: scope.issueId, id: `${scope.companyId}:${scope.issueId}`, dueAt: 0 }];
    }
    if (scope) {
      services.delete(scope.companyId);
      if (!await hasService(scope.companyId)) return [];
    } else services.clear();
    return (await loadNativeChatProgressScopes(db, scope, signal)).map(row => ({
      ...row, id: `${row.companyId}:${row.issueId}`, dueAt: 0,
    }));
  }
  async function check(entry: Entry, signal?: AbortSignal): Promise<Entry | null> {
    if (!await hasService(entry.companyId)) return null;
    if (entry.revisit) entry = { ...entry, revisit: false };
    const result = await reconcileNativeChatProgress(db, {
      scope: { companyId: entry.companyId, issueId: entry.issueId }, limit: batchSize, signal,
    });
    if (result.inserted === batchSize) return { ...entry, dueAt: Date.now() };
    if (result.nextDueAt !== null) return { ...entry, dueAt: result.contended ? Math.min(result.nextDueAt, Date.now() + 1000) : result.nextDueAt };
    return result.contended ? { ...entry, dueAt: Date.now() + 1000 } : null;
  }
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    return registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.chatNativeProgress,
      decodeScope: (hint: string): ChatRunProjectionScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
      matches: (entry: Entry, scope?: ChatRunProjectionScope) => !scope ||
        (entry.companyId === scope.companyId && (!scope.issueId || entry.issueId === scope.issueId)),
      load,
      check: (entry, signal) => {
        // The direct check answers "nothing now". The queue must also keep a hint
        // that only a remembered negative would dismiss. Reuse its one deadline
        // per task; a fresh negative at expiry is final, not a periodic poll.
        const known = services.get(entry.companyId);
        if (!entry.revisit && known && !known.any && known.until > Date.now()) {
          return Promise.resolve({ ...entry, dueAt: known.until, revisit: true });
        }
        return check(entry, signal);
      },
    }, canRun);
  }
  return { load, check, register };
}
