import type { QueryClient, QueryKey } from "@tanstack/react-query";
import type { Agent, Issue, IssueRecentComments } from "@paperclipai/shared";
import { classifyError } from "@/api/errors";
import { issuesApi } from "@/api/issues";
import { hasUnverifiedSession } from "@/lib/cached-session";
import { refKey } from "@/lib/issue-alias-cache";
import { mergeWindowComments } from "@/lib/issue-comment-window-query";
import { EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL } from "@/lib/issue-detail-preload-events";
import { ISSUE_CHAT_BOOTSTRAP_FRESH_MS, type IssueChatBootstrapEntry } from "@/lib/issueChatBootstrapCache";
import { failClosedPersistedSession, forgetSavedAgentChat, isRestoredSavedRead } from "@/lib/persisted-query-cache";
import { agentRouteRef } from "@/lib/utils";
import { queryKeys } from "@/lib/queryKeys";

/** Payload returned by `GET /api/companies/by-prefix/:prefix/chats/:agentRef/bootstrap`. */
export type EarlyAgentChatBootstrapPayload = {
  companyId: string;
  userId: string;
  agentRef: string;
  agent: Agent;
  chat: Issue | null;
  bootstrap: IssueChatBootstrapEntry | null;
};

/** Non-ok 401/403 marker preserved by the inline `<head>` bootstrap script. */
export type EarlyAgentChatBootstrapAuthRefusal = {
  __earlyBootstrapHttpStatus: 401 | 403;
};

/** Set by the inline script on a hard load of `/:companyPrefix/chats/:agentRef`. */
type EarlyAgentChatBootstrap = {
  prefix: string;
  agentRef: string;
  startedAt?: number;
  promise: Promise<EarlyAgentChatBootstrapPayload | EarlyAgentChatBootstrapAuthRefusal | { __earlyBootstrapHttpStatus: 404 } | null>;
};

type Owner = { account: string | null | undefined; revoked: boolean };

type AdoptedAgentChatBootstrap = {
  prefix: string;
  agentRef: string;
  owner: Owner;
  startedAt: number;
  settledAt?: number;
  payload: EarlyAgentChatBootstrapPayload | null;
  promise: Promise<EarlyAgentChatBootstrapPayload | null>;
};

export type AdoptedAgentChatBootstrapHandle = {
  payload: EarlyAgentChatBootstrapPayload | null;
  settled: boolean;
  promise: Promise<EarlyAgentChatBootstrapPayload | null>;
};

export type SeedEarlyIssueBootstrapFn = (
  queryClient: QueryClient,
  companyId: string,
  item: IssueChatBootstrapEntry,
  startedAt: number,
  userId?: string,
) => boolean;

let adoptedAgentChatBootstrap: AdoptedAgentChatBootstrap | null = null;
const pendingOwners = new Set<Owner>();
let stopWatchingSession: (() => void) | null = null;

function sessionAccount(queryClient: QueryClient): string | null | undefined {
  const session = queryClient.getQueryState<{ user?: { id?: unknown } | null } | null>(queryKeys.auth.session)?.data;
  if (session === undefined) return undefined;
  return typeof session?.user?.id === "string" ? session.user.id : null;
}

function bindOwner(owner: Owner, current: string | null | undefined): boolean {
  if (owner.revoked) return false;
  if (current === null) {
    owner.revoked = true;
    return false;
  }
  if (owner.account !== undefined) return owner.account === current;
  if (current === undefined) return true;
  owner.account = current;
  return true;
}

function newOwner(queryClient: QueryClient): Owner {
  const owner: Owner = { account: sessionAccount(queryClient), revoked: false };
  if (owner.account === null) {
    owner.revoked = true;
    return owner;
  }
  if (owner.account !== undefined) return owner;
  pendingOwners.add(owner);
  stopWatchingSession ??= queryClient.getQueryCache().subscribe(() => {
    const current = sessionAccount(queryClient);
    if (current === undefined) return;
    for (const pending of pendingOwners) bindOwner(pending, current);
    pendingOwners.clear();
    stopWatchingSession?.();
    stopWatchingSession = null;
  });
  return owner;
}

function agentChatBootstrapOwnerMatches(
  adopted: AdoptedAgentChatBootstrap,
  currentAccount: string | null | undefined,
  payloadUserId?: string | null,
): boolean {
  if (!bindOwner(adopted.owner, currentAccount)) return false;
  if (payloadUserId && currentAccount !== undefined && currentAccount !== payloadUserId) {
    adopted.owner.revoked = true;
    return false;
  }
  return true;
}

function isValidEarlyAgentChatPayload(value: unknown): value is EarlyAgentChatBootstrapPayload {
  if (!value || typeof value !== "object") return false;
  const candidate = value as Partial<EarlyAgentChatBootstrapPayload>;
  if (
    typeof candidate.companyId !== "string" || !candidate.companyId ||
    typeof candidate.userId !== "string" || !candidate.userId ||
    typeof candidate.agentRef !== "string" || !candidate.agentRef ||
    !candidate.agent || typeof candidate.agent !== "object" ||
    typeof candidate.agent.id !== "string" || !candidate.agent.id ||
    candidate.agent.companyId !== candidate.companyId
  ) {
    return false;
  }
  if (candidate.chat !== null && candidate.chat !== undefined) {
    if (
      typeof candidate.chat !== "object" ||
      typeof candidate.chat.id !== "string" || !candidate.chat.id ||
      candidate.chat.companyId !== candidate.companyId ||
      (candidate.chat.conversationUserId ?? null) !== candidate.userId
    ) {
      return false;
    }
  }
  return true;
}

// Capture only the restored conversation for this route. A delayed refusal
// must not remove a replacement chat or another company's saved history.
function savedChatForRoute(client: QueryClient, userId: string, prefix: string, ref: string) {
  const directory = client.getQueryData<{ companies: { id: string; issuePrefix: string }[] }>(queryKeys.companies.list(userId));
  const company = directory?.companies?.find(row => row.issuePrefix?.toUpperCase() === prefix.toUpperCase());
  if (!company) return;
  const agents = client.getQueryData<Agent[]>(queryKeys.agents.list(company.id));
  const agentId = agents?.find(agent => agent.id === ref || agentRouteRef(agent) === ref)?.id ?? ref;
  const key = queryKeys.agentChats.detail(company.id, userId, agentId);
  if (isRestoredSavedRead(client, key)) return client.getQueryData<Issue>(key);
  const list = queryKeys.agentChats.list(company.id, userId);
  if (isRestoredSavedRead(client, list)) return client.getQueryData<Issue[]>(list)?.find(chat =>
    chat.conversationAgentId === agentId && chat.companyId === company.id && chat.conversationUserId === userId);
}

export function consumeGlobalEarlyAgentChatBootstrap(
  queryClient: QueryClient,
  seedIssueBootstrap: SeedEarlyIssueBootstrapFn,
): AdoptedAgentChatBootstrap | null {
  if (typeof window === "undefined") return adoptedAgentChatBootstrap;
  const holder = window as unknown as Record<string, EarlyAgentChatBootstrap | undefined>;
  const early = holder[EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL];
  if (!early) return adoptedAgentChatBootstrap;
  delete holder[EARLY_AGENT_CHAT_BOOTSTRAP_GLOBAL];
  if (typeof early.prefix !== "string" || !early.prefix || typeof early.agentRef !== "string" || !early.agentRef) {
    return adoptedAgentChatBootstrap;
  }
  const startedAt = typeof early.startedAt === "number" ? early.startedAt : Date.now();
  if (sessionAccount(queryClient) === null) return null;
  const owner = newOwner(queryClient);
  const saved = owner.account ? savedChatForRoute(queryClient, owner.account, early.prefix, early.agentRef) : undefined;
  const adopted: AdoptedAgentChatBootstrap = {
    prefix: early.prefix.toUpperCase(),
    agentRef: early.agentRef,
    owner,
    startedAt,
    payload: null,
    promise: Promise.resolve(null),
  };
  const refuse = (accountRefused: boolean) => {
    adopted.owner.revoked = true;
    if (accountRefused && hasUnverifiedSession(queryClient)) {
      failClosedPersistedSession(queryClient);
    } else if (saved) {
      forgetSavedAgentChat(queryClient, saved);
    }
    return null;
  };
  adopted.promise = Promise.resolve(early.promise).then((raw) => {
    adopted.settledAt = Date.now();
    if (raw && typeof raw === "object" && "__earlyBootstrapHttpStatus" in raw) {
      return refuse(raw.__earlyBootstrapHttpStatus !== 404);
    }
    if (!isValidEarlyAgentChatPayload(raw)) return null;
    if (saved && raw.userId !== saved.conversationUserId) return refuse(true);
    const detailKey = queryKeys.agentChats.detail(raw.companyId, raw.userId, raw.agent.id);
    if (saved && raw.chat === null) {
      // An empty conversation is a successful draft read. Detach the matching
      // detail from the old issue before revoking its saved history, so we
      // don't cancel the mounted reader or replace a newer conversation.
      if (queryClient.getQueryData<Issue>(detailKey)?.id === saved.id) {
        queryClient.setQueryData<Issue | null>(detailKey, null);
      }
      forgetSavedAgentChat(queryClient, saved);
    }
    if (Date.now() - startedAt >= ISSUE_CHAT_BOOTSTRAP_FRESH_MS) return null;
    const currentAccount = sessionAccount(queryClient);
    if (!agentChatBootstrapOwnerMatches(adopted, currentAccount, raw.userId)) {
      if (currentAccount && currentAccount !== raw.userId && hasUnverifiedSession(queryClient)) {
        failClosedPersistedSession(queryClient);
      }
      return null;
    }
    adopted.payload = raw;
    const chat = raw.chat ?? null;
    if (chat && raw.bootstrap?.issue?.id === chat.id && raw.bootstrap.issue.companyId === raw.companyId) {
      seedIssueBootstrap(queryClient, raw.companyId, raw.bootstrap, startedAt, raw.userId);
    }
    const existingDetail = queryClient.getQueryState(detailKey);
    if (
      !existingDetail ||
      (isRestoredSavedRead(queryClient, detailKey) && existingDetail.fetchStatus !== "fetching") ||
      (existingDetail.data === undefined && !existingDetail.isInvalidated)
    ) {
      queryClient.setQueryData<Issue | null>(detailKey, chat);
    }
    return raw;
  }, (error) => {
    adopted.settledAt = Date.now();
    const refusal = classifyError(error);
    if (refusal === "not_found") return refuse(false);
    if (refusal === "auth" || refusal === "forbidden") return refuse(true);
    return null;
  });
  // A slow entry bundle can miss the sharing window. Still observe the
  // inline answer above for refusals and absences, but never share stale data.
  if (Date.now() - startedAt >= ISSUE_CHAT_BOOTSTRAP_FRESH_MS) return null;
  adoptedAgentChatBootstrap = adopted;
  return adopted;
}

/**
 * Return the in-flight or settled early agent-chat bootstrap started by the
 * inline `<head>` script for `/:companyPrefix/chats/:agentRef`, when it still
 * matches the active route and signed-in account.
 */
export function readAdoptedEarlyAgentChatBootstrap(
  queryClient: QueryClient,
  companyPrefix: string | null | undefined,
  agentRef: string | null | undefined,
  seedIssueBootstrap: SeedEarlyIssueBootstrapFn,
): AdoptedAgentChatBootstrapHandle | null {
  const adopted = consumeGlobalEarlyAgentChatBootstrap(queryClient, seedIssueBootstrap);
  if (!adopted || !agentRef) return null;
  const now = Date.now();
  if (now - adopted.startedAt >= ISSUE_CHAT_BOOTSTRAP_FRESH_MS) {
    if (adoptedAgentChatBootstrap === adopted) adoptedAgentChatBootstrap = null;
    return null;
  }
  if (companyPrefix && adopted.prefix !== companyPrefix.toUpperCase()) return null;
  if (refKey(adopted.agentRef) !== refKey(agentRef)) return null;
  if (!agentChatBootstrapOwnerMatches(adopted, sessionAccount(queryClient), adopted.payload?.userId)) {
    return null;
  }
  return {
    payload: adopted.payload,
    settled: adopted.settledAt !== undefined,
    promise: adopted.promise,
  };
}

function sameInteractionCards(
  previous: IssueChatBootstrapEntry["interactions"],
  next: IssueChatBootstrapEntry["interactions"],
) {
  return previous.length === next.length && previous.every((card, index) => {
    const other = next[index];
    return other?.id === card.id && other.status === card.status && other.updatedAt === card.updatedAt;
  });
}

/**
 * The socket refreshes active queries. A late chat mount can still see the
 * document's inactive seed, and events before subscription aren't replayed.
 * Check only that seed's comments and cards, once for both issue aliases.
 */
export async function reconcileEarlyAgentChat(
  client: QueryClient,
  companyId: string,
  isCurrentSocket: () => boolean,
) {
  const early = adoptedAgentChatBootstrap;
  if (!early || Date.now() - early.startedAt >= ISSUE_CHAT_BOOTSTRAP_FRESH_MS) return;
  const payload = early.payload ?? await early.promise;
  if (!payload?.chat || payload.companyId !== companyId) return;
  const { chat, bootstrap, userId } = payload;
  if (bootstrap?.issue?.id !== chat.id || bootstrap.issue.companyId !== companyId) return;
  const ownsOpening = () => isCurrentSocket() && adoptedAgentChatBootstrap === early &&
    sessionAccount(client) === userId && agentChatBootstrapOwnerMatches(early, userId);
  if (!ownsOpening()) return;

  const refs = chat.identifier ? [chat.id, chat.identifier] : [chat.id];
  const check = async <T>(key: (ref: string) => QueryKey, read: () => Promise<T | undefined>) => {
    const queries = refs.map(ref => client.getQueryCache().find({ queryKey: key(ref), exact: true }));
    if (queries.some(query => query?.isActive())) return;
    const seeds = queries.flatMap(query => {
      const state = query?.state;
      return query && state?.data !== undefined && state.dataUpdatedAt === early.startedAt &&
        !state.isInvalidated && state.fetchStatus === "idle" ? [{ query, state }] : [];
    });
    if (!seeds.length) return;
    try {
      const result = await read();
      if (!ownsOpening() || result === undefined) return;
      for (const { query, state } of seeds) {
        // Don't resurrect an evicted query or replace a newer read or live update.
        if (client.getQueryState(query.queryKey) === state) client.setQueryData(query.queryKey, result);
      }
    } catch {
      if (!ownsOpening()) return;
      // Leave a failed check to the normal mount/focus read, not another bootstrap.
      for (const { query, state } of seeds) {
        if (client.getQueryState(query.queryKey) === state) query.invalidate();
      }
    }
  };

  await Promise.all([
    check<IssueRecentComments>(ref => [...queryKeys.issues.comments(ref), "recent"], async () => {
      const recent = bootstrap.recentComments;
      if (!recent) return;
      const added = await issuesApi.listComments(chat.id, {
        after: recent.latestCommentId ?? undefined, order: "asc",
      }, { fresh: true, cache: "no-store" });
      if (!added.length) return;
      const comments = mergeWindowComments(recent.comments, added);
      return {
        ...recent,
        oldestCommentId: recent.oldestCommentId ?? comments[0]?.id ?? null,
        latestCommentId: added[added.length - 1].id,
        comments,
      };
    }),
    // Interactions have no cursor: read this one conversation's list.
    check(queryKeys.issues.interactions, async () => {
      const interactions = await issuesApi.listInteractions(chat.id);
      if (sameInteractionCards(bootstrap.interactions, interactions)) return;
      return interactions;
    }),
  ]);
}

/**
 * Await an early agent-chat bootstrap with a hard deadline and optional abort
 * signal so a stalled early fetch never blocks normal chat loading.
 */
export function awaitEarlyAgentChatBootstrap(
  promise: Promise<EarlyAgentChatBootstrapPayload | null>,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<EarlyAgentChatBootstrapPayload | null | "stalled"> {
  if (signal?.aborted) {
    const reason = signal.reason;
    return Promise.reject(
      reason instanceof Error
        ? reason
        : typeof DOMException !== "undefined"
          ? new DOMException("The operation was aborted.", "AbortError")
          : Object.assign(new Error("The operation was aborted."), { name: "AbortError" }),
    );
  }
  return new Promise<EarlyAgentChatBootstrapPayload | null | "stalled">((resolve, reject) => {
    let settled = false;
    const cleanup = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      const reason = signal?.reason;
      reject(
        reason instanceof Error
          ? reason
          : typeof DOMException !== "undefined"
            ? new DOMException("The operation was aborted.", "AbortError")
            : Object.assign(new Error("The operation was aborted."), { name: "AbortError" }),
      );
    };
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve("stalled");
    }, timeoutMs);
    signal?.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(value);
      },
      () => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(null);
      },
    );
  });
}

export function getInFlightEarlyAgentChatBootstrap(): {
  prefix: string;
  agentRef: string;
  startedAt: number;
  promise: Promise<EarlyAgentChatBootstrapPayload | null>;
} | null {
  const adopted = adoptedAgentChatBootstrap;
  if (!adopted || adopted.settledAt !== undefined || adopted.owner.revoked) return null;
  if (Date.now() - adopted.startedAt >= ISSUE_CHAT_BOOTSTRAP_FRESH_MS) return null;
  return {
    prefix: adopted.prefix,
    agentRef: adopted.agentRef,
    startedAt: adopted.startedAt,
    promise: adopted.promise,
  };
}

export function getInFlightEarlyAgentChatBootstrapPromise(): Promise<EarlyAgentChatBootstrapPayload | null> | null {
  return getInFlightEarlyAgentChatBootstrap()?.promise ?? null;
}

export function hasActiveEarlyAgentChatBootstrap(): boolean {
  const adopted = adoptedAgentChatBootstrap;
  if (!adopted || adopted.owner.revoked) return false;
  return Date.now() - adopted.startedAt < ISSUE_CHAT_BOOTSTRAP_FRESH_MS;
}

export function getAdoptedEarlyAgentChatIssueAliases(): string[] {
  const adopted = adoptedAgentChatBootstrap;
  if (!adopted || adopted.owner.revoked || !adopted.payload?.chat) return [];
  if (Date.now() - adopted.startedAt >= ISSUE_CHAT_BOOTSTRAP_FRESH_MS) return [];
  const { chat, bootstrap } = adopted.payload;
  return [bootstrap?.ref, chat.id, chat.identifier].filter((ref): ref is string => Boolean(ref));
}

export function resetEarlyAgentChatBootstrapForTest() {
  adoptedAgentChatBootstrap = null;
  pendingOwners.clear();
  stopWatchingSession?.();
  stopWatchingSession = null;
}
