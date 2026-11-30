import { createContext, useLayoutEffect, useState } from "react";
import { useQueryClient, type QueryClient, type QueryKey } from "@tanstack/react-query";
import type { Agent, Issue, IssueChatBootstrapItem } from "@paperclipai/shared";
import { api } from "@/api/client";
import { seedIssueChatBootstrap, type IssueChatBootstrapEntry } from "./issueChatBootstrapCache";
import { queryKeys } from "./queryKeys";
import { agentRouteRef } from "./utils";

export type ChatOpenAgent = Pick<Agent, "id" | "companyId" | "name" | "urlKey" | "adapterType">;
export interface ChatOpenResponse {
  viewerUserId: string;
  agent: ChatOpenAgent;
  bootstrap: IssueChatBootstrapItem | null;
}

export const AgentChatOpenContext = createContext<ChatOpenResponse | null>(null);

// A partial selected-agent projection must never occupy an agents.detail key.
export const chatOpenAgentKey = (companyId: string, agentId: string) =>
  ["chat-open-agent", companyId, agentId] as const;

type Session = { user?: { id?: string }; session?: { userId?: string } } | null;
const viewerId = (session: Session | undefined) => session?.user?.id ?? session?.session?.userId ?? null;

export function readAgentChatOpen(companyId: string, agentRef: string, signal: AbortSignal) {
  return api.get<ChatOpenResponse>(
    `/companies/${companyId}/chats/${encodeURIComponent(agentRef)}/open`,
    { signal, fresh: true, cache: "no-store" },
  );
}

function seedSelected(queryClient: QueryClient, key: QueryKey, data: unknown, requestedAt: number) {
  const state = queryClient.getQueryState(key);
  if (state?.isInvalidated || (state?.data !== undefined && state.dataUpdatedAt >= requestedAt)) return;
  queryClient.setQueryData(key, data, { updatedAt: requestedAt });
}

/** Validate the whole envelope before writing any cache, especially private history. */
export function seedAgentChatOpen(
  queryClient: QueryClient,
  response: ChatOpenResponse,
  scope: { companyId: string; agentRef: string; userId: string | null; requestedAt: number },
) {
  const { companyId, agentRef, userId, requestedAt } = scope;
  if (!userId || response?.viewerUserId !== userId || response.agent?.companyId !== companyId
    || (response.agent.id !== agentRef && agentRouteRef(response.agent) !== agentRef)
    || response.bootstrap === undefined) return false;
  const issue = response.bootstrap?.issue ?? null;
  if (response.bootstrap !== null && (!issue || issue.companyId !== companyId
    || issue.conversationAgentId !== response.agent.id || issue.conversationUserId !== userId)) return false;

  seedSelected(queryClient, chatOpenAgentKey(companyId, response.agent.id), response.agent, requestedAt);
  seedSelected(queryClient, queryKeys.agentChats.detail(companyId, userId, response.agent.id), issue, requestedAt);
  if (issue) {
    const key = queryKeys.agentChats.list(companyId, userId);
    const state = queryClient.getQueryState<Issue[]>(key);
    // Merge a selected row, never pass a partial list off as a fresh navigation snapshot.
    if (!state?.isInvalidated && (!state?.data || state.dataUpdatedAt < requestedAt)) {
      queryClient.setQueryData<Issue[]>(key, (previous) => {
        const rows = previous ?? [];
        return rows.some(row => row.id === issue.id)
          ? rows.map(row => row.id === issue.id ? issue : row)
          : [...rows, issue];
      }, { updatedAt: state?.dataUpdatedAt ?? 0 });
    }
    seedIssueChatBootstrap(queryClient, response.bootstrap as IssueChatBootstrapEntry, { companyId, requestedAt });
  }
  return true;
}

/**
 * Speculate beside the old path, not ahead of it. Missing/older servers, errors,
 * and a slow opening read add no gate, retry, or error UI to the existing path.
 * The result is published only after the session agrees and its cache is seeded.
 */
export function useAgentChatOpen(companyId: string | null, agentRef: string, enabled: boolean) {
  const queryClient = useQueryClient();
  const [opened, setOpened] = useState<{
    companyId: string; agentRef: string; userId: string; response: ChatOpenResponse;
  } | null>(null);
  useLayoutEffect(() => {
    if (!enabled || !companyId || !agentRef) return;
    const controller = new AbortController();
    const requestedAt = Date.now();
    const startingViewer = viewerId(queryClient.getQueryData<Session>(queryKeys.auth.session));
    let active = true;
    let response: ChatOpenResponse | undefined;
    let acceptedUserId: string | undefined;
    const accept = () => {
      const session = queryClient.getQueryState<Session>(queryKeys.auth.session);
      if (!active || session?.status !== "success") return;
      const userId = viewerId(session.data);
      if (startingViewer && userId !== startingViewer) {
        active = false;
        controller.abort();
        setOpened(null);
        return;
      }
      if (acceptedUserId !== undefined) {
        if (userId !== acceptedUserId) {
          active = false;
          controller.abort();
          setOpened(null);
        }
        return;
      }
      if (!response) return;
      if (!seedAgentChatOpen(queryClient, response, { companyId, agentRef, userId, requestedAt })) {
        active = false;
        response = undefined;
        return;
      }
      acceptedUserId = userId!;
      setOpened({ companyId, agentRef, userId: userId!, response });
    };
    // A cold session may settle after the open response. Do not forge a session
    // or wait on it before starting the authenticated server read.
    const unsubscribe = queryClient.getQueryCache().subscribe(event => {
      if (event.query.queryKey[0] === queryKeys.auth.session[0]) accept();
    });
    void readAgentChatOpen(companyId, agentRef, controller.signal).then(value => {
      if (!active) return;
      response = value;
      accept();
    }).catch(() => { /* The unchanged path is already running. */ });
    return () => { active = false; unsubscribe(); controller.abort(); };
  }, [queryClient, companyId, agentRef, enabled]);
  const session = queryClient.getQueryData<Session>(queryKeys.auth.session);
  return enabled && opened?.companyId === companyId && opened.agentRef === agentRef
    && opened.userId === viewerId(session) ? opened.response : null;
}
