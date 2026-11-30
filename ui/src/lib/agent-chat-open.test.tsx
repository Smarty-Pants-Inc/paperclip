// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { api } from "@/api/client";
import type { Issue } from "@paperclipai/shared";
import { queryKeys } from "./queryKeys";
import { hasFreshIssueChatFirstFrame } from "./issueChatBootstrapCache";
import { chatOpenAgentKey, seedAgentChatOpen, useAgentChatOpen, type ChatOpenResponse } from "./agent-chat-open";

const scope = { companyId: "company-a", agentRef: "helper", userId: "viewer-a", requestedAt: 100 };
function response(): ChatOpenResponse {
  return {
    viewerUserId: "viewer-a",
    agent: { id: "agent-a", companyId: "company-a", name: "Helper", urlKey: "helper", adapterType: "codex_local" },
    bootstrap: {
      ref: "chat-a",
      issue: { id: "chat-a", companyId: "company-a", conversationAgentId: "agent-a", conversationUserId: "viewer-a" } as Issue,
      recentComments: { comments: [], hasMore: false, oldestCommentId: null, latestCommentId: null },
      commentInputFacts: [], recentActivity: [], recentRuns: [], interactions: [], attachments: [], liveRuns: [], activeRun: null,
    },
  };
}
let client: QueryClient;
let root: Root | undefined;
let container: HTMLDivElement | undefined;
beforeEach(() => {
  client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity, gcTime: Infinity } } });
});
afterEach(async () => {
  if (root) await act(async () => root!.unmount());
  root = undefined; container?.remove(); container = undefined; client.clear(); vi.restoreAllMocks();
});
it("seeds the scoped selection and every first-frame key without forging a full agent", () => {
  const result = response();
  expect(seedAgentChatOpen(client, result, scope)).toBe(true);
  expect(client.getQueryData(chatOpenAgentKey("company-a", "agent-a"))).toEqual(result.agent);
  expect(client.getQueryData(queryKeys.agents.detail("agent-a"))).toBeUndefined();
  expect(client.getQueryData(queryKeys.agentChats.detail("company-a", "viewer-a", "agent-a"))).toEqual(result.bootstrap!.issue);
  expect(client.getQueryData(queryKeys.agentChats.list("company-a", "viewer-a"))).toEqual([result.bootstrap!.issue]);
  expect(client.getQueryData(queryKeys.issues.detail("chat-a"))).toBeUndefined();
  expect(hasFreshIssueChatFirstFrame(client, ["chat-a"], 101)).toBe(true);
});
it.each(["viewer", "company", "agent", "issue-company", "issue-viewer", "missing-bootstrap"])("rejects %s skew before any write", kind => {
  const result = response();
  if (kind === "viewer") result.viewerUserId = "viewer-b";
  if (kind === "company") result.agent.companyId = "company-b";
  if (kind === "agent") result.agent.urlKey = "someone-else";
  if (kind === "issue-company") result.bootstrap!.issue.companyId = "company-b";
  if (kind === "issue-viewer") result.bootstrap!.issue.conversationUserId = "viewer-b";
  if (kind === "missing-bootstrap") delete (result as Partial<ChatOpenResponse>).bootstrap;
  expect(seedAgentChatOpen(client, result, scope)).toBe(false);
  expect(client.getQueryCache().getAll()).toHaveLength(0);
});
it("seeds an unsent draft as null, without making an issue or a navigation row", () => {
  const result = { ...response(), bootstrap: null };
  expect(seedAgentChatOpen(client, result, scope)).toBe(true);
  expect(client.getQueryData(queryKeys.agentChats.detail("company-a", "viewer-a", "agent-a"))).toBeNull();
  expect(client.getQueryData(queryKeys.agentChats.list("company-a", "viewer-a"))).toBeUndefined();
  expect(client.getQueryCache().getAll().some(q => q.queryKey[0] === "issues")).toBe(false);
});
it("preserves newer selected rows, invalidations, and an existing navigation list", () => {
  const result = response();
  const detail = queryKeys.agentChats.detail("company-a", "viewer-a", "agent-a");
  const list = queryKeys.agentChats.list("company-a", "viewer-a");
  client.setQueryData(detail, { id: "newer" }, { updatedAt: 200 });
  client.setQueryData(list, [{ id: "another" }], { updatedAt: 50 });
  const selected = chatOpenAgentKey("company-a", "agent-a");
  client.setQueryData(selected, { name: "Invalidated selection" }, { updatedAt: 50 });
  void client.invalidateQueries({ queryKey: selected, refetchType: "none" });
  seedAgentChatOpen(client, result, scope);
  expect(client.getQueryData(selected)).toEqual({ name: "Invalidated selection" });
  expect(client.getQueryData(detail)).toEqual({ id: "newer" });
  expect(client.getQueryData<unknown[]>(list)).toHaveLength(2);
  expect(client.getQueryState(list)?.dataUpdatedAt).toBe(50);
});

async function mount() {
  let current: ChatOpenResponse | null = null;
  function Probe() { current = useAgentChatOpen("company-a", "helper", true); return <div>{current?.agent.name ?? "legacy path"}</div>; }
  container = document.createElement("div"); document.body.appendChild(container); root = createRoot(container);
  await act(async () => root!.render(<QueryClientProvider client={client}><Probe /></QueryClientProvider>));
  return () => current;
}
it("starts without a session, then seeds before publishing the accepted response", async () => {
  const get = vi.spyOn(api, "get").mockResolvedValue(response());
  const current = await mount();
  expect(get).toHaveBeenCalledWith("/companies/company-a/chats/helper/open", expect.objectContaining({ signal: expect.any(AbortSignal), cache: "no-store" }));
  expect(current()).toBeNull();
  expect(client.getQueryData(chatOpenAgentKey("company-a", "agent-a"))).toBeUndefined();
  await act(async () => { client.setQueryData(queryKeys.auth.session, { user: { id: "viewer-a" } }); });
  expect(current()?.agent.name).toBe("Helper");
  expect(hasFreshIssueChatFirstFrame(client, ["chat-a"])).toBe(true);
});
it.each([404, 501, 500])("keeps the legacy path immediately on HTTP %s without retrying", async status => {
  const get = vi.spyOn(api, "get").mockRejectedValue({ status });
  client.setQueryData(queryKeys.auth.session, { user: { id: "viewer-a" } });
  const current = await mount();
  expect(current()).toBeNull(); expect(container!.textContent).toBe("legacy path");
  expect(get).toHaveBeenCalledTimes(1);
  expect(client.getQueryData(chatOpenAgentKey("company-a", "agent-a"))).toBeUndefined();
});
it("never resurrects a mismatched response on a later account switch", async () => {
  vi.spyOn(api, "get").mockResolvedValue({ ...response(), viewerUserId: "viewer-b" });
  client.setQueryData(queryKeys.auth.session, { user: { id: "viewer-a" } });
  const current = await mount();
  await act(async () => { client.setQueryData(queryKeys.auth.session, { user: { id: "viewer-b" } }); });
  expect(current()).toBeNull();
  expect(client.getQueryData(chatOpenAgentKey("company-a", "agent-a"))).toBeUndefined();
});
it("aborts an in-flight read on account change and cannot seed its late answer", async () => {
  let answer!: (value: ChatOpenResponse) => void;
  const get = vi.spyOn(api, "get").mockImplementation(() => new Promise(resolve => { answer = resolve; }));
  client.setQueryData(queryKeys.auth.session, { user: { id: "viewer-a" } });
  const current = await mount();
  await act(async () => { client.setQueryData(queryKeys.auth.session, { user: { id: "viewer-b" } }); });
  expect(get.mock.calls[0][1]?.signal?.aborted).toBe(true);
  await act(async () => { answer(response()); });
  expect(current()).toBeNull();
  expect(client.getQueryData(chatOpenAgentKey("company-a", "agent-a"))).toBeUndefined();
});
