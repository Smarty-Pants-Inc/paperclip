// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { TaskChatThread } from "./TaskChatThread";

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null, isError: false }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("@/lib/router", () => ({ useLocation: () => ({ pathname: "/chats/worker", hash: "", search: "", key: "test", state: null }),
  Link: ({ children }: React.PropsWithChildren) => <a>{children}</a> }));
vi.mock("./transcript/useNativeRunTranscripts", () => ({ useNativeRunTranscripts: () => ({
  transcriptByRun: new Map(), activityLabelByRun: new Map(), errorsByRun: new Map(), catchingUpRunIds: new Set(), isInitialHydrating: false,
  hydratedRunIds: new Set(["run-A", "run-B", "run-C"]), terminalHydratedRunIds: new Set(["run-A", "run-B", "run-C"]), retry() {},
}) }));

// A queue read and a read of the replies can arrive separately. Inspect the actual message rows at each read.
it.each(["BAC", "CBA", "ABC"])("keeps the chosen queue order %s until all replies are visible", async order => {
  const host = document.createElement("div");
  document.body.append(host);
  const root = createRoot(host);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const time = (n: number) => new Date(Date.UTC(2026, 0, 1, 0, n));
  const comments = [..."ABC"].map((id, index) => ({ id, companyId: "company", issueId: "chat", authorType: "user" as const,
    authorUserId: "viewer", authorAgentId: null, body: `Question ${id}`, presentation: null, metadata: null,
    createdAt: time(index), updatedAt: time(index) }));
  const replies = [...order].map((id, index) => ({ runId: `run-${id}`, runtimeMode: "native" as const, adapterType: "paperclip_runner",
    status: "succeeded", agentId: "worker", agentName: "Assistant", createdAt: time(index + 4).toISOString(),
    startedAt: time(index + 4).toISOString(), finishedAt: time(index + 5).toISOString(), firstTurnCommentIds: [id], wakeCommentIds: [id] }));
  async function paint(queue: string, known: string, expected = order) {
    await act(async () => root.render(<QueryClientProvider client={client}><ThemeProvider><TooltipProvider>
      <TaskChatThread issueId="chat" currentUserId="viewer" conversationMode compactHistory comments={comments}
        linkedRuns={replies.filter(row => known.includes(row.firstTurnCommentIds[0]!))} onAdd={async () => {}}
        serverQueueOrder={[...queue]} waitingInLogCommentIds={new Set(queue)} />
    </TooltipProvider></ThemeProvider></QueryClientProvider>));
    expect(host.textContent?.match(/Question [ABC]/g), `queue: ${queue}, replies: ${known}`).toEqual([...expected].map(id => `Question ${id}`));
  }
  try {
    await paint("ABC", "", "ABC");
    await paint(order, "");
    await paint("", "");
    await paint("", "BC");
    await paint("", "A");
    await paint(order.slice(1), order.slice(-1));
    await paint("", "ABC");
  } finally { await act(async () => root.unmount()); client.clear(); host.remove(); }
});
