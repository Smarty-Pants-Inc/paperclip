// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "@/context/ThemeContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { TaskChatThread } from "./TaskChatThread";
import type { TranscriptEntry } from "@/adapters/types";
import fixture from "./task-chat/fixtures/short-created-task.json";

const state = vi.hoisted(() => ({ native: [] as unknown[], log: [] as unknown[], cut: false, status: "succeeded", nativeFailed: false, complete: true }));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null, isError: false }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("@/lib/router", () => ({
  useLocation: () => ({ pathname: "/tasks/fixture", hash: "", search: "", key: "fixture", state: null }),
  Link: ({ to, children, ...props }: React.PropsWithChildren<{ to: string }>) => <a href={to} {...props}>{children}</a>,
}));
vi.mock("./coordinator/CoordinatorChatTaskHandoffs", async importOriginal => ({
  ...await importOriginal<typeof import("./coordinator/CoordinatorChatTaskHandoffs")>(),
  useCoordinatorChatTaskHandoffs: () => ({ handoffs: [fixture.handoff], enabled: false, isSuccess: true, isPending: false }),
}));
vi.mock("./transcript/useNativeRunTranscripts", () => ({ useNativeRunTranscripts: () => ({
  transcriptByRun: new Map([["short-run", state.native]]), activityLabelByRun: new Map(), errorsByRun: new Map(state.nativeFailed ? [["short-run", { message: "HTTP 503" }]] : []),
  catchingUpRunIds: new Set(), isInitialHydrating: false, hydratedRunIds: new Set(["short-run"]),
  terminalHydratedRunIds: new Set(state.status === "succeeded" && state.complete ? ["short-run"] : []), retry() {},
}) }));
vi.mock("./transcript/useLiveRunTranscripts", () => ({ useLiveRunTranscripts: () => ({
  transcriptByRun: new Map([["short-run", state.log]]), errorsByRun: new Map(), catchingUpRunIds: new Set(),
  incompleteRunIds: new Set(), isInitialHydrating: false, hydratedRunIds: new Set(["short-run"]),
  truncatedRunIds: new Set(state.cut ? ["short-run"] : []), retry() {},
}) }));

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

// Keep reason: a single short run must retain one identity and the model's tool/card/prose order through save/reload.
describe("short created-task run", () => {
  let host: HTMLDivElement | undefined;
  let root: ReturnType<typeof createRoot> | undefined;
  let client: QueryClient | undefined;
  afterEach(async () => { await act(async () => root?.unmount()); client?.clear(); host?.remove(); root = undefined; host = undefined; client = undefined; });
  const question = { id: "request", companyId: "company", issueId: "chat", authorType: "user" as const,
    authorUserId: "viewer", authorAgentId: null, body: "Create one task, then run sleep 20 and say DONE.",
    presentation: null, metadata: null, createdAt: new Date(fixture.createdAt), updatedAt: new Date(fixture.createdAt),
    consumedByRunId: fixture.runId };
  const reply = { ...question, id: "saved-answer", body: fixture.answer, authorType: "agent" as const,
    authorUserId: null, authorAgentId: "agent", runId: fixture.runId, createdByRunId: fixture.runId,
    clientRequestId: `native-final:${fixture.runId}:answer:request`, createdAt: new Date(fixture.finishedAt), updatedAt: new Date(fixture.finishedAt) };
  async function paint(saved: boolean) {
    if (!host) { host = document.createElement("div"); document.body.append(host); root = createRoot(host); }
    client ??= new QueryClient({ defaultOptions: { queries: { retry: false } } });
    await act(async () => root!.render(<QueryClientProvider client={client!}><ThemeProvider><TooltipProvider>
      <TaskChatThread issueId="chat" currentUserId="viewer" conversationMode compactHistory comments={saved ? [question, reply] : [question]}
        linkedRuns={[{ runId: fixture.runId, runtimeMode: "native", adapterType: "paperclip_runner", status: state.status,
          agentId: "agent", agentName: "Assistant", createdAt: fixture.createdAt, startedAt: fixture.createdAt,
          finishedAt: state.status === "succeeded" ? fixture.finishedAt : null, logBytes: 50_000,
          resultJson: saved ? { continuousReplies: { answer: { commentId: reply.id, questionCommentIds: [question.id] } } } : null }]}
        onAdd={async () => {}} />
    </TooltipProvider></ThemeProvider></QueryClientProvider>));
    await vi.waitFor(() => expect(host!.querySelector('[data-testid="task-chat-thread"] > [aria-busy="false"]')).not.toBeNull());
    await act(async () => {});
  }
  async function reload() { await act(async () => root!.unmount()); root = createRoot(host!); client!.clear(); }
  function order() {
    const nodes = [...host!.querySelectorAll('[data-testid="task-chat-activity-phase-toggle"], .coordinator-created-task, [data-testid="task-chat-phase-interstitial"]')];
    const labels = nodes.map(node => node.matches('.coordinator-created-task') ? "card" : node.matches('[data-testid="task-chat-phase-interstitial"]') ? "prose" : "tools");
    expect(labels).toEqual(["tools", "card", "tools", "prose", "tools"]);
  }
  it.each((["native", "log"] as const).flatMap(source => ["identity", "chronology"].map(check => ({ source, check }))))("keeps $check on $source through save and reload", async ({ source, check }) => {
    state.native = source === "native" ? fixture.entries : [];
    state.log = source === "log" ? fixture.entries : [];
    state.cut = false; state.status = "succeeded"; state.nativeFailed = false; state.complete = true;
    for (const saved of [false, true]) {
      await paint(saved);
      if (check === "identity") expect(host!.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
      else order();
      await reload(); await paint(saved);
      if (check === "identity") expect(host!.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
      else order();
    }
  });
  it("does not label complete native output as cut because the log formats equivalent tool results differently", async () => {
    state.native = fixture.entries;
    state.log = fixture.entries.map(entry => entry.kind === "tool_result" && entry.toolUseId === "sleep" ? { ...entry, content: "{\"exit_code\":0}" } : entry) as TranscriptEntry[];
    state.cut = true; state.status = "succeeded"; state.nativeFailed = false; state.complete = true;
    await paint(true);
    expect(host!.textContent).not.toContain("Earlier output from this run isn't shown");
    order();
    await reload(); await paint(true);
    expect(host!.textContent).not.toContain("Earlier output from this run isn't shown");
    order();
  });
  it.each(["newer log", "missing native result", "failed native read", "pending terminal read"])(
    "retains the cut-log notice and output when native cannot cover it: %s", async shape => {
      state.native = shape === "missing native result" ? fixture.entries.filter(entry => entry.eventSeq !== 9) : fixture.entries;
      state.log = fixture.entries.map(entry => entry.kind === "tool_result" && entry.toolUseId === "sleep"
        ? { ...entry, content: "{\"exit_code\":0}", ...(shape === "newer log" ? { contentVersion: { at: "2026-11-30T13:32:09.000Z", completed: true } } : {}) } : entry);
      state.cut = true; state.status = "succeeded"; state.nativeFailed = shape === "failed native read";
      state.complete = shape !== "pending terminal read";
      for (const reloaded of [false, true]) {
        if (reloaded) await reload();
        await paint(true);
        expect(host!.textContent).toContain("Earlier output from this run isn't shown");
        expect(host!.textContent).toContain(fixture.answer);
        expect(host!.querySelectorAll('[data-testid="task-chat-agent-identity"]')).toHaveLength(1);
        order();
      }
    },
  );
});
