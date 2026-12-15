// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { describe, expect, it, vi } from "vitest";
import { TaskChatRunnerTurn } from "./TaskChatRunnerTurn";
import { TaskChatAnswerPlacementProvider, TaskChatAnswerSlot } from "./TaskChatAnswerPlacement";
import { ThemeProvider } from "@/context/ThemeContext";
import type { TaskChatItem } from "./task-chat-model";
import { isAmbientCompanyQueryKey } from "@/lib/live-invalidation-policy";
import { queryKeys } from "@/lib/queryKeys";
vi.mock("@/lib/router", () => ({
  Link: ({ to, children, ...props }: { to: string; children: React.ReactNode }) => <a href={to} {...props}>{children}</a>,
}));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: true, loaded: true, userId: "viewer" }),
}));
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
describe("TaskChatRunnerTurn task rows", () => {
  it("keeps created cards at their tool boundaries when saved prose moves to another question", async () => {
    const host = document.createElement("div"); document.body.append(host);
    const root = createRoot(host);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    window.matchMedia = vi.fn().mockReturnValue({ matches: false, addEventListener: vi.fn(), removeEventListener: vi.fn() });
    const call = (id: string): TaskChatItem => ({ id, kind: "tool", name: "create_task", status: "completed" });
    const card = (id: string): TaskChatItem => ({ id, kind: "task_handoff", handoff: {
      id, issueId: id, identifier: null, title: `Created ${id}`, status: "todo",
      createdAt: "2026-10-26T12:00:00Z", sourceRunId: "run", suggestionInteractionId: null,
    } });
    try {
      await act(() => root.render(<QueryClientProvider client={client}><ThemeProvider>
        <TaskChatAnswerPlacementProvider answers={[{ answerId: "answer", questionId: "question", transcriptPrefix: "answer:" }]}>
          <TaskChatAnswerSlot questionId="question" />
          <TaskChatRunnerTurn runId="run" agentName="Assistant" status="succeeded" startedAtMs={null}
            items={[call("one"), card("first"), call("two"), card("second"), call("three")]}
            finalResponse={{ id: "answer", kind: "message", author: "agent", text: "The tasks are ready.", channel: "final" }} />
        </TaskChatAnswerPlacementProvider>
      </ThemeProvider></QueryClientProvider>));
      const rows = [...host.querySelectorAll('[data-testid="task-chat-turn-timeline-row"]')];
      expect(rows.map(row => row.getAttribute("data-timeline-row-id")?.split(":")[0]))
        .toEqual(["one", "first", "two", "second", "three"]);
      const slot = host.querySelector('[data-saved-answer-slot="answer"]')!;
      expect(slot.querySelectorAll(".coordinator-created-task")).toHaveLength(0);
      expect(host.querySelectorAll(".coordinator-created-task")).toHaveLength(2);
      expect(rows[1].querySelector('a[href="/issues/first"]')?.textContent).toContain("Created first");
      expect(rows[3].querySelector('a[href="/issues/second"]')?.textContent).toContain("Created second");
      expect(slot.textContent).toContain("The tasks are ready.");
    } finally {
      await act(() => root.unmount()); host.remove(); client.clear(); vi.restoreAllMocks();
    }
  });
  it.each(["running", "succeeded"])("separates stock task cards from activity while %s", async status => {
    const host = document.createElement("div"); document.body.append(host);
    const root = createRoot(host);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    window.matchMedia = vi.fn().mockReturnValue({ matches: false, addEventListener: vi.fn(), removeEventListener: vi.fn() });
    const call = (id: string): TaskChatItem => ({ id, kind: "tool", name: "create_task", status: "completed" });
    const card = (id: string): TaskChatItem => ({ id, kind: "task_handoff", handoff: {
      id, issueId: id, identifier: null, title: `Created ${id}`, status: "todo",
      createdAt: "2026-10-26T12:00:00Z", sourceRunId: "run", suggestionInteractionId: null,
    } });
    try {
      await act(() => root.render(<QueryClientProvider client={client}><ThemeProvider>
        <TaskChatRunnerTurn runId="run" status={status} startedAtMs={null}
          items={[call("one"), card("first"), call("two"), card("second"), call("three")]} />
      </ThemeProvider></QueryClientProvider>));
      const rows = [...host.querySelectorAll('[data-testid="task-chat-turn-timeline-row"]')];
      expect(rows.map(row => row.getAttribute("data-timeline-row-id")?.split(":")[0]))
        .toEqual(["one", "first", "two", "second", "three"]);
      expect(host.querySelectorAll(".coordinator-created-task")).toHaveLength(2);
      expect(rows[1].querySelector('a[href="/issues/first"]')?.textContent).toContain("Created first");
      expect(rows[1].querySelector(".coordinator-task-commitment")?.getAttribute("data-phase")).toBe("created");
    } finally {
      await act(() => root.unmount()); host.remove(); client.clear(); vi.restoreAllMocks();
    }
  });
});

describe("subtask card refresh lane", () => {
  it("keeps an open task's subtask list on the fast lane, off the spaced company-wide lane", () => {
    // A second window must redraw a changed subtask's card promptly, not after the ambient spacing (fork #1943).
    expect(isAmbientCompanyQueryKey("company-1", queryKeys.issues.listByDescendantRoot("company-1", "task-1"))).toBe(false);
    expect(isAmbientCompanyQueryKey("company-1", queryKeys.issues.list("company-1"))).toBe(true);
  });
});
