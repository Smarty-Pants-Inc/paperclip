// @vitest-environment jsdom
import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ConversationTaskHandoff } from "@paperclipai/shared";
import { describe, expect, it, vi } from "vitest";
import { pendingSuggestedTasksInteraction } from "@/fixtures/issueThreadInteractionFixtures";
import { CoordinatorChatTaskHandoff } from "./CoordinatorChatTaskHandoffs";
import { CoordinatorConversationTasksPanel } from "./CoordinatorConversationTasksPanel";
import { CoordinatorTaskCommitment } from "./CoordinatorTaskCommitment";

vi.mock("@/lib/router", () => ({
  Link: ({ to, children, ...props }: { to: string; children: ReactNode }) => <a href={to} {...props}>{children}</a>,
}));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: true, loaded: true, userId: "viewer" }),
}));
vi.mock("@/api/issues", () => ({ issuesApi: { summaries: vi.fn(async () => []) } }));

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

describe("Created task card spacing", () => {
  it("compacts both chat creation paths but leaves the Tasks list at stock spacing", async () => {
    const host = document.createElement("div"); document.body.append(host);
    const root = createRoot(host);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    const handoff: ConversationTaskHandoff = {
      id: "handoff", issueId: "created-task", identifier: null, title: "Created task", status: "todo",
      createdAt: "2026-10-26T12:00:00Z", sourceRunId: "run", suggestionInteractionId: null,
    };
    client.setQueryData(["issues", "chat-handoffs", "conversation", "viewer"], {
      pages: [{ items: [handoff], nextCursor: null }], pageParams: [null],
    });
    const interaction = {
      ...pendingSuggestedTasksInteraction, status: "accepted" as const,
      result: { version: 1 as const, createdTasks: [{ clientKey: "created", issueId: handoff.issueId, title: handoff.title }] },
    };
    try {
      await act(() => root.render(<QueryClientProvider client={client}>
        <div data-testid="chat-handoff"><CoordinatorChatTaskHandoff handoff={handoff} /></div>
        <div data-testid="chat-suggestion"><CoordinatorTaskCommitment interaction={interaction}>{null}</CoordinatorTaskCommitment></div>
        <CoordinatorConversationTasksPanel conversationIssueId="conversation" />
      </QueryClientProvider>));
      const chatLink = host.querySelector('[data-testid="chat-handoff"] a');
      const suggestionLink = host.querySelector('[data-testid="chat-suggestion"] a');
      const panelLink = host.querySelector('[aria-label="Tasks from this conversation"] a');
      for (const link of [chatLink, suggestionLink, panelLink]) {
        expect(link?.getAttribute("href")).toBe("/issues/created-task");
        expect(link?.classList.contains("coordinator-created-task")).toBe(true);
      }
      expect(chatLink?.classList.contains("coordinator-created-task-compact")).toBe(true);
      expect(suggestionLink?.classList.contains("coordinator-created-task-compact")).toBe(true);
      expect(panelLink?.classList.contains("coordinator-created-task-compact")).toBe(false);
    } finally {
      await act(() => root.unmount()); host.remove(); client.clear(); vi.restoreAllMocks();
    }
  });
});
