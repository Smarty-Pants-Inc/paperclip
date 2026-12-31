// @vitest-environment jsdom

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { queryKeys } from "@/lib/queryKeys";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MobileBottomNav } from "./MobileBottomNav";

const flags = vi.hoisted(() => ({ agentChat: false, coordinator: true }));

vi.mock("../context/CompanyContext", () => ({
  useCompany: () => ({ selectedCompanyId: "company-1", selectedCompany: { issuePrefix: "PAP" } }),
}));

vi.mock("../context/DialogContext", () => ({
  useDialogActions: () => ({ openNewIssue: vi.fn() }),
}));

vi.mock("@/hooks/useAgentChatEnabled", () => ({
  useAgentChatEnabled: () => ({ enabled: flags.agentChat }),
}));

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: flags.coordinator }),
}));

vi.mock("@/hooks/useCombinedInboxTasksEnabled", () => ({
  useCombinedInboxTasksEnabled: () => ({ enabled: false }),
}));

vi.mock("@/hooks/useCompanyHomePath", () => ({
  useCompanyHomePath: () => ({ path: "/dashboard" }),
}));

vi.mock("@/hooks/useResponsibilitiesEnabled", () => ({
  useResponsibilitiesEnabled: () => ({ enabled: false }),
}));

vi.mock("../hooks/useInboxBadge", () => ({
  useInboxBadge: () => ({ inbox: 96 }),
}));

vi.mock("@/hooks/useCoordinatorAttentionCount", () => ({
  useCoordinatorAttentionCount: () => 96,
}));

describe("MobileBottomNav (coordinator: chats open from the agents section)", () => {
  let container: HTMLDivElement;
  let root: Root | null = null;
  let client: QueryClient;

  beforeEach(() => {
    client = new QueryClient();
    flags.agentChat = false;
    flags.coordinator = true;
    container = document.createElement("div");
    document.body.appendChild(container);
  });

  afterEach(() => {
    flushSync(() => root?.unmount());
    root = null;
    client.clear();
    container.remove();
  });

  function renderNav() {
    root = createRoot(container);
    flushSync(() => {
      root!.render(
        <QueryClientProvider client={client}>
          <MemoryRouter initialEntries={["/PAP/issues"]}>
            <MobileBottomNav visible />
          </MemoryRouter>
        </QueryClientProvider>,
      );
    });
  }

  it("has no Chat tab in the coordinator workspace, whatever the unread count", () => {
    client.setQueryData(queryKeys.auth.session, { user: { id: "viewer" } });
    client.setQueryData(queryKeys.agentChats.list("company-1", "viewer"), [{ isUnreadForMe: true, unreadMessageCount: 2 }]);
    renderNav();
    expect(container.querySelector('a[href$="/chats"]')).toBeNull();
    expect(container.textContent).not.toContain("Chat");
    expect(container.querySelector('a[href$="/issues"]')).not.toBeNull();
  });

  it("keeps the Chat tab in the classic workspace", () => {
    flags.coordinator = false;
    flags.agentChat = true;
    renderNav();
    expect(container.querySelector('a[href$="/chats"]')).not.toBeNull();
  });
});
