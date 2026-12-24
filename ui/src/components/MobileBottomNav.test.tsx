// @vitest-environment jsdom

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { queryKeys } from "@/lib/queryKeys";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MobileBottomNav } from "./MobileBottomNav";
import { CoordinatorOpenSidebarButton } from "./coordinator/OpenSidebarButton";

vi.hoisted(() => localStorage.setItem("paperclip.legacy-ui", "false"));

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

describe("MobileBottomNav", () => {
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
            {flags.coordinator && <CoordinatorOpenSidebarButton companyId="company-1" onClick={() => {}} />}
            <MobileBottomNav visible />
          </MemoryRouter>
        </QueryClientProvider>,
      );
    });
  }

  function unreadControl() {
    const chat = container.querySelector('a[href$="/chats"]');
    if (flags.coordinator) {
      expect(chat).toBeNull();
      return container.querySelector('button[aria-label^="Open sidebar"]')!;
    }
    return chat!;
  }

  it.each(["coordinator", "classic"])("tracks cached unread conversations in %s navigation", async (workspace) => {
    flags.coordinator = workspace === "coordinator";
    flags.agentChat = !flags.coordinator;
    const key = queryKeys.agentChats.list("company-1", "viewer");
    client.setQueryData(queryKeys.auth.session, { user: { id: "viewer" } });
    client.setQueryData(key, [
      { isUnreadForMe: true, unreadMessageCount: 4 },
      { isUnreadForMe: false, unreadMessageCount: 0 },
    ]);
    renderNav();

    const control = unreadControl();
    const badge = () => control.querySelector(flags.coordinator ? '[data-slot="sidebar-unread-badge"]' : '[data-slot="mobile-nav-badge"]');
    expect(badge()?.textContent).toBe("1");
    client.setQueryData(key, Array.from({ length: 103 }, () => ({ isUnreadForMe: true })));
    await vi.waitFor(() => expect(badge()?.textContent).toBe("99+"));
    expect(control.getAttribute("aria-label")).toBe(flags.coordinator ? "Open sidebar, 103 unread chats" : "Chat, 103 unread conversations");
    client.setQueryData(key, []);
    await vi.waitFor(() => expect(badge()).toBeNull());
    expect(control.getAttribute("aria-label")).toBe(flags.coordinator ? "Open sidebar" : null);
  });

  it("leaves fetching to the existing navigation when the chat list is missing or stale", async () => {
    const fetch = vi.spyOn(globalThis, "fetch");
    try {
      client.setQueryData(queryKeys.auth.session, { user: { id: "viewer" } });
      renderNav();
      await client.invalidateQueries({ queryKey: queryKeys.agentChats.list("company-1", "viewer") });
      expect(fetch).not.toHaveBeenCalled();
    } finally {
      fetch.mockRestore();
    }
  });

  it.each(["coordinator", "classic"])("counts a large chat list in one pass in %s navigation", (workspace) => {
    flags.coordinator = workspace === "coordinator";
    flags.agentChat = !flags.coordinator;
    const size = 1_000;
    let reads = 0;
    const chats = Array.from({ length: size }, (_, index) => ({
      get isUnreadForMe() {
        if (++reads > size) throw new Error("Unread count exceeded one read per conversation");
        return index % 2 === 0;
      },
    }));
    client.setQueryData(queryKeys.auth.session, { user: { id: "viewer" } });
    client.setQueryData(queryKeys.agentChats.list("company-1", "viewer"), chats);

    renderNav();

    expect(unreadControl().getAttribute("aria-label")).toBe(flags.coordinator ? "Open sidebar, 500 unread chats" : "Chat, 500 unread conversations");
    expect(reads).toBeLessThanOrEqual(size);
  });

  it("anchors the unread badge to the top-right edge so two-digit counts expand outward without covering the icon center", () => {
    renderNav();

    const badge = container.querySelector('[data-slot="mobile-nav-badge"]');
    expect(badge).not.toBeNull();
    expect(badge?.textContent).toBe("96");
    expect(badge?.className).toContain("left-full");
    expect(badge?.className).not.toContain("-right-2");
  });
});
