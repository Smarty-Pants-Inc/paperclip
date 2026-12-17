// @vitest-environment jsdom

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Agent } from "@paperclipai/shared";
import { PrimaryAgentPresentationProvider } from "@/components/primary-agent/PrimaryAgentPresentation";
import { SidebarPrimaryAgents } from "./SidebarPrimaryAgents";

vi.mock("@/context/SidebarContext", () => ({
  useSidebar: () => ({ isMobile: false, setSidebarOpen: vi.fn(), toggleSidebar: vi.fn(), sidebarOpen: true }),
}));
vi.mock("@/context/CompanyContext", () => ({
  useCompany: () => ({ selectedCompanyId: "company-1", selectedCompany: { id: "company-1", issuePrefix: "PAP" } }),
}));
vi.mock("@/api/primaryAgent", () => ({ primaryAgentApi: { listOthers: async () => [] } }));

const own = { id: "agent-own", companyId: "company-1", name: "My main agent", urlKey: "my-main-agent", status: "idle", appearance: null } as unknown as Agent;

/** With Chat gone from the sidebar, an unread chat is marked on the person's own row in the agents section. */
describe("agents section: unread chat mark", () => {
  let container: HTMLDivElement; let root: Root; let client: QueryClient;
  beforeEach(() => { client = new QueryClient(); container = document.createElement("div"); document.body.appendChild(container); });
  afterEach(() => { flushSync(() => root?.unmount()); client.clear(); container.remove(); });

  function render(unread: string[]) {
    root = createRoot(container);
    flushSync(() => root.render(
      <QueryClientProvider client={client}><MemoryRouter>
        <PrimaryAgentPresentationProvider value={{ companyId: "company-1", primaryAgentId: own.id, primaryAgent: own, onChange: () => {} }}>
          <SidebarPrimaryAgents companyId="company-1" userId="user-1" agents={[own]} unreadAgentIds={new Set(unread)} />
        </PrimaryAgentPresentationProvider>
      </MemoryRouter></QueryClientProvider>,
    ));
  }

  it("shows a labelled unread mark on the own row when that chat is unread", () => {
    render([own.id]);
    const mark = container.querySelector('[aria-label="1 unread chats"]');
    expect(mark?.textContent).toBe("1");
    expect(container.querySelector('a[href$="/chats/my-main-agent"]')?.contains(mark!)).toBe(true);
  });

  it("shows no mark when nothing is unread", () => {
    render([]);
    expect(container.querySelector('[aria-label$="unread chats"]')).toBeNull();
    expect(container.textContent).toContain("My main agent");
  });
});
