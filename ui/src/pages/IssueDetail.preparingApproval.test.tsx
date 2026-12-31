// @vitest-environment jsdom
import { act, forwardRef, useImperativeHandle, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Agent, Issue, IssueThreadInteraction } from "@paperclipai/shared";
import { BreadcrumbProvider } from "../context/BreadcrumbContext";
import { PanelProvider } from "../context/PanelContext";
import { ThemeProvider } from "../context/ThemeContext";
import { ToastProvider } from "../context/ToastContext";
import { DialogProvider } from "../context/DialogContext";
import { TooltipProvider } from "@/components/ui/tooltip";
import { pendingSecretProposalInteraction } from "../fixtures/issueThreadInteractionFixtures";
import { IssueDetail } from "./IssueDetail";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

// Seen on a deployment: the server stopped blocking a Confirm secret binding
// card 17 s before the task page did. The page's only re-read was a terminal
// run-status live event; when that refresh is missed, a preparing card must
// still recover by reading again.

const COMPANY_ID = "company-1";
const AGENT: Agent = {
  id: "agent-a2",
  companyId: COMPANY_ID,
  name: "A2",
  urlKey: "a2",
  role: "engineer",
  title: "Engineer",
  icon: null,
  status: "idle",
  reportsTo: null,
  capabilities: null,
  adapterType: "claude_local",
  adapterConfig: {},
  runtimeConfig: {},
  budgetMonthlyCents: 0,
  spentMonthlyCents: 0,
  pauseReason: null,
  pausedAt: null,
  permissions: { canCreateAgents: false },
  lastHeartbeatAt: null,
  metadata: null,
  createdAt: new Date("2026-12-11T09:40:00Z"),
  updatedAt: new Date("2026-12-11T09:40:00Z"),
};

const ISSUE: Issue = {
  id: "11111111-1111-4111-8111-111111111111",
  companyId: COMPANY_ID,
  projectId: null,
  projectWorkspaceId: null,
  goalId: null,
  parentId: null,
  title: "Bind a secret alias",
  description: null,
  status: "in_progress",
  priority: "medium",
  reviewPolicy: null,
  assigneeAgentId: AGENT.id,
  assigneeUserId: null,
  responsibleUserId: null,
  checkoutRunId: null,
  executionRunId: null,
  executionAgentNameKey: null,
  executionLockedAt: null,
  createdByAgentId: null,
  createdByUserId: "user-1",
  issueNumber: 498,
  identifier: "PAP-498",
  originKind: "manual",
  originId: null,
  originRunId: null,
  requestDepth: 0,
  billingCode: null,
  assigneeAdapterOverrides: null,
  executionPolicy: null,
  executionState: null,
  executionWorkspaceId: null,
  executionWorkspacePreference: null,
  executionWorkspaceSettings: null,
  startedAt: null,
  completedAt: null,
  cancelledAt: null,
  hiddenAt: null,
  project: null,
  goal: null,
  currentExecutionWorkspace: null,
  workProducts: [],
  mentionedProjects: [],
  myLastTouchAt: null,
  lastExternalCommentAt: null,
  lastActivityAt: null,
  isUnreadForMe: false,
  workMode: "standard",
  createdAt: new Date("2026-12-11T09:42:22Z"),
  updatedAt: new Date("2026-12-11T09:42:22Z"),
};

const CARD = {
  ...pendingSecretProposalInteraction,
  companyId: COMPANY_ID,
  issueId: ISSUE.id,
  sourceRunId: "run-source",
} as IssueThreadInteraction;

const testState = vi.hoisted(() => ({
  // Flipped when the server's workspace_finalize ends; no live event follows.
  serverReady: false,
  interactionReads: 0,
}));

const stableMocks = vi.hoisted(() => {
  const selectedCompany = { id: "company-1", name: "Paperclip", issuePrefix: "PAP" };
  return {
    companyContext: {
      selectedCompanyId: selectedCompany.id,
      selectedCompany,
      companies: [selectedCompany],
      setSelectedCompanyId: () => undefined,
    },
    pluginSlots: { slots: [] },
    pluginLaunchers: { launchers: [] },
  };
});

vi.mock("../components/MarkdownEditor", () => {
  const MarkdownEditor = forwardRef(function MockMarkdownEditor(
    { value, onChange }: { value: string; onChange: (value: string) => void },
    ref: React.ForwardedRef<{ focus: () => void }>,
  ) {
    useImperativeHandle(ref, () => ({ focus: () => {} }));
    return <textarea value={value} onChange={(event) => onChange(event.target.value)} />;
  });
  return { MarkdownEditor };
});

vi.mock("../context/SidebarContext", () => ({
  useSidebar: () => ({ isMobile: false, sidebarOpen: false, setSidebarOpen: () => undefined, toggleSidebar: () => undefined }),
}));

vi.mock("../context/CompanyContext", () => ({
  useCompany: () => stableMocks.companyContext,
  useOptionalCompany: () => stableMocks.companyContext,
}));

// No LiveUpdatesProvider is mounted, so no live event ever reaches the page:
// this is the dropped terminal run-status event.
vi.mock("../context/LiveUpdatesProvider", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../context/LiveUpdatesProvider")>();
  return {
    ...actual,
    useTaskRunLiveUpdates: () => ({ subscribe: () => () => undefined }),
    useTranscriptLiveStream: () => ({ events: [], connected: false }),
  };
});

vi.mock("../context/DesignSandboxContext", () => ({ useDesignSandbox: () => false }));
vi.mock("../hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("../hooks/useClassicTaskInterfaceEnabled", () => ({ useClassicTaskInterfaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true, userId: "user-1" }),
}));
vi.mock("@/plugins/slots", () => ({
  usePluginSlots: () => stableMocks.pluginSlots,
  PluginSlotOutlet: () => null,
  PluginSlotMount: () => null,
}));
vi.mock("@/plugins/launchers", () => ({
  usePluginLaunchers: () => stableMocks.pluginLaunchers,
  PluginLauncherOutlet: () => null,
}));
vi.mock("../components/task-side-panel", () => ({ TaskSidePanel: () => null }));
vi.mock("@/lib/router", async () => {
  const actual = await vi.importActual<typeof import("react-router-dom")>("react-router-dom");
  return {
    ...actual,
    Link: ({ to, children, ...props }: { to: string; children: ReactNode } & React.ComponentProps<"a">) => (
      <a href={to} {...props}>{children}</a>
    ),
  };
});

function installMockFetch() {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = vi.fn(async (input: RequestInfo | URL) => {
    const rawUrl = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const pathname = new URL(rawUrl, "http://localhost").pathname;
    const json = (data: unknown, status = 200) =>
      new Response(JSON.stringify(data), { status, headers: { "Content-Type": "application/json" } });

    if (/^\/api\/issues\/[^/]+\/interactions$/.test(pathname)) {
      testState.interactionReads += 1;
      return json([testState.serverReady ? CARD : { ...CARD, acceptanceBlocker: "workspace_sync_pending" }]);
    }
    if (pathname === "/api/auth/get-session") {
      return json({ session: { id: "session-1", userId: "user-1" }, user: { id: "user-1", email: "riley@example.com", name: "Riley Board", image: null }, sentryDsn: null });
    }
    if (pathname === "/api/instance/settings/experimental") return json({ enableStreamlinedUi: true, enableAgentChat: true });
    if (pathname === "/api/workspace-preferences/me") return json({ userId: "user-1", coordinatorWorkspaceEnabled: false, updatedAt: null });
    if (pathname === "/api/cli-auth/me") {
      return json({ source: "local_implicit", isInstanceAdmin: true, companyIds: [COMPANY_ID], memberships: [] });
    }
    if (pathname === `/api/companies/${COMPANY_ID}/agents`) return json([AGENT]);
    if (pathname === `/api/companies/${COMPANY_ID}/access/user-directory`) {
      return json({ users: [{ principalId: "user-1", status: "active", user: { name: "Riley Board" } }] });
    }
    if (/^\/api\/issues\/[^/]+$/.test(pathname)) return json(ISSUE);
    if (/^\/api\/issues\/[^/]+\/recent-comments$/.test(pathname)) return json({ comments: [], hasMore: false, latestCommentId: null });
    if (/^\/api\/issues\/[^/]+\/queued-comments$/.test(pathname)) return json({ queues: [], items: [], revision: "rev-1" });
    if (/^\/api\/issues\/[^/]+\/tree-control\/state$/.test(pathname)) return json({ activePauseHold: null });
    if (/^\/api\/issues\/[^/]+\/documents\/plan$/.test(pathname)) return json({ error: "Not found" }, 404);
    if (/^\/api\/issues\/[^/]+\/(chat-handoffs|decision-receipts)$/.test(pathname)) return json({ items: [], nextCursor: null });
    if (/^\/api\/issues\/[^/]+\/(active-run|runner-goal|chat-binding)$/.test(pathname)) return json(null);
    if (/^\/api\/companies\/[^/]+\/email\/tasks\/[^/]+$/.test(pathname)) return json(null);
    return json([]);
  }) as typeof fetch;
  return () => {
    globalThis.fetch = originalFetch;
  };
}

describe("task page Confirm card readiness without a live event", () => {
  let container: HTMLDivElement;
  let root: Root;
  let client: QueryClient;
  let restoreFetch: () => void;

  beforeEach(() => {
    window.localStorage.clear();
    window.sessionStorage.clear();
    testState.serverReady = false;
    testState.interactionReads = 0;
    restoreFetch = installMockFetch();
    if (!globalThis.ResizeObserver) {
      globalThis.ResizeObserver = class ResizeObserver {
        observe() {}
        unobserve() {}
        disconnect() {}
      };
    }
    Object.defineProperty(HTMLElement.prototype, "scrollTo", { configurable: true, writable: true, value: () => undefined });
    Object.defineProperty(HTMLElement.prototype, "scrollIntoView", { configurable: true, writable: true, value: () => undefined });
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
    client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  });

  afterEach(async () => {
    await act(async () => root.unmount());
    client.clear();
    container.remove();
    restoreFetch();
  });

  async function wait(ms: number) {
    const steps = Math.ceil(ms / 50);
    for (let i = 0; i < steps; i++) {
      await act(async () => {
        await new Promise((resolve) => setTimeout(resolve, 50));
      });
    }
  }

  function approveButton() {
    return Array.from(container.querySelectorAll("button")).find((button) =>
      button.textContent?.includes("Approve & bind"),
    );
  }

  it("enables approval after the server clears the card, with the live event dropped", async () => {
    await act(async () => {
      root.render(
        <QueryClientProvider client={client}>
          <ThemeProvider>
            <ToastProvider>
              <DialogProvider>
                <PanelProvider>
                  <BreadcrumbProvider>
                    <MemoryRouter initialEntries={["/PAP/issues/PAP-498"]}>
                      <TooltipProvider>
                        <Routes>
                          <Route path="/:companyPrefix/issues/:issueId" element={<IssueDetail />} />
                        </Routes>
                      </TooltipProvider>
                    </MemoryRouter>
                  </BreadcrumbProvider>
                </PanelProvider>
              </DialogProvider>
            </ToastProvider>
          </ThemeProvider>
        </QueryClientProvider>,
      );
    });
    await wait(300);

    expect(container.textContent).toContain("Preparing approval");
    expect(approveButton()?.hasAttribute("disabled")).toBe(true);
    const readsWhilePreparing = testState.interactionReads;

    // workspace_finalize ends on the server. Nothing tells the page.
    testState.serverReady = true;
    await wait(2_600);

    expect(testState.interactionReads).toBeGreaterThan(readsWhilePreparing);
    expect(container.textContent).not.toContain("Preparing approval");
    expect(approveButton()?.hasAttribute("disabled")).toBe(false);
  }, 15_000);
});
