// @vitest-environment jsdom

import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Issue } from "@paperclipai/shared";
import { TooltipProvider } from "@/components/ui/tooltip";
import { applyLiveEventFreeQueryDefaults } from "@/lib/live-reconcile";
import { queryKeys } from "@/lib/queryKeys";
import { buildMineRevealSources, mineRevealSourcesQueryKey } from "@/lib/inbox-mine-reveal-sources";
import { inboxMineContextKey } from "@/hooks/useInboxMineIssues";
import * as taskStatusPresentation from "@/lib/task-status-presentation";
import { Inbox } from "./Inbox";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const api = vi.hoisted(() => ({
  listCompact: vi.fn(),
  inboxMine: vi.fn(),
  approvals: vi.fn(),
  joinRequests: vi.fn(),
  agents: vi.fn(),
  projects: vi.fn(),
  directory: vi.fn(),
  labels: vi.fn(),
  dismissals: vi.fn(),
  experimentalSettings: vi.fn(),
  liveRuns: vi.fn(),
  getSession: vi.fn(),
}));

vi.mock("@/api/issues", () => ({
  issuesApi: {
    listCompact: api.listCompact,
    inboxMine: api.inboxMine,
    list: vi.fn(async () => []),
    listLabels: api.labels,
    archiveFromInbox: vi.fn(),
  },
}));
vi.mock("@/api/approvals", () => ({ approvalsApi: { list: api.approvals } }));
vi.mock("@/api/agents", () => ({ agentsApi: { list: api.agents } }));
vi.mock("@/api/projects", () => ({ projectsApi: { list: api.projects } }));
vi.mock("@/api/access", () => ({
  accessApi: {
    listUserDirectory: api.directory,
    listJoinRequests: api.joinRequests,
  },
}));
vi.mock("@/api/auth", () => ({
  authApi: {
    getSession: api.getSession,
  },
}));
vi.mock("@/hooks/useInboxBadge", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/hooks/useInboxBadge")>(),
  useInboxDismissals: () => ({
    dismissals: [],
    dismissedAtByKey: new Map(),
    dismiss: vi.fn(),
    isLoading: false,
    hasServerData: true,
    error: null,
  }),
}));
vi.mock("@/api/inboxDismissals", () => ({ inboxDismissalsApi: { list: api.dismissals } }));
vi.mock("@/api/instanceSettings", () => ({ instanceSettingsApi: { getExperimental: api.experimentalSettings } }));
vi.mock("@/api/heartbeats", () => ({ heartbeatsApi: { list: vi.fn(async () => []), liveRunsForCompany: api.liveRuns } }));
vi.mock("@/context/ToastContext", () => ({
  useToastActions: () => ({ pushToast: vi.fn() }),
  useOptionalToastActions: () => ({ pushToast: vi.fn() }),
}));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/usePreloadTaskChats", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/hooks/usePreloadTaskChats")>(),
  usePreloadTaskChats: () => {},
}));
vi.mock("@/context/CompanyContext", () => ({
  useCompany: () => ({
    selectedCompanyId: "company-1",
    selectedCompany: { id: "company-1", issuePrefix: "TST" },
    companies: [{ id: "company-1", issuePrefix: "TST" }],
  }),
}));
vi.mock("@/context/BreadcrumbContext", () => ({ useBreadcrumbs: () => ({ setBreadcrumbs: vi.fn() }) }));
vi.mock("@/context/DialogContext", () => ({ useDialogActions: () => ({ openNewIssue: () => {} }) }));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ userId: "user-1", loaded: true }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true }) }));
vi.mock("@/hooks/useWarmTaskDetailCode", () => ({ useWarmTaskDetailCode: () => {} }));
vi.mock("@/hooks/useUpdateIssueMutation", () => ({ useUpdateIssueMutation: () => ({ mutate: vi.fn() }) }));
vi.mock("@/hooks/useIssueRowDetails", () => ({ useIssueRowDetails: () => ({ enrichIssueRow: (issue: Issue) => issue }) }));
vi.mock("@/hooks/useSharedPolling", () => ({ useSharedPollingQuery: () => ({ enabled: false }), usePublishSharedQueryData: () => {} }));
vi.mock("@/components/QueryView", () => ({
  useQueryView: (query: { data?: unknown; error?: unknown; refetch: unknown }) => ({
    kind: query.error ? "error" : query.data ? "ready" : "loading",
    error: query.error,
    retry: query.refetch,
  }),
}));

function makeIssue(index: number, updatedAtIso?: string): Issue {
  const baseMs = Date.parse("2026-01-01T00:00:00Z") + index * 60_000;
  const updatedAt = new Date(updatedAtIso ?? new Date(baseMs).toISOString());
  return {
    id: `issue-${index}`,
    companyId: "company-1",
    identifier: `TST-${index + 1}`,
    title: `Task ${index + 1}`,
    status: "todo",
    priority: "medium",
    assigneeAgentId: null,
    assigneeUserId: "user-1",
    createdByAgentId: "agent-1",
    createdByUserId: null,
    projectId: null,
    parentId: null,
    createdAt: new Date("2026-01-01T00:00:00Z"),
    updatedAt,
    lastExternalCommentAt: null,
    myLastTouchAt: updatedAt,
  } as Issue;
}

const TOUCHED_ISSUES_KEY = [
  ...queryKeys.issues.listTouchedByMe("company-1"),
  "index",
  "with-routine-executions",
  "live-descendant-summary",
  100,
  "user-1",
  false,
] as const;

function seedCommonCaches(client: QueryClient, mineIssues: Issue[], touchedIssues: Issue[] = []) {
  client.setQueryData(queryKeys.auth.session, { user: { id: "user-1" }, session: { userId: "user-1" } });
  client.setQueryData(queryKeys.issues.listMineByMeIndex("company-1", "user-1"), mineIssues);
  client.setQueryData(inboxMineContextKey("company-1", "user-1"), {
    companyId: "company-1",
    userId: "user-1",
    issues: mineIssues,
    failureRuns: [],
    contextIssues: [],
  });
  client.setQueryData(
    mineRevealSourcesQueryKey("company-1", "user-1"),
    buildMineRevealSources({
      userId: "user-1",
      companyId: "company-1",
      approvals: [],
      joinRequests: [],
      dismissals: [],
      failedRunIds: [],
    }),
  );
  client.setQueryData(TOUCHED_ISSUES_KEY, touchedIssues);
  client.setQueryData([...queryKeys.heartbeats("company-1"), "inbox-failures", 200], []);
  client.setQueryData(queryKeys.approvals.list("company-1"), []);
  client.setQueryData(queryKeys.access.joinRequests("company-1"), []);
  client.setQueryData(queryKeys.access.companyUserDirectory("company-1"), { users: [] });
  client.setQueryData(queryKeys.agents.list("company-1"), []);
  client.setQueryData(queryKeys.projects.list("company-1", { includeArchived: true }), []);
  client.setQueryData(queryKeys.issues.labels("company-1"), []);
  client.setQueryData(queryKeys.inboxDismissals("company-1"), []);
  client.setQueryData(queryKeys.instance.experimentalSettings, {});
  client.setQueryData(queryKeys.liveRuns("company-1"), []);
}

// Fork copy of InboxSwitchPerf.test.tsx's single-pass mount budget. Upstream
// budgets two taskStatusIconProps calls per row; fork rows carry projected task
// status on every status surface, which costs three more calls per row.
const FORK_STATUS_CALLS_PER_ROW = 5;

describe("Inbox large-list mount budget (fork status surfaces)", () => {
  let client: QueryClient;
  let root: Root;
  let container: HTMLDivElement;

  beforeEach(() => {
    vi.clearAllMocks();
    localStorage.clear();
    vi.stubGlobal("IntersectionObserver", class { observe() {} disconnect() {} });
    vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} });
    api.listCompact.mockResolvedValue([]);
    api.inboxMine.mockResolvedValue({ companyId: "company-1", userId: "user-1", issues: [], failureRuns: [], contextIssues: [] });
    api.approvals.mockResolvedValue([]);
    api.joinRequests.mockResolvedValue([]);
    api.agents.mockResolvedValue([]);
    api.projects.mockResolvedValue([]);
    api.directory.mockResolvedValue({ users: [] });
    api.labels.mockResolvedValue([]);
    api.dismissals.mockImplementation(() => new Promise<never>(() => {}));
    api.experimentalSettings.mockResolvedValue({});
    api.liveRuns.mockResolvedValue([]);
    api.getSession.mockResolvedValue({ user: { id: "user-1" }, session: { userId: "user-1" } });

    // Match production QueryClient defaults from ui/src/main.tsx
    client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: 30_000 } } });
    applyLiveEventFreeQueryDefaults(client);
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(async () => {
    vi.useRealTimers();
    await act(async () => root.unmount());
    container.remove();
  });

  it("renders 120 real rows in a single pass with zero eager Radix tooltips and zero duplicate auxiliary refetches", async () => {
    const ROW_COUNT = 120;
    const issues = Array.from({ length: ROW_COUNT }, (_, i) => makeIssue(i));
    seedCommonCaches(client, issues);

    const statusIconSpy = vi.spyOn(taskStatusPresentation, "taskStatusIconProps");

    try {
      await act(async () => {
        root.render(
          <QueryClientProvider client={client}>
            <MemoryRouter initialEntries={["/issues?view=mine"]}>
              <TooltipProvider>
                <Inbox tab="mine" surfaceLabel="Tasks" />
              </TooltipProvider>
            </MemoryRouter>
          </QueryClientProvider>,
        );
      });

      const rows = container.querySelectorAll('[data-slot="task-row"]');
      expect(rows).toHaveLength(ROW_COUNT);

      // Zero eager Radix tooltip trees across all 120 real rows on mount
      expect(document.querySelectorAll('[data-slot="tooltip-trigger"]')).toHaveLength(0);
      expect(document.querySelectorAll('[data-slot="tooltip-content"]')).toHaveLength(0);

      // Deterministic render-work budget, fork call sites: a fork row also reads its
      // projected status for the row's status label and for the detail header seed
      // that both the Inbox link state and the row's link state carry. In a single
      // render pass each row invokes taskStatusIconProps at most five times (Inbox
      // statusSlot, IssueRow label, IssueRow icon, two header seeds), so a redundant
      // post-mount double-render would immediately exceed ROW_COUNT * 5.
      expect(statusIconSpy.mock.calls.length).toBeLessThanOrEqual(ROW_COUNT * FORK_STATUS_CALLS_PER_ROW);

      // Fresh cached auxiliary queries must not immediately re-fetch on mount under app defaults
      expect(api.getSession).not.toHaveBeenCalled();
      expect(api.approvals).not.toHaveBeenCalled();
      expect(api.joinRequests).not.toHaveBeenCalled();
      expect(api.agents).not.toHaveBeenCalled();
      expect(api.projects).not.toHaveBeenCalled();
      expect(api.labels).not.toHaveBeenCalled();
      expect(api.directory).not.toHaveBeenCalled();
      expect(api.experimentalSettings).not.toHaveBeenCalled();
    } finally {
      statusIconSpy.mockRestore();
    }
  });
});
