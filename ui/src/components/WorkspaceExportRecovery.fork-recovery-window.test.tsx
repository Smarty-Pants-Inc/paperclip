// @vitest-environment jsdom
// Fork-only: when a board operator's retained-file panel owns the recovery (a verified source), the panel itself names
// when the recovery's retry window ends, and never a time already past.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { IssueRecoveryAction } from "@paperclipai/shared";
import { queryKeys } from "../lib/queryKeys";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";
import { WorkspaceExportRecovery } from "./WorkspaceExportRecovery";
import type { RecoveryWindow } from "./RecoveryWindow";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const schema = (name: string, version = 1) => `paperclip.${name}.v${version}`;

const recovering = {
  id: "action-1", companyId: "company-1", sourceIssueId: "issue-1",
  cause: "native_workspace_sync_out_retry_exhausted", kind: "active_run_watchdog",
  status: "active", ownerType: "system", wakePolicy: null,
  evidence: { runId: "run-1", workspaceRecovery: {
    schema: schema("workspace-recovery"), runId: "run-1", status: "recovering",
    stage: "restoring_files", attempt: 2, requestIds: [],
  }, systemRecovery: { state: "running", generationId: "generation-a", preservationOperationIds: [] } },
} as unknown as IssueRecoveryAction;
/** The window the task detail gives, for this action, run and recovery generation. */
const bound = (window: RecoveryWindow, generationId = "generation-a"): RecoveryWindow =>
  ({ ...window, recoveryActionId: "action-1", runId: "run-1", generationId });
/** A person asked for recovery again after generation A gave up: generation B is recovering, with no deadline yet. */
const rearmed = { ...recovering, evidence: { ...recovering.evidence,
  systemRecovery: { state: "running", generationId: "generation-b", preservationOperationIds: [] } } } as unknown as IssueRecoveryAction;

describe("retained-file panel retry window", () => {
  let root: Root, container: HTMLDivElement, client: QueryClient;
  beforeEach(() => {
    // The panel's reads are already answered: nothing is fetched.
    client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    client.setQueryData(queryKeys.auth.session, { user: { id: "board-1" } });
    client.setQueryData(queryKeys.access.currentBoardAccess, {
      userId: "board-1", companyIds: ["company-1"], source: "session", isInstanceAdmin: false,
      memberships: [{ companyId: "company-1", membershipRole: "operator", status: "active" }],
    });
    client.setQueryData(queryKeys.issues.recoveryActions("issue-1", "action-1", "run-1"), {
      active: recovering, actions: [recovering], sourceInspection: {
        schema: schema("workspace-source-inspection"), actionId: "action-1", runId: "run-1",
        status: "verified", scope: "recorded_source_identity", observedAt: "2026-12-15T12:00:00Z" } });
    container = document.createElement("div"); document.body.append(container); root = createRoot(container);
  });
  afterEach(async () => { await act(async () => root.unmount()); container.remove(); client.clear(); localStorage.clear(); vi.unstubAllGlobals(); });
  const panelRead = (active: IssueRecoveryAction) => ({ active, actions: [active], sourceInspection: {
    schema: schema("workspace-source-inspection"), actionId: "action-1", runId: "run-1",
    status: "verified", scope: "recorded_source_identity", observedAt: "2026-12-15T12:00:00Z" } });
  const status = () => container.querySelector('[data-testid="retained-file-recovery"] [role="status"]')?.textContent ?? "";
  const mount = (recoveryWindow?: RecoveryWindow) => act(async () => root.render(<QueryClientProvider client={client}>
    <WorkspaceExportRecovery action={recovering} issueId="issue-1" companyId="company-1" recoveryWindow={recoveryWindow} />
  </QueryClientProvider>));
  const progress = "Recovering saved files. Work remains paused until recovery is verified.";

  it("names when the retry window ends while the panel recovers the files", async () => {
    const waitUntil = new Date(Date.now() + 20 * 60_000).toISOString();
    await mount(bound({ waitUntil }));
    expect(status()).toBe(`${progress} Its retry window ends at ${formatTaskChatTimestamp(new Date(waitUntil))}.`);
  });

  it("never shows a time already past: it says the recovery is taking longer", async () => {
    await mount(bound({ waitUntil: new Date(Date.now() - 5 * 60_000).toISOString() }));
    expect(status()).toBe(`${progress} This is taking longer than expected.`);
  });

  it("says the recovery is taking longer when a fresh read finds the window already over (no time given)", async () => {
    await mount(bound({ overdue: true }));
    expect(status()).toBe(`${progress} This is taking longer than expected.`);
  });

  it("moves from the time to taking longer when a refetch finds the window over", async () => {
    const waitUntil = new Date(Date.now() + 20 * 60_000).toISOString();
    await mount(bound({ waitUntil }));
    expect(status()).toContain("Its retry window ends at");
    await mount(bound({ overdue: true }));
    expect(status()).toBe(`${progress} This is taking longer than expected.`);
  });

  it("names no time and no delay while no window is known (a recovery a person's Retry re-armed)", async () => {
    await mount(undefined);
    expect(status()).toBe(progress);
  });

  it.each([["overdue", { overdue: true as const }], ["a time", { waitUntil: new Date(Date.now() + 5 * 60_000).toISOString() }]])(
    "after recovery is requested again, the earlier generation's window (%s) is not shown for the new attempt", async (_what, window) => {
    // The panel's own read already shows generation B; the task detail still carries generation A's window.
    client.setQueryData(queryKeys.issues.recoveryActions("issue-1", "action-1", "run-1"), panelRead(rearmed));
    await act(async () => root.render(<QueryClientProvider client={client}>
      <WorkspaceExportRecovery action={rearmed} issueId="issue-1" companyId="company-1" recoveryWindow={bound(window)} />
    </QueryClientProvider>));
    expect(status(), "no stale time and no overdue for the new attempt").toBe(progress);
  });

  it("right after recovery is requested again, before either read returns, the new attempt shows no earlier window", async () => {
    // Generation A gave up; the task detail still carries A's window (overdue), and the panel's read sees A blocked.
    const exhausted = { ...recovering, evidence: { ...recovering.evidence,
      workspaceRecovery: { ...(recovering.evidence.workspaceRecovery as object), status: "blocked", retryable: true },
      systemRecovery: { state: "exhausted", generationId: "generation-a", preservationOperationIds: [] } } } as unknown as IssueRecoveryAction;
    client.setQueryData(queryKeys.issues.recoveryActions("issue-1", "action-1", "run-1"), panelRead(exhausted));
    let reads = 0;
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    const json = (body: unknown) => new Response(JSON.stringify(body), { status: 200, headers: { "content-type": "application/json" } });
    vi.stubGlobal("fetch", async (_input: RequestInfo | URL, init?: RequestInit) => {
      if ((init?.method ?? "GET").toUpperCase() === "POST") return json({ actionId: "action-1", status: "queued" });
      // The panel's fresh read before the request returns A; every read after it has not returned yet.
      if (reads++ === 0) return json(panelRead(exhausted));
      await held;
      return json(panelRead(rearmed));
    });
    await act(async () => root.render(<QueryClientProvider client={client}>
      <WorkspaceExportRecovery action={exhausted} issueId="issue-1" companyId="company-1" recoveryWindow={bound({ overdue: true })} />
    </QueryClientProvider>));
    const button = [...container.querySelectorAll("button")].find(item => item.textContent === "Recover saved files");
    expect(button, "the panel offers recovery for the attempt that gave up").toBeDefined();
    try {
      await act(async () => { button!.click(); });
      await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
      expect(status(), "queued, with no time and no overdue from the earlier attempt")
        .toBe("File recovery is queued. Waiting for verified saved files.");
    } finally {
      // The reads return (generation B).
      await act(async () => { release(); await new Promise(resolve => setTimeout(resolve, 0)); });
    }
  });

  it("checking the status refreshes the task under every address it is open at (its identifier as well as its id)", async () => {
    client.setQueryData(queryKeys.issues.detail("PAP-7"), { id: "issue-1", identifier: "PAP-7" });
    client.setQueryData(queryKeys.issues.detail("issue-1"), { id: "issue-1", identifier: "PAP-7" });
    vi.stubGlobal("fetch", async () => new Response(JSON.stringify(panelRead(rearmed)), { status: 200,
      headers: { "content-type": "application/json" } }));
    await mount(bound({ overdue: true }));
    const button = [...container.querySelectorAll("button")].find(item => item.textContent === "Check file recovery status");
    expect(button, "the panel offers a status check while recovery runs").toBeDefined();
    await act(async () => { button!.click(); });
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
    expect(client.getQueryState(queryKeys.issues.detail("issue-1"))?.isInvalidated).toBe(true);
    expect(client.getQueryState(queryKeys.issues.detail("PAP-7"))?.isInvalidated, "the page's own address").toBe(true);
  });
});
