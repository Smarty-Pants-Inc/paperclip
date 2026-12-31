// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { CompanyStopStatus } from "@paperclipai/shared";
import { TooltipProvider } from "../components/ui/tooltip";
import { BreadcrumbProvider } from "../context/BreadcrumbContext";
import { CompanyProvider } from "../context/CompanyContext";
import { SidebarProvider } from "../context/SidebarContext";
import { ToastProvider } from "../context/ToastContext";
import { queryKeys } from "../lib/queryKeys";
import { CompanySettings } from "./CompanySettings";

const company = { id: "team", name: "Team", issuePrefix: "TM", status: "active", interactionResolverGovernance: {} };
const active: CompanyStopStatus = {
  companyId: company.id, companyStatus: "active", pauseReason: null, stopReason: null, stoppedAt: null,
  emergencyStopped: false, admissionBlocked: false, verifiedStopped: false, checkedAt: new Date(),
  activeRuns: 0, queuedRuns: 0, scheduledRetryRuns: 0, activeBrowserSessions: 0, activeControllerLeases: 0,
  liveProviderSandboxes: 0, terminationReceipts: 0, unconfirmedLeases: [],
};
const stopped: CompanyStopStatus = { ...active, companyStatus: "paused", pauseReason: "emergency_stop",
  emergencyStopped: true, admissionBlocked: true, verifiedStopped: true };
const pending = { ...stopped, verifiedStopped: false, unconfirmedLeaseCount: 1 };
const conflict = "Company is not paused by Emergency STOP; use the normal status or budget incident resolution flow instead.";
const alreadyResumed = "Someone already resumed the company. You don't need to do anything.";
let host: HTMLDivElement, root: ReturnType<typeof createRoot>, client: QueryClient;
let proof: CompanyStopStatus | null, reads: number, resumeStatus: number;

beforeEach(() => {
  window.matchMedia = vi.fn(() => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} })) as unknown as typeof window.matchMedia;
  vi.useFakeTimers();
  host = document.body.appendChild(document.createElement("div"));
  root = createRoot(host);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(queryKeys.auth.session, null);
  client.setQueryData(queryKeys.companies.list(null), { companies: [company], unauthorized: false });
  reads = 0;
  resumeStatus = 422;
  vi.stubGlobal("fetch", async (path: string, init?: RequestInit) => {
    if (path === "/api/companies/team/stop-status") {
      reads++;
      return proof ? Response.json(proof) : Response.json({ error: "Unavailable" }, { status: 503 });
    }
    if (path === "/api/companies/team/emergency-resume" && init?.method === "POST") {
      return Response.json({ error: conflict }, { status: resumeStatus });
    }
    if (path.startsWith("/api/companies?")) return Response.json([company]);
    if (path.includes("/auth/get-session")) return Response.json(null);
    return Response.json({ members: [], settings: null });
  });
});

afterEach(async () => {
  await act(async () => root.unmount());
  client.clear();
  host.remove();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

async function tick(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms); });
}

async function open(status: CompanyStopStatus) {
  proof = status;
  await act(async () => root.render(
    <MemoryRouter><QueryClientProvider client={client}><CompanyProvider><SidebarProvider>
      <BreadcrumbProvider><ToastProvider><TooltipProvider><CompanySettings /></TooltipProvider></ToastProvider></BreadcrumbProvider>
    </SidebarProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
  ));
  await tick(10);
  expect(reads).toBe(1);
}

it("notices another owner's STOP at 30 seconds without a press here", async () => {
  await open(active);
  proof = pending;
  await tick(29_980);
  expect(reads).toBe(1);
  await tick(20);
  expect(reads).toBe(2);
  expect(host.textContent).toContain("Resume company");
});

it("rechecks unverified proof every five seconds, skipping hidden tabs and ending at verification", async () => {
  await open({ ...pending, activeRuns: 1 });
  proof = pending;
  await tick(4_980);
  expect(reads).toBe(1);
  await tick(20);
  expect(reads).toBe(2);
  await tick(5_000);
  expect(reads).toBe(3);
  const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
  act(() => { document.dispatchEvent(new Event("visibilitychange")); });
  await tick(30_000);
  expect(reads).toBe(3);
  proof = stopped;
  visibility.mockReturnValue("visible");
  act(() => { document.dispatchEvent(new Event("visibilitychange")); });
  await tick(5_001);
  expect(host.textContent).toContain("Verified stopped");
  await tick(60_000);
  expect(reads).toBe(4);
});

async function resume() {
  const button = Array.from(host.querySelectorAll("button")).find(item => item.textContent === "Resume company");
  expect(button?.disabled).toBe(false);
  await act(async () => button!.click());
  await tick(10);
}

it("checks a competing Resume against fresh proof before replacing the error", async () => {
  await open(stopped);
  proof = active;
  await resume();
  expect(reads).toBeGreaterThan(1);
  expect(host.textContent).toContain(alreadyResumed);
  expect(host.textContent).not.toContain(conflict);
  const card = Array.from(host.querySelectorAll('[data-slot="card"]')).find(node => node.textContent?.includes(alreadyResumed));
  expect(card?.querySelector('[role="alert"]')).toBeNull();
  proof = stopped;
  await tick(30_001);
  expect(host.textContent).not.toContain(alreadyResumed);
});

it.each([
  [422, stopped], [422, { ...active, companyStatus: "paused", pauseReason: "budget", admissionBlocked: true }],
  [422, null], [403, active],
] as const)("keeps the Resume error without a confirmed race (%i, %j)", async (status, next) => {
  await open(stopped);
  resumeStatus = status;
  proof = next;
  await resume();
  expect(host.textContent).not.toContain(alreadyResumed);
  expect(host.textContent).toContain(conflict);
});
