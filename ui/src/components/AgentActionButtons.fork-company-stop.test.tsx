// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { Agent } from "@paperclipai/shared";
import { CompanyProvider } from "../context/CompanyContext";
import { DialogProvider } from "../context/DialogContext";
import { ToastProvider } from "../context/ToastContext";
import { applyAgentStatusToList } from "../lib/live-invalidation-policy";
import { queryKeys } from "../lib/queryKeys";
import { AgentActionButtons } from "./AgentActionButtons";

const posts: string[] = [];
let host: HTMLDivElement, root: ReturnType<typeof createRoot>, client: QueryClient;
beforeEach(() => {
  host = document.body.appendChild(document.createElement("div"));
  root = createRoot(host);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(queryKeys.auth.session, null);
  client.setQueryData(queryKeys.companies.list(null), { companies: [], unauthorized: false });
  posts.length = 0;
  vi.stubGlobal("fetch", async (url: string, init?: RequestInit) => {
    if (init?.method === "POST") posts.push(url);
    return Response.json(url.startsWith("/api/companies") ? [] : null);
  });
});
afterEach(async () => {
  await act(async () => root.unmount());
  host.remove();
  client.clear();
  vi.unstubAllGlobals();
});

async function show(workActionsInMenu: boolean, lifecycleHolds: string[], lifecycleState = "paused") {
  const agent = { id: "worker", companyId: "team", name: "Worker", status: "paused", lifecycleState,
    lifecycleHolds, pauseReason: lifecycleHolds[0], adapterConfig: {}, runtimeConfig: {} } as unknown as Agent;
  await act(async () => root.render(
    <MemoryRouter><QueryClientProvider client={client}><CompanyProvider><DialogProvider><ToastProvider>
      <AgentActionButtons agent={agent} workActionsInMenu={workActionsInMenu} />
    </ToastProvider></DialogProvider></CompanyProvider></QueryClientProvider></MemoryRouter>,
  ));
}

async function press(inMenu: boolean, label: string) {
  if (inMenu) await act(async () => host.querySelector<HTMLButtonElement>('[aria-label="Open actions for Worker"]')!.click());
  const button = Array.from(document.querySelectorAll("button")).find(item => item.textContent?.trim() === label);
  expect(button?.disabled, `expected an enabled ${label} button`).toBe(false);
  await act(async () => button!.click());
}

it.each([true, false])("toggles the agent's own pause under a company stop (menu: %s)", async inMenu => {
  await show(inMenu, ["company_paused"]);
  await press(inMenu, "Pause");
  expect(posts).toEqual(["/api/agents/worker/pause?companyId=team"]);

  // The refreshed row has the same status and first pause reason. The explanation must survive closing the menu.
  await show(inMenu, ["company_paused", "manual"]);
  expect(host.textContent).toContain("Stays paused when the company resumes");
  await press(inMenu, "Resume");
  expect(posts).toEqual(["/api/agents/worker/pause?companyId=team", "/api/agents/worker/resume?companyId=team"]);
  await show(inMenu, ["company_paused"]);
  expect(host.textContent).not.toContain("Stays paused");
});

it("recognizes a manual pause that came first and still offers Resume after the company resumes", async () => {
  await show(false, ["manual", "company_paused"]);
  expect(host.textContent).toContain("Stays paused when the company resumes");
  await show(false, ["manual"]);
  expect(host.textContent).not.toContain("when the company resumes");
  await press(false, "Resume");
  expect(posts).toEqual(["/api/agents/worker/resume?companyId=team"]);
});

it("requests a roster refresh when a live status change does not carry the new holds", () => {
  client.setQueryData(queryKeys.agents.list("team"), [{ id: "worker", status: "idle", lifecycleHolds: [] }]);
  expect(applyAgentStatusToList(client, "team", { agentId: "worker", status: "running" })).toBe(true);
  expect(applyAgentStatusToList(client, "team", { agentId: "worker", status: "paused" })).toBe(false);
});

it("allows Pause while the company stop is still settling", async () => {
  await show(true, ["company_paused"], "pausing");
  await press(true, "Pause");
  expect(posts).toEqual(["/api/agents/worker/pause?companyId=team"]);
});
