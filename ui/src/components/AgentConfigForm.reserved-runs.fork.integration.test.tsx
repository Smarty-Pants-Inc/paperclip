// @vitest-environment jsdom
import { createRoot, type Root } from "react-dom/client";
import { flushSync } from "react-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, expect, it, vi } from "vitest";
import type { Agent } from "@paperclipai/shared";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ToastProvider } from "../context/ToastContext";
import { CompanyProvider } from "../context/CompanyContext";
import { MemoryRouter } from "@/lib/router";
import { AgentConfigForm } from "./AgentConfigForm";

// The real form and its real data layer; only the network is answered by the test.
let root: Root | undefined;
afterEach(() => { flushSync(() => root?.unmount()); vi.unstubAllGlobals(); document.body.innerHTML = ""; });

it("shows the reserved runs beside the concurrent runs, and saves them with the other heartbeat settings", async () => {
  vi.stubGlobal("fetch", async () => Response.json([]));
  const agent = { id: "agent", companyId: "company", name: "Mail", role: "engineer", status: "idle", adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 5 } }, permissions: {}, metadata: null, defaultEnvironmentId: null,
    budgetMonthlyCents: 0, spentMonthlyCents: 0, createdAt: new Date(0), updatedAt: new Date(0) } as unknown as Agent;
  const container = document.body.appendChild(document.createElement("div"));
  const saved: Record<string, unknown>[] = [];
  let save: (() => void) | null = null;
  root = createRoot(container);
  flushSync(() => root!.render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}><MemoryRouter><CompanyProvider><ToastProvider><TooltipProvider>
      <AgentConfigForm mode="edit" agent={agent} onSave={patch => { saved.push(patch); }} onSaveActionChange={action => { save = action; }} hideInlineSave />
    </TooltipProvider></ToastProvider></CompanyProvider></MemoryRouter></QueryClientProvider>));
  const button = await vi.waitFor(() => {
    const found = [...container.querySelectorAll("button")].find(item => item.textContent?.includes("Advanced Run Policy"));
    expect(found).toBeDefined();
    return found!;
  });
  flushSync(() => button.click());
  const labels = [...container.querySelectorAll("label")].map(label => label.textContent?.trim());
  expect(labels.indexOf("Reserved runs")).toBe(labels.indexOf("Max concurrent runs") + 1);
  const label = [...container.querySelectorAll("label")].find(item => item.textContent?.trim() === "Reserved runs")!;
  const input = label.parentElement!.parentElement!.querySelector<HTMLInputElement>("input[type=number]")!;
  expect(input.value).toBe("0");
  flushSync(() => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "4");
    input.dispatchEvent(new Event("input", { bubbles: true }));
  });
  await vi.waitFor(() => expect(save).not.toBeNull());
  save!();
  await vi.waitFor(() => expect(saved).toHaveLength(1));
  expect((saved[0]!.runtimeConfig as { heartbeat: unknown }).heartbeat).toEqual({ enabled: false, maxConcurrentRuns: 5, reservedRuns: 4 });
});
