// @vitest-environment jsdom
import { act, createElement, type ComponentProps } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ToolConnection } from "@paperclipai/shared";
import { expect, it, vi } from "vitest";
import { AdvancedPanel } from "./AdvancedPanel";

vi.mock("@/context/CompanyContext", () => ({ useCompany: () => ({ selectedCompanyId: "company-1" }) }));
vi.mock("@/context/ToastContext", () => ({ useToast: () => ({ pushToast: vi.fn() }) }));
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const SENTENCE = "Writes here may be repeated: a double entry does no harm.";

/** What the page of a connection with this config says. */
async function pageOf(config: Record<string, unknown>) {
  const container = document.createElement("div");
  const root = createRoot(container);
  const connection = { id: "connection-1", name: "Notes", transport: "mcp_remote", status: "active", enabled: true, config, transportConfig: config } as unknown as ToolConnection;
  const props: ComponentProps<typeof AdvancedPanel> = { connection, appName: "Notes", galleryEntry: null, removing: false, appToggleDisabled: false,
    onRemove: () => undefined, onReplaced: () => undefined, onToggleApp: () => undefined };
  await act(async () => root.render(createElement(QueryClientProvider, { client: new QueryClient() },
    createElement(MemoryRouter, null, createElement(AdvancedPanel, props)))));
  const text = container.textContent ?? "";
  await act(async () => root.unmount());
  return text;
}

it("says on the connection's page that its writes may be repeated, only where it is so", async () => {
  const url = "https://notes.example.test/mcp";
  expect(await pageOf({ url, repeatableWrites: true })).toContain(SENTENCE);
  for (const config of [{ url }, { url, repeatableWrites: false }, { url, repeatableWrites: "true" }]) {
    expect(await pageOf(config)).not.toContain(SENTENCE);
  }
});
