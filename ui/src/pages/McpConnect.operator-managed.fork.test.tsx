// @vitest-environment jsdom

import type { ReactNode } from "react";
import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { beforeEach, expect, it, vi } from "vitest";
import { api } from "../api/client";
import { McpConnectPage, McpDevicePage } from "./McpConnect";

const route = vi.hoisted(() => ({
  id: "request-one",
  instanceAdminRights: true,
  requestedConfigure: true,
  companyId: "company-one" as string | null,
}));

vi.mock("@/lib/router", () => ({
  useParams: () => ({ id: route.id }),
  Link: ({ children, to }: { children: ReactNode; to: string }) => <a href={to}>{children}</a>,
}));
vi.mock("@/components/CompanyPatternIcon", () => ({
  CompanyPatternIcon: ({ companyName, logoUrl }: { companyName: string; logoUrl?: string | null }) => <img alt={`${companyName} logo`} src={logoUrl ?? undefined} />,
}));
vi.mock("../api/client", () => ({ api: {
  get: vi.fn(async () => ({
    id: route.id,
    clientName: "Assistant",
    clientOrigin: null,
    redirectOrigin: "https://assistant.example.test",
    requestedWrite: true,
    requestedConfigure: route.requestedConfigure,
    instanceAdminRights: route.instanceAdminRights,
    offlineAccess: true,
    requiresSignIn: false,
    requestedCompanyId: route.companyId,
    companies: [{ id: "company-one", name: "Acme Research", logoUrl: null, canWrite: true }],
    setupUrl: null,
  })),
  post: vi.fn(() => new Promise(() => {})),
} }));

beforeEach(() => {
  Object.assign(route, { id: "request-one", instanceAdminRights: true, requestedConfigure: true, companyId: "company-one" });
  vi.clearAllMocks();
});

function setup(device = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  flushSync(() => root.render(
    <QueryClientProvider client={client}>
      {device ? <McpDevicePage initialCode="MIST-YPED" /> : <McpConnectPage />}
    </QueryClientProvider>,
  ));
  return {
    container,
    cleanup: () => { flushSync(() => root.unmount()); container.remove(); client.clear(); },
  };
}

const notice = "This connection can act with your instance administrator rights.";

it.each([false, true])("tells the person on the consent screen that a managed connection carries instance administrator rights (device=%s)", async (device) => {
  const page = setup(device);
  try {
    await vi.waitFor(() => expect(page.container.querySelector("h1")).not.toBeNull());
    await vi.waitFor(() => expect(page.container.textContent).toContain(notice));
    expect(page.container.textContent?.split(notice).length).toBe(2);
    expect(api.get).toHaveBeenCalledTimes(1);
  } finally { page.cleanup(); }
});

it("does not show the administrator notice for a connection without instance administrator rights", async () => {
  route.instanceAdminRights = false;
  const page = setup();
  try {
    await vi.waitFor(() => expect(page.container.querySelector("h1")).not.toBeNull());
    expect(page.container.textContent).not.toContain(notice);
  } finally { page.cleanup(); }
});
