// @vitest-environment jsdom
import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ConnectionGrantsResponse, ToolConnection } from "@paperclipai/shared";
import { toolsApi } from "@/api/tools";
import { agentsApi } from "@/api/agents";
import { accessApi } from "@/api/access";
import { AppDetail } from "./AppDetail";
import { Connections } from "./Connections";
import { PluginPermissions } from "./PluginPermissions";

// A person archived or deleted an app's access rules. No page may show what they allowed as if it were in force, the
// pages that change permissions say why everything is Off, and a save turns on only what the person chose.
vi.mock("@/lib/router", async () => {
  const actual = await vi.importActual<typeof import("react-router-dom")>("react-router-dom");
  return { Link: actual.Link, NavLink: actual.NavLink, Navigate: actual.Navigate, useNavigate: actual.useNavigate, useParams: actual.useParams, useSearchParams: actual.useSearchParams };
});
vi.mock("@/context/CompanyContext", () => ({ useCompany: () => ({ selectedCompanyId: "company-1", selectedCompany: { id: "company-1", name: "Notes" } }) }));
vi.mock("@/context/BreadcrumbContext", () => ({ useBreadcrumbs: () => ({ setBreadcrumbs: vi.fn() }) }));
vi.mock("@/context/ToastContext", () => ({ useToast: () => ({ pushToast: vi.fn() }) }));
vi.mock("@/hooks/useAuthorizationWindow", () => ({
  useAuthorizationWindow: () => ({ reserve: vi.fn(), open: vi.fn(), cancel: vi.fn(), fallback: null, fallbackUrl: null, windowRef: { current: null } }),
}));
vi.mock("@/features/connections/GoogleWorkspaceServices", () => ({
  useGoogleWorkspaceServiceGate: () => ({ dialog: null, run: (_connection: unknown, next: () => void) => next() }),
}));

const now = new Date("2026-12-04T20:00:00.000Z");
const connection = {
  id: "conn-1", uid: "app-gallery:link:app-1/notes", companyId: "company-1", applicationId: "app-1", name: "Notes",
  transport: "mcp_remote", authKind: "oauth", ownership: "customer", credentialSource: "paperclip_vault", credentialPolicy: "shared",
  connectionPurpose: "tool", status: "active", enabled: true, firstSignInPending: false, healthStatus: "ok", healthMessage: null,
  lastError: null, healthCheckedAt: now, lastHealthAt: now, lastCatalogRefreshAt: now,
  config: { url: "https://notes.example.test/mcp", agentAccessConfigured: true }, transportConfig: { url: "https://notes.example.test/mcp" },
  credentialRefs: [], credentialSecretRefs: [], installs: [], createdByAgentId: null, createdByUserId: "user-1", createdAt: now, updatedAt: now,
} as unknown as ToolConnection;
const catalog = [
  { id: "read", toolName: "note_read", title: "Read a note", riskLevel: "read", isReadOnly: true },
  { id: "write", toolName: "note_write", title: "Write a note", riskLevel: "write", isReadOnly: false },
].map((entry) => ({ ...entry, companyId: "company-1", connectionId: "conn-1", applicationId: "app-1", entryKind: "tool", status: "active", quarantineReason: null }));
const rules = (status: string) => ({
  id: "profile-1", companyId: "company-1", profileKey: "app:conn-1", name: "Notes", status, defaultAction: "deny", metadata: { source: "app_gallery_finish", connectionId: "conn-1" },
  entries: catalog.map((entry) => ({ id: `entry-${entry.id}`, profileId: "profile-1", selectorType: "catalog_entry", effect: "include", catalogEntryId: entry.id, connectionId: "conn-1" })),
  bindings: [{ id: "binding-1", profileId: "profile-1", targetType: "company", targetId: "company-1", priority: 100 }],
});

let container: HTMLDivElement;
let root: ReturnType<typeof createRoot>;

async function show(page: ReactNode, profiles: unknown[], canConfigure = true) {
  vi.spyOn(toolsApi, "getConnection").mockResolvedValue(connection);
  vi.spyOn(toolsApi, "listConnections").mockResolvedValue({ connections: [connection] } as never);
  vi.spyOn(toolsApi, "listApplications").mockResolvedValue({ applications: [{ id: "app-1", companyId: "company-1", name: "Notes", type: "mcp_http", status: "active" }] } as never);
  vi.spyOn(toolsApi, "getConnectionInstalls").mockResolvedValue({ connectionId: "conn-1", installs: [{ targetType: "company", targetId: "company-1" }] } as never);
  vi.spyOn(toolsApi, "listGallery").mockResolvedValue({ apps: [] } as never);
  vi.spyOn(toolsApi, "listCatalog").mockResolvedValue({ catalog } as never);
  vi.spyOn(toolsApi, "listProfiles").mockResolvedValue({ profiles } as never);
  vi.spyOn(toolsApi, "listConnectionProfileConfiguration").mockResolvedValue({ profiles } as never);
  vi.spyOn(toolsApi, "listPolicies").mockResolvedValue({ policies: [] } as never);
  vi.spyOn(toolsApi, "listActionRequests").mockResolvedValue({ actionRequests: [] } as never);
  vi.spyOn(toolsApi, "getCloudConnectorEnrollment").mockResolvedValue({ status: "active", configured: true } as never);
  vi.spyOn(toolsApi, "getConnectionReviewCounts").mockResolvedValue({ pendingActionRequestCount: 0, quarantinedCatalogEntryCount: 0 } as never);
  vi.spyOn(toolsApi, "listConnectionGrants").mockResolvedValue({
    connection: { id: "conn-1", uid: connection.uid }, grants: [],
    capabilities: { canConfigure, canCreateOrganizationGrant: canConfigure, canSetCompanyInstall: canConfigure, canConnectAsCurrentUser: true, canManageAgentInstalls: canConfigure, canViewOtherPersonalIdentities: true, editableAgentIds: [] },
    currentUserId: "user-1", members: [], dedicatedAgentIds: [], canShareDedicatedIdentity: false,
  } as unknown as ConnectionGrantsResponse);
  vi.spyOn(agentsApi, "list").mockResolvedValue([]);
  vi.spyOn(accessApi, "listUserDirectory").mockResolvedValue({ users: [] } as never);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  await act(async () => { root.render(<QueryClientProvider client={client}>{page}</QueryClientProvider>); });
  await settle();
}
async function settle() {
  for (let i = 0; i < 8; i += 1) await act(async () => { await new Promise((resolve) => setTimeout(resolve, 0)); });
}
const appPage = (
  <MemoryRouter initialEntries={["/apps/conn-1/permissions"]}>
    <Routes><Route path="/apps/:connectionId/:tab" element={<AppDetail />} /></Routes>
  </MemoryRouter>
);
const pluginPage = <PluginPermissions companyId="company-1" connections={[connection]} accountName={() => "Notes"} onNavigate={() => undefined} />;
/** What the app's page shows for an action: "Off", "Ask first" or "Allowed". */
const shown = (id: string) => container.querySelector(`[data-action-id="${id}"] [role="radio"][aria-checked="true"]`)?.getAttribute("aria-label")?.split(": ").at(-1);
/** The note about this app's access rules. Other notes may stand on the page too. */
const note = () => [...container.querySelectorAll('[role="note"]')].map((element) => element.textContent ?? "").find((text) => text.includes("access rules")) ?? null;

describe("the pages of an app whose access was taken away", () => {
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(async () => {
    await act(async () => { root.unmount(); });
    container.remove();
    vi.restoreAllMocks();
  });

  it("archived: the app's page shows every action off and says why, and one press saves only that action", async () => {
    await show(appPage, [rules("archived")]);
    expect([shown("read"), shown("write")]).toEqual(["Off", "Off"]);
    expect(note()).toContain("Access was taken away here");
    expect(note()).toContain("Saving a change here gives access back");

    const saved = { ...rules("active"), entries: rules("active").entries.slice(0, 1) };
    vi.mocked(toolsApi.listConnectionProfileConfiguration).mockResolvedValue({ profiles: [saved] } as never);
    const finish = vi.spyOn(toolsApi, "finishApp").mockResolvedValue({ connection, profile: saved, profileEntries: saved.entries, profileBindings: saved.bindings, policies: [] } as never);
    await act(async () => { container.querySelector<HTMLButtonElement>('[data-action-id="read"] [role="radio"][aria-label$=": Allowed"]')!.click(); });
    await settle();
    expect(finish).toHaveBeenCalledWith("company-1", "conn-1", expect.objectContaining({ enabledCatalogEntryIds: ["read"], askFirstCatalogEntryIds: [], access: "all_agents" }));
    expect([shown("read"), shown("write")]).toEqual(["Allowed", "Off"]);
    expect(note()).toBeNull();
  });

  it("deleted: the app's page says that there are no access rules to a person who manages it, and to nobody else", async () => {
    await show(appPage, []);
    expect(note()).toContain("This app has no access rules");
    await act(async () => { root.unmount(); });
    root = createRoot(container);
    await show(appPage, [], false);
    expect(note()).toBeNull();
  });

  it("archived: the plugin's page shows its groups off and says why", async () => {
    await show(pluginPage, [rules("archived")]);
    expect(container.querySelector('[aria-label="All reads: Off"]')).not.toBeNull();
    expect(container.querySelector('[aria-label="All writes: Off"]')).not.toBeNull();
    expect(note()).toContain("Access was taken away here");
  });

  it("archived: the list of connections counts no action as on", async () => {
    await show(<MemoryRouter><Connections /></MemoryRouter>, [rules("archived")]);
    expect(container.textContent).toContain("0 on");
  });

  it("in force: the pages show the saved access and no note", async () => {
    await show(appPage, [rules("active")]);
    expect([shown("read"), shown("write")]).toEqual(["Allowed", "Allowed"]);
    expect(note()).toBeNull();
    await act(async () => { root.unmount(); });
    root = createRoot(container);
    await show(<MemoryRouter><Connections /></MemoryRouter>, [rules("active")]);
    expect(container.textContent).toContain("2 on");
  });
});
