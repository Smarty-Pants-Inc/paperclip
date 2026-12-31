// @vitest-environment jsdom
import { createRoot, type Root } from "react-dom/client";
import { flushSync } from "react-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { EditorView } from "@codemirror/view";
import { afterEach, expect, it, vi } from "vitest";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ToastProvider } from "@/context/ToastContext";
import { agentQueueConfigureHref } from "@/lib/agent-queue-wait";
import { AgentDetail } from "./AgentDetail";

// The whole page at the address the "slots max" link of a waiting run gives. The test only answers the network.
const companyId = "00000000-0000-4000-8000-000000000099", agentId = "00000000-0000-4000-8000-0000000000a1";
vi.mock("@/context/CompanyContext", () => {
  const company = { companies: [], selectedCompany: null, selectedCompanyId: "00000000-0000-4000-8000-000000000099", setSelectedCompanyId: () => {} };
  return { useCompany: () => company, useOptionalCompany: () => company };
});
vi.mock("@/context/PanelContext", () => ({ usePanel: () => ({ closePanel: () => {} }) }));
vi.mock("@/context/BreadcrumbContext", () => ({ useBreadcrumbs: () => ({ setBreadcrumbs: () => {} }) }));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/context/DialogContext", () => ({ useDialogActions: () => ({ openNewIssue: () => {} }) }));
vi.mock("@/context/ThemeContext", () => ({ useTheme: () => ({ theme: "light", resolvedTheme: "light", setTheme: () => {} }) }));

// The text editor measures its lines, which jsdom cannot.
Range.prototype.getClientRects ??= () => [] as unknown as DOMRectList;
let root: Root | undefined;
afterEach(() => { flushSync(() => root?.unmount()); vi.unstubAllGlobals(); vi.restoreAllMocks(); document.body.innerHTML = ""; });

function open(access: { source: string; isInstanceAdmin: boolean }, viewer = false) {
  const agent = { id: agentId, companyId, name: "Mail", urlKey: "mail", role: "engineer", title: null, icon: null, status: "idle", reportsTo: null, capabilities: null,
    adapterType: "codex_local", adapterConfig: { model: "gpt-5" }, runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 5, reservedRuns: 2 } }, defaultEnvironmentId: null,
    budgetMonthlyCents: 0, spentMonthlyCents: 0, pauseReason: null, pausedAt: null, permissions: { canCreateAgents: false }, lastHeartbeatAt: null, metadata: null,
    createdAt: new Date(0).toISOString(), updatedAt: new Date(0).toISOString() };
  let revision = 1;
  const created: Array<Record<string, unknown>> = [];
  vi.stubGlobal("fetch", async (input: unknown, init?: RequestInit) => {
    const path = new URL(String(input), "http://localhost").pathname;
    if (init?.method === "POST" && path.endsWith(`/companies/${companyId}/agents`)) {
      created.push(JSON.parse(String(init.body)));
      return Response.json({ ...agent, ...created.at(-1), id: "00000000-0000-4000-8000-0000000000a2", urlKey: "mail-copy" });
    }
    if (init?.method === "PATCH") {
      const { expectedConfigurationRevision, ...patch } = JSON.parse(String(init.body));
      if (expectedConfigurationRevision !== `r${revision}`) return Response.json({ error: "Agent configuration changed." }, { status: 409 });
      Object.assign(agent, patch); revision += 1;
      return Response.json({ ...agent, configurationRevision: `r${revision}` });
    }
    if (path.endsWith("/agents/mail-copy")) return Response.json({ ...agent, ...created.at(-1), id: "00000000-0000-4000-8000-0000000000a2", urlKey: "mail-copy" });
    if (/\/agents\/(mail|[0-9a-f-]{36})$/.test(path)) return Response.json(agent);
    if (viewer && path.endsWith("/configuration")) return Response.json({ error: "Missing permission: agents:create" }, { status: 403 });
    if (path.endsWith("/configuration")) return Response.json({ ...agent, configurationRevision: `r${revision}` });
    if (path.endsWith("/instructions-bundle")) return Response.json({ mode: "managed", rootPath: "/a", managedRootPath: "/a", entryFile: "AGENTS.md", editable: true, warnings: [], files: [] });
    if (path.endsWith("/skills")) return Response.json({ adapterType: "codex_local", supported: true, mode: "ephemeral", desiredSkills: [], entries: [], warnings: [] });
    if (path.includes("board-access") || path.endsWith("/cli-auth/me")) return Response.json({ ...access, companyIds: [companyId], memberships: [] });
    if (path.includes("resource-memberships")) return Response.json({ projectMemberships: {}, agentMemberships: {}, starredProjectIds: [], starredAgentIds: [], starredDocumentIds: [] });
    if (/\/(connections|profiles|policies)$/.test(path)) return Response.json({ connections: [], profiles: [], policies: [] });
    if (path.endsWith("/runtime-state")) return Response.json({ sessionId: null });
    return Response.json([]);
  });
  const container = document.body.appendChild(document.createElement("div"));
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  root = createRoot(container);
  flushSync(() => root!.render(
    <QueryClientProvider client={client}><ToastProvider><TooltipProvider>
      <MemoryRouter initialEntries={[agentQueueConfigureHref({ agentId, agentName: "Mail" })]}>
        <Routes><Route path="agents/:agentId/:tab" element={<AgentDetail />} /></Routes>
      </MemoryRouter>
    </TooltipProvider></ToastProvider></QueryClientProvider>));
  const panel = () => vi.waitFor(() => {
    const found = container.querySelector<HTMLElement>('[aria-label="Runs at once"]');
    expect(found).not.toBeNull();
    return found!;
  }, 10_000);
  const field = (label: string) => {
    const found = [...container.querySelectorAll("label")].find(item => item.textContent === label);
    return found ? document.getElementById(found.htmlFor) as HTMLInputElement : null;
  };
  const press = (name: string) => {
    const button = [...container.querySelectorAll("button")].find(item => item.textContent === name);
    expect(button?.disabled, name).toBe(false);
    flushSync(() => button!.click());
  };
  const editor = () => EditorView.findFromDOM(container.querySelector<HTMLElement>(".cm-editor")!)!;
  return { agent, created, container, reread: () => client.invalidateQueries(), panel, field, press, yaml: () => container.querySelector(".cm-content")?.textContent ?? "",
    text: () => editor().state.doc.toString(),
    // Types into the text: puts `next` in the place of `old`.
    edit: (old: string, next: string) => flushSync(() => {
      const from = editor().state.doc.toString().indexOf(old);
      expect(from, old).toBeGreaterThan(-1);
      editor().dispatch({ changes: { from, to: from + old.length, insert: next } });
    }),
    type: (label: string, value: string) => flushSync(() => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(field(label), value);
      field(label)!.dispatchEvent(new Event("input", { bubbles: true }));
    }),
    ready: () => vi.waitFor(() => expect(container.querySelector(".cm-content")?.textContent).toContain("maxConcurrentRuns: 5"), 10_000),
    // Another person's change, made elsewhere.
    elsewhere: (patch: object) => { Object.assign(agent, patch); revision += 1; },
    leavingWarns: () => { const event = new Event("beforeunload", { cancelable: true }); window.dispatchEvent(event); return event.defaultPrevented; } };
}
const heartbeat = (agent: { runtimeConfig: { heartbeat: object } }) => agent.runtimeConfig.heartbeat;

it("opens the panel from the link of a waiting run, with both numbers for an admin of the server, and the text below follows a save", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  const panel = await f.panel();
  expect(panel.textContent).toContain("Runs at once");
  await vi.waitFor(() => expect(f.field("Guaranteed")?.value).toBe("2"));
  expect(f.field("Maximum")!.value).toBe("5");
  await vi.waitFor(() => expect(f.yaml()).toContain("maxConcurrentRuns: 5"), 10_000);
  expect(panel.compareDocumentPosition(f.container.querySelector(".cm-content")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  f.type("Maximum", "8");
  f.press("Save");
  await vi.waitFor(() => expect(f.agent.runtimeConfig).toEqual({ heartbeat: { enabled: false, maxConcurrentRuns: 8, reservedRuns: 2 } }));
  await vi.waitFor(() => expect(f.yaml()).toContain("maxConcurrentRuns: 8"), 10_000);
  expect(f.yaml()).toContain("reservedRuns: 2");
}, 40_000);

it("shows a member only the maximum there", async () => {
  const f = open({ source: "session", isInstanceAdmin: false });
  const panel = await f.panel();
  await vi.waitFor(() => expect(f.yaml()).toContain("maxConcurrentRuns: 5"), 10_000);
  expect(f.field("Maximum")!.value).toBe("5");
  expect(f.field("Guaranteed")).toBeNull();
  expect(panel.textContent).not.toContain("Guaranteed");
}, 40_000);

it("saves a later change in the text without bringing back the number from before the panel's save", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  await f.panel(); await f.ready();
  f.type("Maximum", "8");
  f.press("Save");
  await vi.waitFor(() => expect(f.text()).toContain("maxConcurrentRuns: 8"), 10_000);
  f.edit("name: Mail", "name: Mail\n  title: Answers mail");
  await vi.waitFor(() => f.press("Save changes"), 10_000);
  await vi.waitFor(() => expect(f.agent.title).toBe("Answers mail"), 10_000);
  expect(heartbeat(f.agent)).toEqual({ enabled: false, maxConcurrentRuns: 8, reservedRuns: 2 });
}, 40_000);

it("keeps an unsaved text when the panel saves, shows the new number in it, and saves both", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  await f.panel(); await f.ready();
  f.edit("name: Mail", "name: Mail\n  title: Answers mail # a note");
  f.edit("reservedRuns: 2", "reservedRuns: 1");
  f.type("Maximum", "8");
  f.type("Guaranteed", "4");
  f.press("Save");
  await vi.waitFor(() => expect(heartbeat(f.agent)).toEqual({ enabled: false, maxConcurrentRuns: 8, reservedRuns: 4 }));
  await vi.waitFor(() => expect(f.text()).toContain("maxConcurrentRuns: 8"), 10_000);
  expect(f.text()).toContain("title: Answers mail # a note");
  expect(f.text()).toContain("reservedRuns: 4");
  expect(f.agent.title).toBeNull();
  await vi.waitFor(() => expect(f.container.textContent).toContain("Unsaved changes in the text"));
  await vi.waitFor(() => f.press("Save changes"), 10_000);
  await vi.waitFor(() => expect(f.agent.title).toBe("Answers mail"), 10_000);
  expect(heartbeat(f.agent)).toEqual({ enabled: false, maxConcurrentRuns: 8, reservedRuns: 4 });
}, 40_000);

it("still reports another person's change to an unsaved text after the panel saved", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  await f.panel(); await f.ready();
  f.edit("name: Mail", "name: Mail\n  title: Answers mail");
  f.elsewhere({ capabilities: "Reads mail" });
  f.type("Maximum", "8");
  f.press("Save");
  await vi.waitFor(() => expect(f.container.querySelector("form [role=status]")?.textContent).toBe("Saved"), 10_000);
  await vi.waitFor(() => f.press("Save changes"), 10_000);
  await vi.waitFor(() => expect(f.container.textContent).toContain("changed while you were editing"), 10_000);
  expect(f.text()).toContain("title: Answers mail");
  expect(f.agent).toMatchObject({ title: null, capabilities: "Reads mail", runtimeConfig: { heartbeat: { maxConcurrentRuns: 8 } } });
}, 40_000);

it("warns before the page is left with an unsaved number, and says that the bar below is about the text", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  await f.panel(); await f.ready();
  expect(f.container.textContent).toContain("No unsaved changes in the text");
  expect(f.leavingWarns()).toBe(false);
  f.type("Maximum", "8");
  await vi.waitFor(() => expect(f.leavingWarns()).toBe(true));
  f.press("Save");
  await vi.waitFor(() => expect(f.container.querySelector("form [role=status]")?.textContent).toBe("Saved"), 10_000);
  await vi.waitFor(() => expect(f.leavingWarns()).toBe(false));
}, 40_000);

it("keeps a number that is typed the moment the panel is there", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  // The page has drawn the field, and has done nothing after that yet.
  await new Promise<void>(resolve => new MutationObserver((_changes, observer) => {
    if (!f.field("Maximum")) return;
    observer.disconnect();
    f.type("Maximum", "8");
    resolve();
  }).observe(f.container, { childList: true, subtree: true }));
  await f.ready();
  await vi.waitFor(() => expect(f.leavingWarns()).toBe(true), 10_000);
  expect(f.field("Maximum")!.value).toBe("8");
  f.press("Save");
  await vi.waitFor(() => expect(heartbeat(f.agent)).toEqual({ enabled: false, maxConcurrentRuns: 8, reservedRuns: 2 }), 10_000);
}, 40_000);

it("keeps a typed number when another person's save arrives, and follows it where nothing was typed", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  await f.panel(); await f.ready();
  f.type("Maximum", "8");
  f.elsewhere({ runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 6, reservedRuns: 1 } } });
  await f.reread();
  await vi.waitFor(() => expect(f.field("Guaranteed")!.value).toBe("1"), 10_000);
  expect(f.field("Maximum")!.value).toBe("8");
  // Typed back to the saved number, it is that number again, and follows the next one.
  f.type("Maximum", "6");
  await vi.waitFor(() => expect(f.leavingWarns()).toBe(false));
  f.elsewhere({ runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 7, reservedRuns: 1 } } });
  await f.reread();
  await vi.waitFor(() => expect(f.field("Maximum")!.value).toBe("7"), 10_000);
}, 40_000);

it("duplicates the agent with its other settings, but without its guaranteed runs", async () => {
  const f = open({ source: "session", isInstanceAdmin: true });
  await f.panel(); await f.ready();
  vi.spyOn(window, "confirm").mockReturnValue(true);
  const button = (name: string) => [...document.querySelectorAll("button")].find(item => (item.getAttribute("aria-label") ?? item.textContent)?.trim().toLowerCase() === name);
  flushSync(() => button("open actions for mail")!.click());
  await vi.waitFor(() => expect(button("duplicate agent")).toBeDefined(), 10_000);
  flushSync(() => button("duplicate agent")!.click());
  await vi.waitFor(() => expect(f.created).toHaveLength(1), 10_000);
  expect(f.created[0]!.runtimeConfig).toEqual({ heartbeat: { enabled: false, maxConcurrentRuns: 5 } });
  expect(heartbeat(f.agent)).toEqual({ enabled: false, maxConcurrentRuns: 5, reservedRuns: 2 });
}, 40_000);

it("shows no panel to a viewer, who may not read the configuration below it either", async () => {
  const f = open({ source: "session", isInstanceAdmin: false }, true);
  await vi.waitFor(() => expect(f.container.querySelector('[role="alert"]')?.textContent).toContain("Missing permission: agents:create"), 10_000);
  expect(f.container.querySelector('[aria-label="Runs at once"]')).toBeNull();
  expect(f.field("Maximum")).toBeNull();
}, 40_000);
