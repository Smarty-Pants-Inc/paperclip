// @vitest-environment jsdom
// Fork: a task whose saved files aren't in the store. Its page says so in the server's words, and only the button that is named for it gives the files up.
// The real page, against the server's real task routes on a real database, in a process of their own.
import { fork, type ChildProcess } from "node:child_process";
import { createRequire } from "node:module";
import path from "node:path";
import { act, forwardRef, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { BreadcrumbProvider } from "../context/BreadcrumbContext";
import { DialogProvider } from "../context/DialogContext";
import { PanelProvider } from "../context/PanelContext";
import { ThemeProvider } from "../context/ThemeContext";
import { ToastProvider } from "../context/ToastContext";
import { IssueDetail } from "./IssueDetail";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const mocks = vi.hoisted(() => ({ company: {} as Record<string, unknown>, slots: { slots: [] }, launchers: { launchers: [] } }));
vi.mock("../components/MarkdownEditor", () => ({ MarkdownEditor: forwardRef(() => <textarea />) }));
vi.mock("../context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false, sidebarOpen: false, setSidebarOpen: () => {}, toggleSidebar: () => {} }) }));
vi.mock("../context/CompanyContext", () => ({ useCompany: () => mocks.company, useOptionalCompany: () => mocks.company }));
vi.mock("../context/LiveUpdatesProvider", async importOriginal => ({ ...await importOriginal<typeof import("../context/LiveUpdatesProvider")>(),
  useTaskRunLiveUpdates: () => ({ subscribe: () => () => undefined }), useTranscriptLiveStream: () => ({ events: [], connected: false }) }));
vi.mock("../context/DesignSandboxContext", () => ({ useDesignSandbox: () => false }));
vi.mock("../hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }) }));
vi.mock("../hooks/useClassicTaskInterfaceEnabled", () => ({ useClassicTaskInterfaceEnabled: () => ({ enabled: false, loaded: true }) }));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true, userId: "user-1" }) }));
vi.mock("@/plugins/slots", () => ({ usePluginSlots: () => mocks.slots, PluginSlotOutlet: () => null, PluginSlotMount: () => null }));
vi.mock("@/plugins/launchers", () => ({ usePluginLaunchers: () => mocks.launchers, PluginLauncherOutlet: () => null }));
vi.mock("../components/task-side-panel", () => ({ TaskSidePanel: () => null }));
vi.mock("@/lib/router", async () => ({ ...await vi.importActual<typeof import("react-router-dom")>("react-router-dom"),
  Link: ({ to, children, ...props }: { to: string; children: ReactNode } & React.ComponentProps<"a">) => <a href={to} {...props}>{children}</a> }));


type Task = { id: string; runId: string; identifier: string; companyId: string; agentId: string; userId: string };
const realFetch = globalThis.fetch;
let server: ChildProcess, address: string, root: Root, container: HTMLDivElement, client: QueryClient;
async function ask(where: string, body?: unknown) {
  const response = await realFetch(`${address}${where}`, body === undefined ? {} : { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  if (!response.ok) throw new Error(`${where}: ${response.status} ${await response.text()}`);
  return response.json();
}

beforeAll(async () => {
  const root = path.resolve(import.meta.dirname, "../../../server");
  server = fork(path.join(root, "src/__tests__/fixtures/saved-files-missing-server.fork.ts"), { cwd: root, stdio: ["ignore", "inherit", "inherit", "ipc"],
    execArgv: ["--import", createRequire(path.join(root, "package.json")).resolve("tsx")] });
  address = await new Promise<string>((resolve, reject) => {
    server.once("exit", code => reject(new Error(`The server ended (${code})`)));
    server.once("message", message => resolve(`http://127.0.0.1:${(message as { port: number }).port}`));
  });
}, 180_000);
afterAll(async () => {
  const ended = new Promise(resolve => server.once("exit", resolve));
  if (server.exitCode === null && server.send("end")) await ended;
}, 60_000);

beforeEach(() => {
  window.localStorage.clear(); window.sessionStorage.clear();
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} });
  Object.defineProperty(HTMLElement.prototype, "scrollIntoView", { configurable: true, writable: true, value: () => {} });
  container = document.createElement("div"); document.body.append(container); root = createRoot(container);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});
afterEach(async () => { await act(async () => root.unmount()); client.clear(); container.remove(); vi.unstubAllGlobals(); });

const shows = (condition: () => boolean, what: string) => vi.waitFor(async () => {
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)); });
  if (!condition()) throw new Error(`${what}: ${container.textContent}`);
}, { timeout: 30_000, interval: 20 });
const button = (name: string) => [...container.querySelectorAll("button")].find(each => each.textContent === name);
const banner = () => container.querySelector('[role="status"][aria-label="Task status"]')?.textContent ?? "";

/** The page of a new task whose start didn't find its files. The task's own routes answer; the frame around the page gets the least it needs. */
async function open(what: { manyAtOnce?: boolean; lookedAgain?: boolean; chat?: boolean } = {}): Promise<Task> {
  const task: Task = await ask("/test/task", { manyAtOnce: false, lookedAgain: false, chat: false, ...what });
  const company = { id: task.companyId, name: "Example", issuePrefix: "EX" };
  Object.assign(mocks.company, { selectedCompanyId: task.companyId, selectedCompany: company, companies: [company], setSelectedCompanyId: () => {} });
  const frame: Record<string, unknown> = {
    "/api/auth/get-session": { session: { id: "session", userId: task.userId }, user: { id: task.userId, email: "riley@example.test", name: "Riley", image: null }, sentryDsn: null },
    "/api/instance/settings/experimental": { enableStreamlinedUi: true, enableAgentChat: true },
    "/api/workspace-preferences/me": { userId: task.userId, coordinatorWorkspaceEnabled: false, updatedAt: null },
    "/api/cli-auth/me": { source: "session", isInstanceAdmin: false, companyIds: [task.companyId], memberships: [{ companyId: task.companyId, status: "active", membershipRole: "owner" }] },
    [`/api/companies/${task.companyId}/agents`]: [{ id: task.agentId, companyId: task.companyId, name: "Worker", urlKey: "worker", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} }],
    [`/api/companies/${task.companyId}/access/user-directory`]: { users: [] },
  };
  vi.stubGlobal("fetch", (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(input instanceof Request ? input.url : String(input), "http://localhost");
    if (url.pathname.startsWith("/api/issues/")) return realFetch(`${address}${url.pathname}${url.search}`, { method: init?.method, headers: init?.headers, body: init?.body });
    return Promise.resolve(new Response(JSON.stringify(url.pathname in frame ? frame[url.pathname] : url.pathname.includes("/email/tasks/") ? null : []), { headers: { "content-type": "application/json" } }));
  });
  await act(async () => root.render(<QueryClientProvider client={client}><ThemeProvider><ToastProvider><DialogProvider><PanelProvider><BreadcrumbProvider>
    <MemoryRouter initialEntries={[`/EX/issues/${task.identifier}`]}><Routes><Route path="/:companyPrefix/issues/:issueId" element={<IssueDetail />} /></Routes></MemoryRouter>
  </BreadcrumbProvider></PanelProvider></DialogProvider></ToastProvider></ThemeProvider></QueryClientProvider>));
  await shows(() => banner() !== "", "no banner");
  return task;
}

it.each([["a store without any saved files", false, "no other saved files of this organization either", "The task goes on in a new folder."],
  ["many saved folders missing at once", true, "the same happened to other folders on this server within the last hour", "The task goes on from an older save"]] as const)(
  "says that the saved files are missing, and what each way on does, for %s", async (_, manyAtOnce, words, lost) => {
  await open({ manyAtOnce });
  expect(banner()).toContain("Saved files are missing");
  expect(banner()).toContain(words);
  expect(banner()).toContain("Please tell whoever runs this server.");
  expect(banner()).not.toContain("Still not found");
  expect(container.textContent).not.toContain("a problem on our side");
  await shows(() => button("Try again")?.disabled === false, "Try again");
  expect(button("Retry")).toBeUndefined();
  const without = button("Go on without the saved files")!;
  expect(document.getElementById(without.getAttribute("aria-describedby")!)!.textContent).toContain(lost);
  // The notice in the task can be read as well.
  await shows(() => Boolean(container.querySelector('[aria-label="System update: Saved files are missing"]')), "the notice");
}, 60_000);

it("says when the files were last looked for in vain", async () => {
  await open({ lookedAgain: true });
  expect(banner()).toMatch(/Still not found\. Last looked at \d{1,2}:\d{2}/);
}, 60_000);

it.each([["Try again", false, false], ["Go on without the saved files", true, false], ["Try again", false, true], ["Go on without the saved files", true, true]] as const)(
  "asks the server for no more than the button says: %s (gives the files up: %s, in a chat: %s)", async (name, withoutSavedFiles, chat) => {
  const task = await open({ chat });
  await shows(() => button(name)?.disabled === false, name);
  await act(async () => button(name)!.click());
  await vi.waitFor(async () => expect(await ask(`/test/retries/${task.id}`)).toEqual([{ sourceRunId: task.runId, actorSource: "session", withoutSavedFiles }]), { timeout: 30_000, interval: 50 });
}, 60_000);
