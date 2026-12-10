// @vitest-environment jsdom
// The real dialog's draft restore, TanStack refetch and create payload for a saved sandbox size.
import React, { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { expect, it, vi } from "vitest";
import { NewIssueDialog } from "./NewIssueDialog";
import { apiErrorFromResponse } from "../api/api-error";
import { queryKeys } from "../lib/queryKeys";
import { shouldRetryRequest, retryDelayFor } from "../lib/query-client";
import { pendingSendKeyFor } from "../lib/pending-send";

const h = vi.hoisted(() => ({ c: null as any, enqueue: vi.fn(), caps: vi.fn(), defaults: {}, files: [] }));
vi.mock("../context/DialogContext", () => ({ useDialog: () => ({ newIssueOpen: true, newIssueDefaults: h.defaults, closeNewIssue() {} }) }));
vi.mock("../context/CompanyContext", () => ({ useCompany: () => ({ companies: [], selectedCompanyId: "company" }) }));
vi.mock("../context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: true }) }));
vi.mock("../context/ToastContext", () => ({ useToastActions: () => ({ pushToast() {} }) }));
vi.mock("../lib/router", () => ({ useNavigate: () => () => {} }));
vi.mock("../hooks/useDraftOwner", () => ({ useDraftOwner: () => "owner", useDraftOwnerReader: () => () => "owner" }));
vi.mock("../hooks/useStagedIssueFiles", () => ({ useStagedIssueFiles: () => ({ files: h.files, setFiles() {}, restoring: false }) }));
vi.mock("../hooks/useAccountBoundMutation", () => ({ useAccountBoundMutation: () => ({ reset() {} }) }));
vi.mock("../hooks/useBackgroundSubmitQueue", () => ({ useBackgroundSubmitQueue: () => ({ rejected: [], enqueue: h.enqueue }) }));
vi.mock("../hooks/useStreamlinedUiEnabled", () => ({ useStreamlinedUiEnabled: () => ({ enabled: true }) }));
vi.mock("../hooks/useCoordinatorWorkspaceEnabled", () => ({ useCoordinatorWorkspaceEnabled: () => ({ enabled: false }) }));
vi.mock("../hooks/useProjectOrder", () => ({ useProjectOrder: ({ projects }: any) => ({ orderedProjects: projects }) }));
vi.mock("@/hooks/useWorkspaceIsolationControls", () => ({ useWorkspaceIsolationControls: () => ({ visible: false }) }));
vi.mock("./primary-agent/PrimaryAgentPresentation", () => ({ usePrimaryAgentPresentation: () => null }));
vi.mock("../api/environments", () => ({ environmentsApi: { capabilities: h.caps } }));
// The real mobile Add menu, size chip and dialog details; the rest of the composer is left out.
vi.mock("./task-chat/TaskChatComposer", async () => {
  const { ComposerAddMenu, ComposerSandboxChip } = await import("./task-chat/ComposerAddMenu");
  return { TaskChatComposer: (props: any) => {
    h.c = props.creation;
    const sandbox = props.creation.sandbox;
    return <>{props.creation.details}<ComposerAddMenu mobile mode="standard" onAttachFile={() => {}} sandbox={sandbox} />
      {sandbox?.value ? <ComposerSandboxChip size={sandbox.value} refused={sandbox.refused} onRemove={() => sandbox.onChange(undefined)} /> : null}</>;
  } };
});
vi.mock("./task-chat/ComposerWorktreePicker", () => ({ ComposerWorktreePicker: () => null }));
vi.mock("./task-chat/presentation-mode", () => ({ TaskChatPresentationProvider: ({ children }: any) => children }));
vi.mock("./InlineEntitySelector", () => ({ InlineEntitySelector: () => null }));
vi.mock("../pages/secrets/MissingUserSecretsBanner", () => ({ MissingUserSecretsBanner: () => null }));

const pause = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
const sizes = (list: string[]) => ({ sandboxProvider: "boat", sandboxProviders: { boat: { configSchema: { "x-paperclip-task-sandbox-sizes": list } } } });

// A saved Large is shown, sent and saved as one value; only a definite refusal holds Create, and removing the chip is the way out.
it.each(["archived", "removed", "healthy", "cold-valid", "read-500-active"])("keeps a saved Large visible and sends what it shows: %s", async (arm) => {
  h.enqueue.mockClear(); h.caps.mockReset(); localStorage.clear(); document.body.innerHTML = "";
  const qc = new QueryClient({ defaultOptions: { queries: { retry: shouldRetryRequest, retryDelay: retryDelayFor, staleTime: 30_000, gcTime: 300_000, refetchOnWindowFocus: true } } });
  const key = [...queryKeys.environments.capabilities("company"), "a"];
  for (const [k, v] of [[queryKeys.projects.list("company", { includeArchived: true }), []], [queryKeys.issues.mentionPool("company"), []], [queryKeys.agents.list("company"), []], [queryKeys.auth.session, {}], [queryKeys.access.companyUserDirectory("company"), { users: [] }], [queryKeys.instance.experimentalSettings, {}]] as const) qc.setQueryData(k, v);
  h.caps.mockResolvedValue(sizes(["small", "large"]));
  const draftKey = pendingSendKeyFor("paperclip:issue-draft", "owner");
  localStorage.setItem(draftKey, JSON.stringify({ title: "Review draft", description: "review body", assigneeValue: "agent:a", status: "backlog", priority: "medium", projectId: "" }));
  const mount = async () => { const root = createRoot(document.body.appendChild(document.createElement("div"))); await act(async () => root.render(<QueryClientProvider client={qc}><NewIssueDialog /></QueryClientProvider>)); return root; };
  const chip = () => document.querySelector<HTMLButtonElement>("[data-testid=composer-sandbox-chip]");
  const sent = () => h.enqueue.mock.calls.map(call => call[0]?.data?.executionWorkspaceSettings?.sandboxSize ?? null);

  let root = await mount();
  await vi.waitFor(() => expect(h.c.sandbox?.options).toContain("large"));
  await act(async () => document.querySelector<HTMLButtonElement>('[aria-label="Add to composer"]')!.click());
  await act(async () => { const select = document.querySelector("select")!; select.value = "large"; select.dispatchEvent(new Event("change", { bubbles: true })); });
  await vi.waitFor(() => expect(JSON.parse(localStorage.getItem(draftKey)!).sandboxSize).toBe("large"), { timeout: 2500 });
  await act(async () => root.unmount());

  if (arm === "cold-valid") { qc.removeQueries({ queryKey: key }); h.caps.mockImplementation(async () => { await pause(1000); return sizes(["small", "large"]); }); }
  else {
    qc.setQueryData(key, sizes(["small", "large"]), { updatedAt: Date.now() - 31_000 });
    if (arm === "archived") h.caps.mockRejectedValue(apiErrorFromResponse(new Response(null, { status: 422 }), { error: "Environment is archived." }));
    if (arm === "removed") h.caps.mockResolvedValue(sizes(["small"]));
    if (arm === "read-500-active") h.caps.mockRejectedValue(apiErrorFromResponse(new Response(null, { status: 500 }), { error: "Catalog read failed" }));
  }
  h.caps.mockClear();
  root = await mount();
  await vi.waitFor(() => expect(h.caps).toHaveBeenCalledWith("company", "a"));
  if (arm !== "cold-valid") await vi.waitFor(() => expect(qc.getQueryState(key)?.fetchStatus).toBe("idle"), { timeout: 40_000 });
  await act(async () => { await pause(100); });
  if (arm === "cold-valid") expect(qc.getQueryState(key)?.status).toBe("pending");
  expect(chip()?.textContent).toBe("Large");
  const refused = arm === "archived" || arm === "removed";
  expect(h.c.submitDisabled).toBe(refused);
  expect(chip()!.getAttribute("aria-invalid")).toBe(refused ? "true" : null);
  const alert = [...document.querySelectorAll("[role=alert]")].map(node => node.textContent).join(" ");
  if (arm === "archived") expect(alert).toContain("Large sandbox isn't available for this agent. Environment is archived. Remove it or choose another agent.");
  if (arm === "removed") expect(alert).toContain("Their environment doesn't offer this size.");
  if (!refused) expect(alert).toBe("");
  if (arm === "removed") {
    await act(async () => document.querySelector<HTMLButtonElement>('[aria-label="Add to composer"]')!.click());
    expect(document.querySelector("select")!.value).toBe("large");
    await act(async () => document.querySelector<HTMLButtonElement>('[aria-label="Close Add menu"]')!.click());
  }

  await act(async () => h.c.onSubmit("review body", "standard", null));
  if (refused) {
    expect(sent()).toEqual([]);
    await act(async () => chip()!.click());
    expect(chip()).toBeNull();
    expect(h.c.submitDisabled).toBe(false);
    await vi.waitFor(() => expect(JSON.parse(localStorage.getItem(draftKey)!).sandboxSize).toBeUndefined(), { timeout: 2500 });
    await act(async () => h.c.onSubmit("review body", "standard", null));
    expect(sent()).toEqual([null]);
  } else expect(sent()).toEqual(["large"]);
  await act(async () => root.unmount()); qc.clear();
}, 50_000);
