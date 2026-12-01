// @vitest-environment jsdom
import { sampleHarnesses } from "@/test-support/harness-availability";

import { useState } from "react";
import { MemoryRouter } from "react-router-dom";
import { createRoot, type Root } from "react-dom/client";
import { flushSync } from "react-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Agent, Environment, UserSecretDefinition } from "@paperclipai/shared";
import { getEnvironmentCapabilities } from "@paperclipai/shared";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ToastProvider } from "../context/ToastContext";
import { AgentConfigForm, AdapterLoginPanel, ModelDropdown, subtractPersistedOverlay, type AdapterLoginDescriptor } from "./AgentConfigForm";
import { AgentLifecycleStatus, useAgentLifecycleStatus } from "./AgentLifecycleStatus";
import { queryKeys } from "../lib/queryKeys";
import { isBlockedFromReplay } from "@/lib/analytics/replay-recording.test-utils";
import { defaultCreateValues } from "./agent-config-defaults";
import { buildNewAgentHirePayload } from "../lib/new-agent-hire-payload";
import { ApiError } from "../api/client";
import { aiConnectionsApi } from "../api/ai-connections";
import * as ConnectionField from "./ai-connections/AiConnectionField";
import { CodexLocalConfigFields } from "../adapters/codex-local/config-fields";
import type { AdapterConfigFieldsProps } from "../adapters/types";
import { buildClaudeLocalConfig } from "@paperclipai/adapter-claude-local/ui";
import { DEFAULT_CODEX_LOCAL_MODEL } from "@paperclipai/adapter-codex-local";
import { ConfigurationTab } from "../pages/AgentDetail";
import { ConfigurationTab as ClassicConfigurationTab } from "../pages/AgentDetail.production";

const mockAgentsApi = vi.hoisted(() => ({
  get: vi.fn(),
  adapterModels: vi.fn(),
  detectModel: vi.fn(),
  list: vi.fn(),
  testEnvironment: vi.fn(),
  qualifyRunner: vi.fn(),
  startAdapterAuthLogin: vi.fn(),
  getAdapterAuthLoginStatus: vi.fn(),
  getActiveAdapterAuthLoginSession: vi.fn(),
  cancelAdapterAuthLogin: vi.fn(),
  startClaudeSetupTokenLogin: vi.fn(),
  getClaudeSetupTokenLoginStatus: vi.fn(),
  getActiveClaudeSetupTokenLoginSession: vi.fn(),
  getClaudeSetupTokenLoginPrompt: vi.fn(),
  submitClaudeSetupTokenBrowserCode: vi.fn(),
  completeClaudeSetupTokenLogin: vi.fn(),
  cancelClaudeSetupTokenLogin: vi.fn(),
  getClaudeOAuthTokenStatus: vi.fn(),
}));

// The default resume read for a test that does not exercise resume: no active
// session for the caller.
function noActiveSession() {
  return Promise.reject(
    new ApiError("Adapter login session not found", 404, { error: "Adapter login session not found" }),
  );
}

const mockClipboard = vi.hoisted(() => ({
  copyTextToClipboard: vi.fn(),
}));

const mockEnvironmentsApi = vi.hoisted(() => ({
  list: vi.fn(),
  capabilities: vi.fn(),
  probe: vi.fn(),
}));

const mockInstanceSettingsApi = vi.hoisted(() => ({
  get: vi.fn(),
  getExperimental: vi.fn(),
  getGeneral: vi.fn(),
}));

const mockSecretsApi = vi.hoisted(() => ({
  list: vi.fn(),
  listProposals: vi.fn(),
  listUserSecretDefinitions: vi.fn(async () => [] as unknown[]),
}));

vi.mock("../api/agents", () => ({
  agentsApi: mockAgentsApi,
}));

vi.mock("../api/grokBot", () => ({
  grokBotApi: {
    connection: async () => ({ enabled: true, canConfigureConnection: true, binding: null }),
  },
}));

const mockAdaptersApi = vi.hoisted(() => ({ list: vi.fn(async () => [{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "legacy" }]) }));
vi.mock("../api/adapters", () => ({ adaptersApi: mockAdaptersApi }));

vi.mock("../api/environments", () => ({
  environmentsApi: mockEnvironmentsApi,
}));

vi.mock("../api/instanceSettings", () => ({
  instanceSettingsApi: mockInstanceSettingsApi,
}));

vi.mock("../api/secrets", () => ({
  secretsApi: mockSecretsApi,
}));

vi.mock("../lib/clipboard", () => ({
  copyTextToClipboard: mockClipboard.copyTextToClipboard,
}));

vi.mock("../context/CompanyContext", () => ({
  useCompany: () => ({
    companies: [{ id: "company-1", name: "Paperclip", issuePrefix: "CO" }],
    selectedCompanyId: "company-1",
    selectedCompany: { id: "company-1", name: "Paperclip", issuePrefix: "CO" },
    selectionSource: "bootstrap",
    loading: false,
    error: null,
    setSelectedCompanyId: vi.fn(),
    reloadCompanies: vi.fn(),
    createCompany: vi.fn(),
  }),
}));

vi.mock("../adapters", () => ({
  getUIAdapter: (type: string) => ({
    type,
    label: type === "hermes_gateway" ? "Hermes Gateway" : "Codex",
    // The stand-in also records the two gates the form resolves for every
    // adapter, so a test can assert the plumbing without rendering a real
    // adapter's fields.
    ConfigFields: (props: AdapterConfigFieldsProps) => {
      if (type === "paperclip_runner") return <CodexLocalConfigFields {...props} />;
      const { adapterType, hideInstructionsFile, managedSandboxOnly } = props;
      return adapterType === "hermes_gateway"
        ? <div data-testid="hermes-gateway-config-fields">Hermes Gateway fields</div>
        : (
          <div
            data-testid="adapter-config-fields"
            data-hide-instructions-file={String(hideInstructionsFile === true)}
            data-managed-sandbox-only={String(managedSandboxOnly === true)}
          />
        );
    },
    buildAdapterConfig: (values: { model?: string }) => ({
      model: values.model || undefined,
    }),
    parseStdoutLine: () => [],
  }),
}));

// The projected login capability per adapter type. The server projects these
// safe scalar fields. `codex_local` drives the displayed-code panel; `claude_local`
// drives the submitted-browser-code panel. A test overrides this map to add a
// third adapter with a projected login capability.
const mockLoginProjections = vi.hoisted(
  () =>
    new Map<string, { panelMode: string; timeoutPolicy: string }>([
      ["codex_local", { panelMode: "displayed_code", timeoutPolicy: "caller_bounded" }],
      ["grok_local", { panelMode: "displayed_code", timeoutPolicy: "caller_bounded" }],
      ["claude_local", { panelMode: "submitted_browser_code", timeoutPolicy: "fixed" }],
      // A third adapter, not a built-in, with a projected displayed-code login.
      ["vendor_local", { panelMode: "displayed_code", timeoutPolicy: "caller_bounded" }],
      // A non-built-in adapter with a submitted-browser-code login. Every login
      // runs on a real pseudo-terminal, so the gate requires the provider pty
      // capability from the login capability, not the adapter name.
      ["pty_vendor_local", { panelMode: "submitted_browser_code", timeoutPolicy: "fixed" }],
    ]),
);

vi.mock("../adapters/use-adapter-capabilities", () => ({
  useAdapterCapabilities: () => (adapterType: string) => {
    const login = mockLoginProjections.get(adapterType);
    return adapterType === "hermes_gateway"
      ? {
          supportsInstructionsBundle: false,
          supportsSkills: false,
          supportsLocalAgentJwt: false,
          requiresMaterializedRuntimeSkills: false,
          supportsAcp: false,
        }
      : {
          supportsInstructionsBundle: true,
          supportsSkills: true,
          supportsLocalAgentJwt: true,
          requiresMaterializedRuntimeSkills: false,
          supportsAcp: true,
          ...(login ? { login } : {}),
        };
  },
}));

vi.mock("../adapters/use-disabled-adapters", () => ({
  useDisabledAdaptersSync: () => [],
}));

vi.mock("./MarkdownEditor", () => ({
  MarkdownEditor: ({
    value,
    onChange,
    placeholder,
  }: {
    value: string;
    onChange: (value: string) => void;
    placeholder?: string;
  }) => (
    <textarea
      aria-label={placeholder ?? "Markdown"}
      value={value}
      onChange={(event) => onChange(event.currentTarget.value)}
    />
  ),
}));

// eslint-disable-next-line @typescript-eslint/no-explicit-any
(globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

async function act(callback: () => void | Promise<void>) {
  let result: void | Promise<void> = undefined;
  flushSync(() => {
    result = callback();
  });
  await result;
}

async function flushReact() {
  await act(async () => {
    for (let i = 0; i < 4; i += 1) {
      await Promise.resolve();
      await new Promise((resolve) => window.setTimeout(resolve, 0));
    }
  });
}

function makeAgent(overrides: Partial<Agent> = {}): Agent {
  return {
    id: "agent-1",
    companyId: "company-1",
    name: "Cody",
    role: "Engineer",
    title: null,
    icon: null,
    status: "idle",
    reportsTo: null,
    capabilities: null,
    adapterType: "codex_local",
    adapterConfig: {},
    runtimeConfig: {},
    defaultEnvironmentId: null,
    contextMode: "thin",
    budgetMonthlyCents: 0,
    spentMonthlyCents: 0,
    permissions: {},
    lastHeartbeatAt: null,
    metadata: null,
    createdAt: new Date(0),
    updatedAt: new Date(0),
    ...overrides,
  } as Agent;
}

function makeEnvironment(overrides: Partial<Environment>): Environment {
  return {
    id: "env-1",
    name: "Local",
    description: null,
    driver: "local",
    status: "active",
    config: {},
    envVars: {},
    metadata: null,
    createdAt: new Date(0),
    updatedAt: new Date(0),
    ...overrides,
  };
}

function setInputValue(input: HTMLInputElement, value: string) {
  const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set;
  setter?.call(input, value);
  input.dispatchEvent(new Event("input", { bubbles: true }));
}

function daytonaEnvironments() {
  return [
    makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    makeEnvironment({
      id: "sandbox-1",
      name: "Daytona",
      driver: "sandbox",
      config: { provider: "daytona" },
    }),
  ];
}

function e2bEnvironments() {
  return [
    makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    makeEnvironment({
      id: "sandbox-1",
      name: "E2B",
      driver: "sandbox",
      config: { provider: "e2b" },
    }),
  ];
}

function renderFormView(root: Root, queryClient: QueryClient, children: Parameters<Root["render"]>[0]) {
  root.render(
    <QueryClientProvider client={queryClient}>
      <ToastProvider>
        <TooltipProvider>{children}</TooltipProvider>
      </ToastProvider>
    </QueryClientProvider>,
  );
}

function createFormQueryClient() {
  return new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });
}

async function renderForm(
  environments: Environment[],
  agentOverrides: Partial<Agent> = {},
  options: {
    showAdapterTestEnvironmentButton?: boolean;
    showAdapterTypeField?: boolean;
    compactTestFeedback?: boolean;
    content?: "configuration" | "secrets";
    environmentVariablesPlacement?: "configuration" | "secrets";
    hideInlineSave?: boolean;
    onDirtyChange?: (dirty: boolean) => void;
    onSaveActionChange?: (save: (() => void) | null) => void;
    onCancelActionChange?: (cancel: (() => void) | null) => void;
    cloud?: boolean;
    cachedEnvironments?: Environment[];
  } = {},
) {
  mockEnvironmentsApi.list.mockResolvedValue(environments);

  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  const onSave = vi.fn();
  const queryClient = createFormQueryClient();
  if (options.cloud) queryClient.setQueryData(queryKeys.health, { status: "ok", cloud: { managed: true, availableHarnesses: sampleHarnesses } });
  if (options.cachedEnvironments) queryClient.setQueryData(queryKeys.environments.list("company-1"), options.cachedEnvironments);

  await act(async () => {
    renderFormView(root, queryClient,
      <AgentConfigForm
        mode="edit"
        agent={makeAgent(agentOverrides)}
        onSave={onSave}
        hidePromptTemplate
        compactTestFeedback={options.compactTestFeedback}
        content={options.content}
        environmentVariablesPlacement={options.environmentVariablesPlacement}
        hideInlineSave={options.hideInlineSave}
        onDirtyChange={options.onDirtyChange}
        onSaveActionChange={options.onSaveActionChange}
        onCancelActionChange={options.onCancelActionChange}
        showAdapterTypeField={options.showAdapterTypeField ?? false}
        showAdapterTestEnvironmentButton={options.showAdapterTestEnvironmentButton ?? false}
      />
    );
  });

  await flushReact();
  return { container, root, onSave };
}

async function renderCreateForm(
  environments: Environment[],
  valueOverrides: Partial<typeof defaultCreateValues> = {},
  options: { showAdapterTestEnvironmentButton?: boolean } = {},
) {
  mockEnvironmentsApi.list.mockResolvedValue(environments);

  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  const queryClient = createFormQueryClient();

  const values = {
    ...defaultCreateValues,
    adapterType: "codex_local",
    ...valueOverrides,
  };
  const onChange = vi.fn();

  await act(async () => {
    renderFormView(root, queryClient,
      <AgentConfigForm
        mode="create"
        values={values}
        onChange={onChange}
        hidePromptTemplate
        showAdapterTypeField={false}
        showAdapterTestEnvironmentButton={options.showAdapterTestEnvironmentButton ?? false}
      />
    );
  });

  await flushReact();
  return { container, root, onChange };
}

const AUTH_MISSING_RESULT = {
  adapterType: "codex_local",
  status: "fail",
  checks: [
    {
      code: "adapter_auth_missing",
      level: "error",
      message: "The sandbox has no ready authentication.",
    },
  ],
  testedAt: new Date(0).toISOString(),
};

const VENDOR_AUTH_MISSING_RESULT = {
  adapterType: "vendor_local",
  status: "fail",
  checks: [
    {
      code: "adapter_auth_missing",
      level: "error",
      message: "The sandbox has no ready authentication.",
    },
  ],
  testedAt: new Date(0).toISOString(),
};

const GROK_AUTH_MISSING_RESULT = {
  adapterType: "grok_local",
  status: "warn",
  checks: [
    {
      code: "grok_hello_probe_auth_required",
      level: "warn",
      message: "Grok CLI could not answer the hello probe because authentication is missing.",
    },
    {
      code: "adapter_auth_missing",
      level: "warn",
      message: "This environment has no ready authentication for this adapter.",
    },
  ],
  testedAt: new Date(0).toISOString(),
};

const PTY_VENDOR_AUTH_MISSING_RESULT = {
  adapterType: "pty_vendor_local",
  status: "fail",
  checks: [
    {
      code: "adapter_auth_missing",
      level: "error",
      message: "The sandbox has no ready authentication.",
    },
  ],
  testedAt: new Date(0).toISOString(),
};

const CLAUDE_AUTH_MISSING_RESULT = {
  adapterType: "claude_local",
  status: "warn",
  checks: [
    {
      code: "claude_hello_probe_auth_required",
      level: "warn",
      message: "Claude CLI is installed, but login is required.",
    },
    {
      code: "adapter_auth_missing",
      level: "warn",
      message: "The sandbox has no ready authentication for this adapter.",
    },
  ],
  testedAt: new Date(0).toISOString(),
};

// The provider capabilities the form fetches. Daytona advertises the
// setup-token login capability; E2B does not. The Claude login panel shows only
// for a provider with the capability.
const SANDBOX_CAPABILITIES = getEnvironmentCapabilities(["claude_local", "codex_local"], {
  sandboxProviders: {
    daytona: { supportsLoginPty: true, displayName: "Daytona" },
    e2b: { supportsLoginPty: false, displayName: "E2B" },
  },
});

function findButton(container: HTMLElement, label: string) {
  return Array.from(container.querySelectorAll("button")).find(
    (button) => button.textContent?.trim() === label,
  );
}

function findByAriaLabel(container: HTMLElement, label: string) {
  return container.querySelector<HTMLElement>(`[aria-label="${label}"]`);
}

async function renderCodexSandbox(agentOverrides: Partial<Agent> = {}) {
  return renderForm(
    daytonaEnvironments(),
    { defaultEnvironmentId: "sandbox-1", ...agentOverrides },
    { showAdapterTestEnvironmentButton: true },
  );
}

// A third adapter, not a built-in, in a sandbox environment. Its projected login
// capability drives the login affordance and the displayed-code panel. The
// provider advertises the login pseudo-terminal capability the login needs.
async function renderVendorSandbox(agentOverrides: Partial<Agent> = {}) {
  return renderForm(
    daytonaEnvironments(),
    { adapterType: "vendor_local", defaultEnvironmentId: "sandbox-1", ...agentOverrides },
    { showAdapterTestEnvironmentButton: true },
  );
}

// A Grok agent in a sandbox environment. Its projected login capability
// drives the login affordance and the displayed-code panel, the same as
// Codex. The provider advertises the login pseudo-terminal capability the
// login needs.
async function renderGrokSandbox(agentOverrides: Partial<Agent> = {}) {
  return renderForm(
    daytonaEnvironments(),
    { adapterType: "grok_local", defaultEnvironmentId: "sandbox-1", ...agentOverrides },
    { showAdapterTestEnvironmentButton: true },
  );
}

async function renderClaudeSandbox(agentOverrides: Partial<Agent> = {}) {
  return renderForm(
    daytonaEnvironments(),
    { adapterType: "claude_local", defaultEnvironmentId: "sandbox-1", ...agentOverrides },
    { showAdapterTestEnvironmentButton: true },
  );
}

async function renderCreateClaudeSandbox(
  valueOverrides: Partial<typeof defaultCreateValues> = {},
) {
  return renderCreateForm(
    daytonaEnvironments(),
    { adapterType: "claude_local", defaultEnvironmentId: "sandbox-1", ...valueOverrides },
    { showAdapterTestEnvironmentButton: true },
  );
}

// A create-mode harness that holds the form values in React state. A value
// patch from the form (a login claim, an environment change) updates the props,
// so the form re-runs its effects against the new state. The fixed-values
// `renderCreateForm` harness cannot show the environment-change reset, because
// its `values` prop never changes. `valuesRef` exposes the current merged
// values to the test.
async function renderStatefulCreateClaudeSandbox(environments: Environment[]) {
  mockEnvironmentsApi.list.mockResolvedValue(environments);

  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  const queryClient = createFormQueryClient();

  const valuesRef: { current: typeof defaultCreateValues } = {
    current: {
      ...defaultCreateValues,
      adapterType: "claude_local",
      defaultEnvironmentId: "sandbox-1",
    },
  };

  function Harness() {
    const [values, setValues] = useState(valuesRef.current);
    valuesRef.current = values;
    return (
      <AgentConfigForm
        mode="create"
        values={values}
        onChange={(patch) => setValues((prev) => ({ ...prev, ...patch }))}
        hidePromptTemplate
        showAdapterTypeField={false}
        showAdapterTestEnvironmentButton
      />
    );
  }

  await act(async () => {
    renderFormView(root, queryClient, <Harness />);
  });

  await flushReact();
  return { container, root, valuesRef };
}

async function environmentOptions(container: HTMLElement) {
  const picker = container.querySelector('[aria-label="Environment override"]');
  expect(picker).not.toBeNull();
  await clickElement(picker);
  const options = document.body.querySelector('[role="listbox"][aria-label="Environment override"]');
  expect(options).not.toBeNull();
  return options!;
}

async function selectEnvironment(container: HTMLElement, environmentId: string) {
  const options = await environmentOptions(container);
  const option = options.querySelector(`[role="option"][data-value="${environmentId}"]`);
  expect(option).not.toBeNull();
  await clickElement(option);
}

async function clickByText(container: HTMLElement, label: string) {
  const button = findButton(container, label);
  await act(async () => {
    button?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
  });
  await flushReact();
}

async function clickElement(element: Element | null | undefined) {
  await act(async () => {
    element?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
  });
  await flushReact();
}

async function runTest(container: HTMLElement) {
  await clickByText(container, "Test");
}

async function startLogin(container: HTMLElement) {
  await clickByText(container, "Sign in");
  await flushReact();
}

// Flush React effects and pending promises until a condition holds. The Claude
// login chains a start, a status poll, and a completion read, so a single flush
// does not settle every state transition.
async function flushUntil(check: () => boolean, timeoutMs = 4000) {
  const start = Date.now();
  while (!check()) {
    if (Date.now() - start > timeoutMs) break;
    await flushReact();
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  await flushReact();
}


import { AdapterTypeDropdown } from "./AgentConfigForm";
import { OnboardingSignInMark } from "./AdapterLoginChrome";
import { createAppQueryClient } from "../lib/query-client";
import type { ConnectivityStore } from "../lib/connectivity";

describe("AgentConfigForm session replay masking", () => {
  let roots: Root[] = [];

  it.each(["paperclip", "legacy"] as const)("uses the resolved %s Claude form to preserve the correct turn limit", async defaultRunner => {
    mockAdaptersApi.list.mockResolvedValue([{ type: "claude_local", supportedRunners: defaultRunner === "paperclip" ? ["paperclip", "legacy"] : ["legacy"], defaultRunner }]);
    try {
      const values = { ...defaultCreateValues, adapterType: "claude_local", runner: "auto" as const };
      const result = await renderCreateForm([], values);
      roots.push(result.root);
      expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
      expect(result.container.querySelector('[data-config-section="configuration"]')?.textContent?.includes("Advanced")).toBe(defaultRunner === "legacy");
      const resolved = result.onChange.mock.calls.reduce((current, [patch]) => ({ ...current, ...patch }), values);
      expect(resolved.resolvedRunner).toBe(defaultRunner);
      const config = buildClaudeLocalConfig(resolved);
      if (defaultRunner === "legacy") expect(config.maxTurnsPerRun).toBe(1000);
      else expect(config).not.toHaveProperty("maxTurnsPerRun");
      expect(config).not.toHaveProperty("resolvedRunner");
    } finally { mockAdaptersApi.list.mockResolvedValue([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "legacy" }]); }
  });


  it("carries a selected native Claude permission through the ordinary creation builder", async () => {
    mockAdaptersApi.list.mockResolvedValue([{ type: "claude_local", supportedRunners: ["paperclip", "legacy"], defaultRunner: "paperclip" }]);
    try {
      const values = { ...defaultCreateValues, adapterType: "claude_local", runner: "auto" as const };
      const result = await renderCreateForm([], values);
      roots.push(result.root);
      await clickElement(result.container.querySelector('[aria-label="Permission mode"]'));
      const deny = [...document.querySelectorAll<HTMLElement>('[role="option"]')].find(option => option.textContent === "Deny all");
      expect(deny).toBeTruthy();
      await clickElement(deny);
      const resolved = result.onChange.mock.calls.reduce((current, [patch]) => ({ ...current, ...patch }), values);
      expect(buildClaudeLocalConfig(resolved)).toMatchObject({ acpxPermissionMode: "deny-all" });
    } finally { mockAdaptersApi.list.mockResolvedValue([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "legacy" }]); }
  });

  it("keeps an explicit Codex draft policy until a harness reset clears it", async () => {
    mockEnvironmentsApi.list.mockResolvedValue([]);
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
    let current = { ...defaultCreateValues, adapterType: "codex_local", runner: "auto" as const,
      dangerouslyBypassSandbox: false, codexLegacySandboxBypass: false };
    function Fixture() {
      const [values, setValues] = useState<typeof defaultCreateValues>(current);
      current = values as typeof current;
      return <AgentConfigForm mode="create" values={values}
        onChange={patch => setValues(prev => ({ ...prev, ...patch }))} showAdapterTypeField hidePromptTemplate />;
    }
    try {
      await act(async () => root.render(<QueryClientProvider client={queryClient}><ToastProvider><TooltipProvider>
        <Fixture />
      </TooltipProvider></ToastProvider></QueryClientProvider>));
      await flushReact();
      expect(current.codexLegacySandboxBypass).toBe(false);
      for (const harness of ["claude_local", "codex_local"]) {
        await clickElement(container.querySelector('[aria-label="Harness"]'));
        await clickElement(document.querySelector(`[role="option"][data-value="${harness}"]`));
        await flushReact();
        expect(current.adapterType).toBe(harness);
        expect(current).toHaveProperty("codexLegacySandboxBypass", undefined);
      }
    } finally {
      await act(async () => root.unmount());
      container.remove();
    }
  });

  it.each(["codex_local", "paperclip_runner"])("keeps a saved %s runner during unrelated edits", async adapterType => {
    const adapterConfig = { model: "gpt-5.6-sol", ...(adapterType === "paperclip_runner" ? { provider: "codex", reasoningEffort: "high" } : { modelReasoningEffort: "high" }) };
    const result = await renderForm([], { adapterType, adapterConfig }, { showAdapterTypeField: true });
    roots.push(result.root);
    expect(result.container.querySelector('[aria-label="Harness"]')?.textContent).toContain("Codex");
    expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
    if (adapterType === "codex_local") {
      await clickByText(result.container, "Advanced");
      const labels = [...result.container.querySelectorAll("label")].map(label => label.textContent?.trim());
      expect(labels).toContain("Command");
      expect(labels).toContain("Extra args (comma-separated)");
    }
    await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Renamed Cody"));
    await flushReact();
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ name: "Renamed Cody" });
  });

  it.each([
    { harness: "claude_local", label: "Claude", profile: { provider: "acpx", acpxAgent: "claude" } },
    { harness: "pi_local", label: "Pi", profile: { provider: "acpx", acpxAgent: "pi" } },
    { harness: "codex_local", label: "Codex", profile: { provider: "codex" } },
    { harness: "opencode_local", label: "OpenCode", profile: { provider: "opencode" } },
  ])("uses only Harness to choose $label for new and saved native agents", async ({ harness, label, profile }) => {
    mockAdaptersApi.list.mockResolvedValue([{ type: harness, supportedRunners: ["paperclip", "legacy"], defaultRunner: "paperclip" }]);
    const created = await renderCreateForm([], { adapterType: harness, runner: "auto" });
    roots.push(created.root);
    expect(created.container.querySelector('[aria-label="ACP agent"]')).toBeNull();
    if (harness === "pi_local") expect(created.container.querySelector('[aria-label="Pi thinking level"]')).not.toBeNull();

    const edited = await renderForm([], { adapterType: "paperclip_runner", adapterConfig: profile }, { showAdapterTypeField: true });
    roots.push(edited.root);
    expect(edited.container.querySelector('[aria-label="Harness"]')?.textContent).toContain(label);
    expect(edited.container.querySelector('[aria-label="ACP agent"]')).toBeNull();
    if (harness === "pi_local") expect(edited.container.querySelector('[aria-label="Pi thinking level"]')).not.toBeNull();
    await act(async () => setInputValue(edited.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Renamed agent"));
    await flushReact();
    await clickByText(edited.container, "Save");
    expect(edited.onSave).toHaveBeenCalledWith({ name: "Renamed agent" });
  });

  it.each([
    { adapterType: "process", label: "Process", adapterConfig: { command: "node", args: ["worker.js"] } },
    { adapterType: "http", label: "HTTP", adapterConfig: { url: "https://example.com/agent" } },
  ])("omits coming-soon options but preserves a saved $label agent", async ({ adapterType, label, adapterConfig }) => {
    const result = await renderForm([], { adapterType, adapterConfig }, { showAdapterTypeField: true });
    roots.push(result.root);
    expect(result.container.querySelector('[aria-label="Harness"]')?.textContent).toContain(label);
    await clickElement(result.container.querySelector('[aria-label="Harness"]'));
    const options = document.querySelector('[role="listbox"][aria-label="Harness"]');
    expect(options).not.toBeNull();
    const values = Array.from(options!.querySelectorAll('[role="option"]'), option => option.getAttribute("data-value"));
    expect(values).toEqual(expect.arrayContaining(["claude_local", "codex_local", "opencode_local", "pi_local"]));
    expect(values).not.toContain("process");
    expect(values).not.toContain("http");
    expect(options!.textContent).not.toContain("Coming soon");
    await clickElement(result.container.querySelector('[aria-label="Harness"]'));
    await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Renamed saved agent"));
    await flushReact();
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ name: "Renamed saved agent" });
  });

  it.each(["codex_local", "claude_local", "grok_local"])("upgrades a saved %s in one click with pending edits", async adapterType => {
    mockAdaptersApi.list.mockResolvedValueOnce([{ type: adapterType, supportedRunners: ["legacy", "paperclip"], defaultRunner: "paperclip" }]);
    const result = await renderForm([], { adapterType, adapterConfig: { model: "existing-model", effort: "high" } });
    roots.push(result.root);
    expect(result.container.textContent).toContain("Upgrade to Paperclip Runner");
    await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Renamed agent"));
    await flushReact();
    await clickByText(result.container, "Upgrade runner");
    expect(result.onSave).toHaveBeenCalledWith({ name: "Renamed agent", runner: "paperclip" });
  });

  it.each(["paperclip_runner", "gemini_local"])("does not offer an upgrade for %s", async adapterType => {
    const result = await renderForm([], { adapterType });
    roots.push(result.root);
    expect(result.container.textContent).not.toContain("Upgrade runner");
  });

  it("includes an uncommitted environment variable draft in an upgrade", async () => {
    mockAdaptersApi.list.mockResolvedValueOnce([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "paperclip" }]);
    const result = await renderForm([], { adapterConfig: { model: "gpt-5.4" } }, { environmentVariablesPlacement: "configuration" });
    roots.push(result.root);
    await clickByText(result.container, "Add variable");
    await act(async () => {
      setInputValue(result.container.querySelector<HTMLInputElement>('input[aria-label="Variable name"]')!, "MIGRATION_MARKER");
      setInputValue(result.container.querySelector<HTMLInputElement>('input[aria-label="Variable value"]')!, "kept");
    });
    await flushReact();
    await clickByText(result.container, "Upgrade runner");
    expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({ runner: "paperclip", replaceAdapterConfig: true,
      adapterConfig: { model: "gpt-5.4", env: { MIGRATION_MARKER: { type: "plain", value: "kept" } } },
    }));
  });

  it("keeps failed upgrades editable and allows retry", async () => {
    mockAdaptersApi.list.mockResolvedValueOnce([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "paperclip" }]);
    const result = await renderForm([]);
    roots.push(result.root);
    result.onSave.mockRejectedValueOnce(new Error("Paperclip Runner cannot honor these settings: extraArgs."));
    await clickByText(result.container, "Upgrade runner");
    expect(result.container.querySelector('[role="alert"]')?.textContent).toContain("extraArgs");
    expect(result.onSave).toHaveBeenLastCalledWith({ runner: "paperclip" });
    await clickByText(result.container, "Upgrade runner");
    expect(result.onSave).toHaveBeenCalledTimes(2);
    expect(result.container.querySelector('[role="alert"]')).toBeNull();
  });

  it("does not show an earlier agent's upgrade result after navigation", async () => {
    mockAdaptersApi.list.mockResolvedValueOnce([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "paperclip" }]);
    let finishUpgrade!: () => void;
    let changeAgent!: () => void;
    const save = vi.fn(() => new Promise<void>(resolve => { finishUpgrade = resolve; }));
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    function Fixture() {
      const [agent, setAgent] = useState(() => makeAgent());
      changeAgent = () => setAgent(makeAgent({ id: "agent-2", name: "Another agent" }));
      return <AgentConfigForm mode="edit" agent={agent} onSave={save} hidePromptTemplate />;
    }
    await act(async () => renderFormView(root, createFormQueryClient(), <Fixture />));
    await flushReact();
    await clickByText(container, "Upgrade runner");
    await act(async () => changeAgent());
    await act(async () => finishUpgrade());
    await flushReact();
    expect(container.textContent).not.toContain("Upgraded to Paperclip Runner.");
    expect(findButton(container, "Upgrade runner")).toBeDefined();
  });

  it("switches a saved legacy Claude agent to Paperclip Runner on a Runner-only environment", async () => {
    mockAdaptersApi.list.mockResolvedValue([{ type: "claude_local", supportedRunners: ["paperclip"], defaultRunner: "paperclip" }]);
    try {
      const result = await renderForm([], { adapterType: "claude_local", adapterConfig: { model: "claude-opus-5-5" } });
      roots.push(result.root);
      expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
      expect(result.container.querySelector('[data-config-section="configuration"]')?.textContent).not.toContain("Advanced");
      await clickByText(result.container, "Save");
      expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({ runner: "paperclip" }));
    } finally { mockAdaptersApi.list.mockResolvedValue([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "legacy" }]); }
  });

  it("switches a new agent's Legacy choice to Paperclip Runner on a Runner-only environment", async () => {
    mockAdaptersApi.list.mockResolvedValue([{ type: "claude_local", supportedRunners: ["paperclip"], defaultRunner: "paperclip" }]);
    try {
      const result = await renderCreateForm([], { ...defaultCreateValues, adapterType: "claude_local", runner: "legacy" });
      roots.push(result.root);
      expect(result.onChange).toHaveBeenCalledWith({ runner: "paperclip" });
    } finally { mockAdaptersApi.list.mockResolvedValue([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "legacy" }]); }
  });

  it.each(["explicit", "instance", "managed", "env-draft"])("qualifies a saved Daytona Claude agent and upgrades with its legacy turn limit (%s environment)", async mode => {
    const environment = makeEnvironment({ id: "daytona-computer", name: "Paperclip Sandbox", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" }, metadata: { managedByPaperclip: true } });
    const inventory = (qualified: boolean) => [
      { type: "claude_local", supportedRunners: qualified ? ["paperclip", "legacy"] : ["legacy"], defaultRunner: qualified ? "paperclip" : "legacy" },
      { type: "paperclip_runner", supportedRunners: ["legacy"], defaultRunner: "legacy" },
    ];
    mockAdaptersApi.list.mockResolvedValue(inventory(false));
    mockAgentsApi.qualifyRunner.mockImplementation(async () => {
      mockAdaptersApi.list.mockResolvedValue(inventory(true));
      return { ok: true, driver: "sandbox", details: { platformQualificationRecorded: true, leaseId: "probe-lease" } };
    });
    if (mode === "instance") mockInstanceSettingsApi.get.mockResolvedValue({ defaultEnvironmentId: environment.id });
    if (mode === "managed") mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableManagedSandboxOnly: true, enableEnvironments: false });
    const result = await renderForm([environment], { adapterType: "claude_local", defaultEnvironmentId: mode === "explicit" || mode === "env-draft" ? environment.id : null,
      adapterConfig: { model: "claude-opus-5-5", effort: "high", maxTurnsPerRun: 1000, dangerouslySkipPermissions: true } },
      { environmentVariablesPlacement: "configuration" });
    roots.push(result.root);
    expect(result.container.textContent).toContain("Upgrade to Paperclip Runner");
    expect(result.container.textContent).toContain("Max turns per run");
    expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
    if (mode === "env-draft") {
      await clickByText(result.container, "Add variable");
      await act(async () => {
        setInputValue(result.container.querySelector<HTMLInputElement>('input[aria-label="Variable name"]')!, "MIGRATION_MARKER");
        setInputValue(result.container.querySelector<HTMLInputElement>('input[aria-label="Variable value"]')!, "kept");
      });
      await flushReact();
    }
    await clickByText(result.container, "Upgrade runner");
    expect(mockAgentsApi.qualifyRunner).toHaveBeenCalledWith("agent-1", environment.id, "company-1");
    expect(result.onSave).toHaveBeenCalledWith(mode === "env-draft" ? expect.objectContaining({
      runner: "paperclip", replaceAdapterConfig: true,
      adapterConfig: expect.objectContaining({ env: { MIGRATION_MARKER: { type: "plain", value: "kept" } } }),
    }) : { runner: "paperclip" });
  });

  it.each([false, true])("requires saving a changed computer before upgrading (qualified: %s)", async qualified => {
    const environments = ["saved-computer", "draft-computer"].map(id => makeEnvironment({ id, driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } }));
    mockAdaptersApi.list.mockResolvedValue([
      { type: "claude_local", supportedRunners: qualified ? ["paperclip", "legacy"] : ["legacy"], defaultRunner: qualified ? "paperclip" : "legacy" },
      { type: "paperclip_runner", supportedRunners: ["legacy"], defaultRunner: "legacy" },
    ]);
    const result = await renderForm(environments, { adapterType: "claude_local", defaultEnvironmentId: "saved-computer" });
    roots.push(result.root);
    expect(findButton(result.container, "Upgrade runner")?.disabled).toBe(false);
    await selectEnvironment(result.container, "draft-computer");
    expect(findButton(result.container, "Upgrade runner")?.disabled).toBe(true);
    expect(result.container.textContent).toContain("Save your computer change before upgrading the runner.");
    await clickByText(result.container, "Upgrade runner");
    expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
    expect(result.onSave).not.toHaveBeenCalled();
    await selectEnvironment(result.container, "saved-computer");
    expect(findButton(result.container, "Upgrade runner")?.disabled).toBe(false);
    expect(result.container.textContent).not.toContain("Save your computer change before upgrading the runner.");
  });

  it.each(["probe", "unsupported", "settings-changed"])("does not save after Daytona %s", async failure => {
    const environment = makeEnvironment({ id: "daytona-computer", name: "Paperclip Sandbox", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } });
    mockAdaptersApi.list.mockResolvedValue([{ type: "claude_local", supportedRunners: ["legacy"], defaultRunner: "legacy" }, { type: "paperclip_runner", supportedRunners: ["legacy"], defaultRunner: "legacy" }]);
    let finish!: () => void;
    mockAgentsApi.qualifyRunner.mockImplementation(() => new Promise(resolve => { finish = () => resolve({ ok: failure !== "probe",
      summary: "Could not verify this computer", details: { platformQualificationRecorded: failure !== "probe", leaseId: "lease" } }); }));
    const result = await renderForm([environment], { adapterType: "claude_local", defaultEnvironmentId: environment.id });
    roots.push(result.root);
    await clickByText(result.container, "Upgrade runner");
    if (failure === "settings-changed") {
      await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('input[placeholder="Agent name"]')!, "Edited during probe"));
    }
    await act(async () => finish());
    await flushReact();
    expect(result.onSave).not.toHaveBeenCalled();
    expect(result.container.querySelector('[role="alert"]')).not.toBeNull();
  });

  it.each([true, false])("respects forced Kubernetes instead of probing a saved Daytona default (target exists: %s)", async available => {
    const daytona = makeEnvironment({ id: "old-daytona", driver: "sandbox", config: { provider: "daytona", snapshot: "old-snapshot" } });
    const kubernetes = makeEnvironment({ id: "forced-kubernetes", driver: "sandbox", config: { provider: "kubernetes", image: `example.test/runner@sha256:${"a".repeat(64)}` } });
    mockInstanceSettingsApi.getGeneral.mockResolvedValue({ executionMode: "kubernetes" });
    const inventory = (qualified: boolean) => [
      { type: "claude_local", supportedRunners: qualified ? ["paperclip", "legacy"] : ["legacy"], defaultRunner: qualified ? "paperclip" : "legacy" },
      { type: "paperclip_runner", supportedRunners: ["legacy"], defaultRunner: "legacy" },
    ];
    mockAdaptersApi.list.mockResolvedValue(inventory(false));
    mockAgentsApi.qualifyRunner.mockImplementation(async () => {
      mockAdaptersApi.list.mockResolvedValue(inventory(true));
      return { ok: true, details: { platformQualificationRecorded: true, leaseId: "kubernetes-probe" } };
    });
    const result = await renderForm(available ? [daytona, kubernetes] : [daytona], {
      adapterType: "claude_local", defaultEnvironmentId: daytona.id,
    });
    roots.push(result.root);
    if (available) {
      await clickByText(result.container, "Upgrade runner");
      expect(mockAgentsApi.qualifyRunner).toHaveBeenCalledWith("agent-1", kubernetes.id, "company-1");
      expect(mockAdaptersApi.list).toHaveBeenLastCalledWith({ companyId: "company-1", environmentId: kubernetes.id });
      expect(result.onSave).toHaveBeenCalledWith({ runner: "paperclip" });
    } else {
      expect(findButton(result.container, "Upgrade runner")).toBeUndefined();
      expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
    }
  });

  it("does not offer an upgrade when the target only supports Legacy", async () => {
    mockAdaptersApi.list.mockResolvedValueOnce([{ type: "codex_local", supportedRunners: ["legacy"], defaultRunner: "legacy" }]);
    const result = await renderForm([]);
    roots.push(result.root);
    expect(result.container.textContent).not.toContain("Upgrade runner");
  });

  it("explains ignored options already saved on a native Claude agent", async () => {
    const result = await renderForm([], { adapterType: "paperclip_runner", adapterConfig: {
      provider: "acpx", acpxAgent: "claude", model: "claude-opus-5-5", maxTurnsPerRun: 1000,
    } });
    roots.push(result.root);
    expect(result.container.querySelector('[role="status"]')?.textContent).toContain("maxTurnsPerRun");
    expect(result.container.textContent).toContain("is ignored. The agent can still run.");
  });

  it.each(["cursor_cloud", "paperclip_runner"])("does not offer unsupported thinking effort for saved Cursor Cloud on %s", async adapterType => {
    const result = await renderForm([], { adapterType, adapterConfig: {
      ...(adapterType === "paperclip_runner" ? { provider: "cursor_cloud", lifecycleMode: "per_turn" } : {}),
      model: "caller-model", repoUrl: "https://github.com/acme/repo",
    } });
    roots.push(result.root);
    expect(result.container.querySelector('[aria-label="Thinking effort"]')).toBeNull();
    if (adapterType === "paperclip_runner") {
      expect(result.container.querySelector('[aria-label="Model"]')).not.toBeNull();
      expect(result.container.textContent).toContain("Experimental");
    }
  });

  it.each(["codex", "claude", "grok"].flatMap(harness => ["modelReasoningEffort", "reasoningEffort", "effort"].map(key => ({ harness, key }))))("hydrates saved effort and clears explicit Auto for $harness ($key)", async ({ harness, key }) => {
    const profile = harness === "codex" ? { provider: "codex", model: "gpt-5.6-sol" } : { provider: "acpx", acpxAgent: harness, model: harness === "grok" ? "grok-4.7" : "claude-opus-5-5" };
    const result = await renderForm([], { adapterType: "paperclip_runner", adapterConfig: { ...profile, [key]: "high" } });
    roots.push(result.root);
    const effort = result.container.querySelector('[aria-label="Thinking effort"]');
    expect(effort?.textContent).toContain("High");
    await clickElement(effort);
    await clickElement(document.querySelector('[role="option"][data-value=""]'));
    await clickByText(result.container, "Save");
    const saved = result.onSave.mock.calls[0][0];
    expect(saved.replaceAdapterConfig).toBe(true);
    expect(saved.adapterConfig).toMatchObject(profile);
    for (const alias of ["modelReasoningEffort", "reasoningEffort", "effort"]) expect(saved.adapterConfig).not.toHaveProperty(alias);
  });

  it.each(["codex_local", "paperclip_runner"])("changes and clears the environment without changing a saved %s runner or account", async adapterType => {
    const adapterConfig = {
      model: "gpt-5.6-sol",
      ...(adapterType === "paperclip_runner" ? { provider: "codex", reasoningEffort: "high" } : { modelReasoningEffort: "high" }),
      env: { CODEX_HOME: { type: "secret_ref", secretId: "codex-account" } },
    };
    const result = await renderForm([
      ...daytonaEnvironments(),
      makeEnvironment({ id: "sandbox-2", name: "Daytona Two", driver: "sandbox", config: { provider: "daytona" } }),
    ], { adapterType, adapterConfig, defaultEnvironmentId: "sandbox-1" }, { showAdapterTypeField: true });
    roots.push(result.root);
    await selectEnvironment(result.container, "sandbox-2");
    expect(result.container.querySelector('[aria-label="Environment override"]')?.textContent).toContain("Daytona Two");
    expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenLastCalledWith({ defaultEnvironmentId: "sandbox-2" });

    await selectEnvironment(result.container, "");
    expect(result.container.querySelector('[aria-label="Environment override"]')?.textContent).toContain("Default: Local");
    expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenLastCalledWith({ defaultEnvironmentId: null });
  });

  // Regression: an unresolved list must not look like a complete Local/current-only list.
  it.each([false, true])("shows loading environments while the list is pending (cached current: %s)", async cached => {
    let resolveList!: (environments: Environment[]) => void;
    mockEnvironmentsApi.list.mockImplementationOnce(() => new Promise<Environment[]>(resolve => { resolveList = resolve; }));
    const current = daytonaEnvironments()[1]!;
    const result = await renderForm([], { defaultEnvironmentId: current.id }, {
      cachedEnvironments: cached ? [current] : undefined,
    });
    roots.push(result.root);

    const section = result.container.querySelector('[data-config-section="environment"]')!;
    expect(section.querySelector('[role="status"]')?.textContent).toBe("Loading environments…");
    const options = await environmentOptions(result.container);
    expect([...options.querySelectorAll('[role="option"]')].map(option => option.textContent)).toEqual(
      cached ? ["Default: Local", "Daytona · sandbox"] : ["Default: Local"],
    );
    expect(options.querySelector<HTMLButtonElement>('[data-value=""]')?.disabled).toBe(false);
    expect(result.onSave).not.toHaveBeenCalled();

    await act(async () => resolveList(daytonaEnvironments()));
    await flushReact();
    expect(section.querySelector('[role="status"]')).toBeNull();
    expect(options.textContent).toContain("Daytona · sandbox");
    await clickElement(options.querySelector('[data-value=""]'));
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ defaultEnvironmentId: null });
  });

  it.each([false, true])("shows an environment load failure and retries in place (cached current: %s)", async cached => {
    mockEnvironmentsApi.list.mockRejectedValueOnce(new Error("offline"));
    const current = daytonaEnvironments()[1]!;
    const dirty = vi.fn();
    const result = await renderForm([], {
      defaultEnvironmentId: current.id,
      adapterConfig: { model: "saved-model", env: { CODEX_HOME: { type: "secret_ref", secretId: "saved-account" } } },
    }, { cachedEnvironments: cached ? [current] : undefined, onDirtyChange: dirty });
    roots.push(result.root);

    const section = result.container.querySelector('[data-config-section="environment"]')!;
    expect(section.querySelector('[role="alert"]')?.textContent).toContain("Couldn't load environments.");
    const options = await environmentOptions(result.container);
    expect(options.textContent).toContain("Default: Local");
    if (cached) expect(options.textContent).toContain("Daytona · sandbox");
    await clickElement(result.container.querySelector('[aria-label="Environment override"]'));

    let resolveRetry!: (environments: Environment[]) => void;
    mockEnvironmentsApi.list.mockImplementationOnce(() => new Promise<Environment[]>(resolve => { resolveRetry = resolve; }));
    await clickByText(section as HTMLElement, "Try again");
    expect(section.querySelector('[role="status"]')?.textContent).toBe("Loading environments…");
    const other = makeEnvironment({ id: "workers", name: "workers", driver: "sandbox", config: { provider: "boat" } });
    await act(async () => resolveRetry([current, other]));
    await flushReact();
    expect(section.querySelector('[role="alert"]')).toBeNull();
    expect(section.querySelector('[role="status"]')).toBeNull();
    expect(dirty).toHaveBeenLastCalledWith(false);
    expect(result.onSave).not.toHaveBeenCalled();
    await selectEnvironment(result.container, other.id);
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ defaultEnvironmentId: other.id });
  });

  it("keeps the successful empty environment list unchanged", async () => {
    const result = await renderForm([], { defaultEnvironmentId: "saved-environment" });
    roots.push(result.root);
    const section = result.container.querySelector('[data-config-section="environment"]')!;
    expect(section.querySelector('[role="status"], [role="alert"]')).toBeNull();
    const options = await environmentOptions(result.container);
    expect([...options.querySelectorAll('[role="option"]')].map(option => option.textContent)).toEqual(["Default: Local"]);
    expect(result.container.querySelector('[aria-label="Environment override"]')?.textContent).toContain("saved-environment");
  });

  it("keeps the successful environment choices and save payload unchanged", async () => {
    const other = makeEnvironment({ id: "workers", name: "workers", driver: "sandbox", config: { provider: "boat" } });
    const result = await renderForm([...daytonaEnvironments(), other], { defaultEnvironmentId: "sandbox-1" });
    roots.push(result.root);
    const section = result.container.querySelector('[data-config-section="environment"]')!;
    expect(section.querySelector('[role="status"], [role="alert"]')).toBeNull();
    const options = await environmentOptions(result.container);
    expect([...options.querySelectorAll('[role="option"]')].map(option => option.textContent)).toEqual([
      "Default: Local", "Daytona · sandbox", "workers · sandbox",
    ]);
    await clickElement(options.querySelector('[data-value="workers"]'));
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ defaultEnvironmentId: "workers" });
  });

  it("keeps Local available while an environment list without a saved override is pending", async () => {
    mockEnvironmentsApi.list.mockImplementationOnce(() => new Promise<Environment[]>(() => {}));
    const result = await renderForm([]);
    roots.push(result.root);
    expect(result.container.textContent).toContain("Loading environments…");
    expect((await environmentOptions(result.container)).textContent).toBe("Default: Local");
  });

  it("clears a new agent's environment override to the empty draft value", async () => {
    const result = await renderCreateForm(daytonaEnvironments(), { defaultEnvironmentId: "sandbox-1", runner: "legacy" });
    roots.push(result.root);
    await selectEnvironment(result.container, "");
    expect(result.onChange).toHaveBeenLastCalledWith({ defaultEnvironmentId: "" });
  });

  it.each(["codex", "claude"])("hides empty Advanced settings for the saved native %s harness", async harness => {
    const profile = harness === "codex" ? { provider: "codex" } : { provider: "acpx", acpxAgent: "claude" };
    const result = await renderForm([], { adapterType: "paperclip_runner", adapterConfig: { ...profile, model: "saved-model" } });
    roots.push(result.root);
    const configuration = result.container.querySelector('[data-config-section="configuration"]')!;
    expect(configuration.textContent).not.toContain("Advanced");
    expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
  });

  it.each([false, true])("keeps experimental native selection gated when enableNativeRunner is %s", async enabled => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableNativeRunner: enabled });
    const result = await renderForm([], { adapterType: "claude_local", adapterConfig: { model: "claude-sonnet-5" } }, { showAdapterTypeField: true });
    roots.push(result.root);
    await clickElement(result.container.querySelector('[aria-label="Harness"]'));
    const option = [...document.querySelectorAll('[role="option"]')].find(element => element.getAttribute("data-value") === "paperclip_runner");
    expect(Boolean(option)).toBe(enabled);
    if (!enabled) return;
    expect(document.body.textContent).toContain("Advanced");
    await clickElement(option);
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({
      adapterType: "paperclip_runner",
      adapterConfig: expect.objectContaining({ provider: "acpx", acpxAgent: "claude" }),
    }));
    expect(result.onSave.mock.calls[0][0].runner).toBeUndefined();
  });

  it("preserves Claude's saved runner without runner or legacy command controls when the experimental gate is off", async () => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableNativeRunner: false });
    const result = await renderForm([], { adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "claude", model: "claude-opus-5-5", modelReasoningEffort: "high" } }, { showAdapterTypeField: true });
    roots.push(result.root);
    expect(result.container.querySelector('[aria-label="Harness"]')?.textContent).toContain("Claude");
    expect(result.container.querySelector('[data-config-section="configuration"]')?.textContent).not.toContain("Advanced");
    expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
    const labels = Array.from(result.container.querySelectorAll("label")).map(label => label.textContent?.trim());
    expect(labels).not.toContain("Command");
    expect(labels).not.toContain("Extra args (comma-separated)");
    await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Renamed Claude"));
    await flushReact();
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ name: "Renamed Claude" });
  });

  it.each([{ provider: "opencode", model: "openrouter/anthropic/claude-sonnet-4.6" }, { provider: "acpx", acpxAgent: "pi", model: "openrouter/anthropic/claude-sonnet-4.6", piThinkingLevel: "max", acpxPermissionMode: "approve-reads", lifecycleMode: "warm" }, { provider: "unknown-provider" }])("preserves saved native $provider configuration with the experimental gate off", async adapterConfig => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableNativeRunner: false });
    const result = await renderForm([], { adapterType: "paperclip_runner", adapterConfig }, { showAdapterTypeField: true });
    roots.push(result.root);
    if (adapterConfig.provider === "opencode" || adapterConfig.acpxAgent === "pi") {
      expect(result.container.querySelector('[aria-label="Harness"]')?.textContent).toContain(adapterConfig.provider === "opencode" ? "OpenCode" : "Pi");
      expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
      expect(result.container.querySelector('[data-config-section="configuration"]')?.textContent).not.toContain("Advanced");
    }
    expect(result.container.querySelector('[aria-label="Runner"]')).toBeNull();
    if (adapterConfig.acpxAgent === "pi") {
      expect(result.container.querySelector('[aria-label="Pi thinking level"]')).not.toBeNull();
      expect(result.container.querySelector('[aria-label="Thinking effort"]')).toBeNull();
    }
    await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Renamed native agent"));
    await flushReact();
    await clickByText(result.container, "Save");
    expect(result.onSave).toHaveBeenCalledWith({ name: "Renamed native agent" });
  });

  beforeEach(() => {
    mockEnvironmentsApi.list.mockResolvedValue(daytonaEnvironments());
    mockEnvironmentsApi.probe.mockReset();
    mockAgentsApi.qualifyRunner.mockReset();
    mockAdaptersApi.list.mockReset().mockResolvedValue([{ type: "codex_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "legacy" }]);
    mockAgentsApi.adapterModels.mockResolvedValue([]);
    mockAgentsApi.detectModel.mockResolvedValue(null);
    mockAgentsApi.list.mockResolvedValue([]);
    mockAgentsApi.testEnvironment.mockResolvedValue({
      adapterType: "codex_local",
      status: "pass",
      checks: [],
      testedAt: new Date(0).toISOString(),
    });
    mockInstanceSettingsApi.get.mockResolvedValue({ defaultEnvironmentId: null });
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableEnvironments: true });
    mockInstanceSettingsApi.getGeneral.mockResolvedValue({ executionMode: "any" });
    mockEnvironmentsApi.capabilities.mockResolvedValue(SANDBOX_CAPABILITIES);
    mockSecretsApi.list.mockResolvedValue([]);
    mockSecretsApi.listProposals.mockResolvedValue([]);
    // Default: the caller has no active session. A resume test overrides this
    // with a resolved session body.
    mockAgentsApi.getActiveAdapterAuthLoginSession.mockImplementation(noActiveSession);
    mockAgentsApi.getActiveClaudeSetupTokenLoginSession.mockImplementation(noActiveSession);
    mockAgentsApi.startAdapterAuthLogin.mockResolvedValue({
      sessionId: "session-1",
      environmentId: "sandbox-1",
      status: "starting",
      expiresAt: null,
      failure: null,
    });
    mockAgentsApi.getAdapterAuthLoginStatus.mockResolvedValue({
      sessionId: "session-1",
      environmentId: "sandbox-1",
      status: "waiting_for_user",
      expiresAt: null,
      failure: null,
      prompt: { url: "https://auth.example.test/device", code: "WXYZ-1234" },
    });
    mockAgentsApi.cancelAdapterAuthLogin.mockResolvedValue({
      sessionId: "session-1",
      environmentId: "sandbox-1",
      status: "cancelled",
      expiresAt: null,
      failure: null,
      prompt: null,
    });
    mockClipboard.copyTextToClipboard.mockResolvedValue(undefined);
    mockAgentsApi.startClaudeSetupTokenLogin.mockResolvedValue({
      sessionId: "claude-session-1",
      environmentId: "sandbox-1",
      status: "starting",
      expiresAt: null,
      failure: null,
      panelMode: "submitted_browser_code",
      prompt: null,
    });
    mockAgentsApi.getClaudeSetupTokenLoginStatus.mockResolvedValue({
      sessionId: "claude-session-1",
      environmentId: "sandbox-1",
      status: "waiting_for_user",
      expiresAt: null,
      failure: null,
    });
    mockAgentsApi.getClaudeSetupTokenLoginPrompt.mockResolvedValue({
      authorizationUrl: "https://claude.example.test/authorize",
    });
    mockAgentsApi.submitClaudeSetupTokenBrowserCode.mockResolvedValue({
      sessionId: "claude-session-1",
      environmentId: "sandbox-1",
      status: "authenticated",
      expiresAt: null,
      failure: null,
    });
    mockAgentsApi.completeClaudeSetupTokenLogin.mockResolvedValue({
      storedSessionId: "stored-session-1",
    });
    mockAgentsApi.cancelClaudeSetupTokenLogin.mockResolvedValue(undefined);
    // Default: the owner has no stored Claude login. A test that needs a stored
    // value overrides this with a status body.
    mockAgentsApi.getClaudeOAuthTokenStatus.mockResolvedValue(null);
  });

  afterEach(async () => {
    for (const root of roots) {
      await act(async () => root.unmount());
    }
    roots = [];
    document.body.innerHTML = "";
    vi.clearAllMocks();
  });

  it.each([false, true])("uses Grok connection verification without native controls (compact: %s)", async compactTestFeedback => {
    const result = await renderForm([], {
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "grok_bot", cwd: "/old/local/path", model: "old-model" },
    }, { showAdapterTypeField: true, showAdapterTestEnvironmentButton: true, compactTestFeedback });
    roots.push(result.root);

    expect(result.container.querySelector('[aria-label="Grok Bot connection"]')).not.toBeNull();
    expect(result.container.textContent).toContain("Reconnect agent access");
    expect(result.container.querySelector('[data-config-section="adapter"]')?.textContent).toContain("Grok Bot");
    expect(result.container.querySelector('[aria-label="Model"]')).toBeNull();
    expect(result.container.textContent).not.toContain("AI connection");
    expect(result.container.textContent).not.toContain("Working directory");
    expect(result.container.textContent).not.toContain("Test your agent");
    expect(findButton(result.container, "Test")).toBeUndefined();
    expect(mockAgentsApi.adapterModels).not.toHaveBeenCalled();
    expect(mockAgentsApi.testEnvironment).not.toHaveBeenCalled();
  });

  it("clears dirty state when a runtime toggle is restored", async () => {
    const dirty = vi.fn();
    const result = await renderForm([], {}, { content: "configuration", onDirtyChange: dirty });
    roots.push(result.root);
    const toggle = result.container.querySelector<HTMLButtonElement>('[role="switch"]')!;
    expect(toggle).toBeTruthy();
    await act(async () => toggle.click());
    await flushReact();
    expect(dirty).toHaveBeenLastCalledWith(true);
    await act(async () => toggle.click());
    await flushReact();
    expect(dirty).toHaveBeenLastCalledWith(false);
  });

  it.each([{}, { enabled: false, maxAttempts: 4, delayMs: 3000 }])("clears dirty state when continuation settings are restored (%j)", async saved => {
    const dirty = vi.fn();
    const result = await renderForm([], { runtimeConfig: { heartbeat: { maxTurnContinuation: saved } } }, { onDirtyChange: dirty });
    roots.push(result.root);
    await clickByText(result.container, "Advanced Run Policy");
    const toggle = result.container.querySelector<HTMLButtonElement>('[aria-label="Continue after max-turn stop"]')!;
    expect(toggle).toBeTruthy();
    await act(async () => toggle.click());
    await flushReact();
    expect(dirty).toHaveBeenLastCalledWith(true);
    await act(async () => toggle.click());
    await flushReact();
    expect(dirty).toHaveBeenLastCalledWith(false);
  });

  it("clears dirty state when the saved account binding is restored", async () => {
    const binding = { mode: "responsible_user" as const, provider: "openai" as const, method: "api_key" as const };
    const field = vi.spyOn(ConnectionField, "AiConnectionField").mockImplementation(({ onChange }) => <>
      <button onClick={() => onChange({ ...binding, method: "subscription" })}>Other account</button>
      <button onClick={() => onChange({ ...binding })}>Original account</button>
    </>);
    try {
      const dirty = vi.fn();
      const result = await renderForm([], { runtimeConfig: { aiConnection: binding } }, { onDirtyChange: dirty });
      roots.push(result.root);
      await act(async () => findButton(result.container, "Other account")!.click());
      await flushReact();
      expect(dirty).toHaveBeenLastCalledWith(true);
      await act(async () => findButton(result.container, "Original account")!.click());
      await flushReact();
      expect(dirty).toHaveBeenLastCalledWith(false);
    } finally { field.mockRestore(); }
  });

  it("promotes environment drafts through the page Save action and discards them through the page Discard action", async () => {
    const dirty = vi.fn();
    let save: (() => void) | null = null;
    let discard: (() => void) | null = null;
    const result = await renderForm([], {}, {
      content: "secrets", environmentVariablesPlacement: "secrets", hideInlineSave: true,
      onDirtyChange: dirty,
      onSaveActionChange: action => { save = action; },
      onCancelActionChange: action => { discard = action; },
    });
    roots.push(result.root);
    const add = [...result.container.querySelectorAll("button")].find(button => button.textContent?.trim() === "Add variable")!;
    await act(async () => add.click());
    await act(async () => {
      setInputValue(result.container.querySelector<HTMLInputElement>('input[aria-label="Variable name"]')!, "ONBOARDING_SMOKE");
      setInputValue(result.container.querySelector<HTMLInputElement>('input[aria-label="Variable value"]')!, "true");
    });
    await flushReact();
    expect(dirty).toHaveBeenLastCalledWith(true);
    expect([...result.container.querySelectorAll("button")].some(button => button.textContent?.trim() === "Save")).toBe(false);
    await act(async () => { await save?.(); });
    expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({ adapterConfig: expect.objectContaining({ env: { ONBOARDING_SMOKE: { type: "plain", value: "true" } } }) }));
    await act(async () => discard?.());
    await flushReact();
    expect(dirty).toHaveBeenLastCalledWith(false);
    expect(result.container.querySelector('input[aria-label="Variable name"]')).toBeNull();
  });

  it("reads and saves Pi thinking effort using the Pi runtime key", async () => {
    const result = await renderForm([], { adapterType: "pi_local", adapterConfig: { model: "openrouter/anthropic/claude-sonnet-4.6", thinking: "high" } });
    roots.push(result.root);
    const effort = [...result.container.querySelectorAll("button")].find(button => button.textContent?.trim() === "high")!;
    expect(effort).toBeTruthy();
    await act(async () => effort.click());
    await flushReact();
    const low = [...document.querySelectorAll("button")].find(button => button.textContent?.trim() === "lowlow")!;
    expect(low).toBeTruthy();
    await act(async () => low.click());
    await flushReact();
    const save = [...result.container.querySelectorAll("button")].find(button => button.textContent?.trim() === "Save")!;
    await act(async () => save.click());
    expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({ adapterConfig: expect.objectContaining({ thinking: "low" }) }));
    expect(result.onSave.mock.calls[0][0].adapterConfig.effort).toBeUndefined();
  });

  it.each([
    ["Codex", "codex_local"],
    ["Claude Code", "claude_local"],
  ])("clears OpenCode model settings when choosing %s so the server can apply its default", async (_label, adapterType) => {
    const accountList = vi.spyOn(aiConnectionsApi, "list").mockResolvedValue({
      currentUserId: "you",
      canManageConnections: true,
      connections: [],
    });
    try {
      const result = await renderForm([], {
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "opencode", model: "openrouter/anthropic/claude-sonnet-4.6" },
        runtimeConfig: { aiConnection: { mode: "responsible_user", provider: "openrouter", method: "api_key" } },
      }, { showAdapterTypeField: true });
      roots.push(result.root);
      await clickElement(result.container.querySelector('[aria-label="Harness"]'));
      await flushReact();
      const option = document.querySelector<HTMLElement>(`[role="option"][data-value="${adapterType}"]`);
      expect(option).toBeTruthy();
      await clickElement(option);
      await flushReact();
      await clickByText(result.container, "Save");
      expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({
        adapterType,
        runner: "auto",
        replaceAdapterConfig: true,
        adapterConfig: expect.objectContaining({ model: "" }),
      }));
    } finally {
      accountList.mockRestore();
    }
  });

  it.each(["opencode", "pi_rpc"])("loads %s models from the routed gateway connection without an unknown adapter request", async provider => {
    const binding = { provider: "openai", method: "api_key", mode: "responsible_user" } as const;
    let resolveAccounts!: (value: Awaited<ReturnType<typeof aiConnectionsApi.list>>) => void;
    const accounts = vi.spyOn(aiConnectionsApi, "list").mockReturnValue(new Promise(resolve => { resolveAccounts = resolve; }));
    try {
      const result = await renderForm([], {
        adapterType: "paperclip_runner", adapterConfig: { provider, model: "paperclip/gpt-6.1-sol" }, runtimeConfig: { aiConnection: binding },
      });
      roots.push(result.root);
      await clickElement(result.container.querySelector('[aria-label="Model"]'));
      const pendingRequests = [...mockAgentsApi.adapterModels.mock.calls];
      const pendingRefresh = [...document.querySelectorAll("button")].some(button => button.textContent === "Refresh models");
      await act(async () => resolveAccounts({ currentUserId: "you", canManageConnections: true, connections: [{
        id: "gateway-account", grantId: "gateway-grant", companyId: "company-1", provider: "openai", method: "api_key", name: "Routed gateway",
        ownership: "personal", ownerUserId: "you", isDefault: true, status: "connected",
        routing: { kind: "gateway", protocol: provider === "opencode" ? "chat" : "responses", auth: "bearer", baseUrl: "https://gateway.example.com/v1", models: [{ id: "gpt-6.1-sol", label: "Gateway Sol" }] },
      }] }));
      await flushReact();
      expect([...document.querySelectorAll('[role="option"]')].some(option => option.textContent?.includes("Gateway Sol"))).toBe(true);
      expect(pendingRefresh).toBe(provider === "opencode");
      if (provider === "pi_rpc") {
        expect(pendingRequests).toEqual([]);
        expect(mockAgentsApi.adapterModels).not.toHaveBeenCalled();
      } else {
        expect(pendingRequests.length).toBeGreaterThan(0);
        expect(pendingRequests.every(call => call[1] === "opencode_local")).toBe(true);
      }
      expect([...document.querySelectorAll("button")].some(button => button.textContent === "Refresh models")).toBe(false);
    } finally { accounts.mockRestore(); }
  });

  it("does not offer an adapter catalog or refresh for Pi RPC without a connection", async () => {
    const result = await renderForm([], { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" } });
    roots.push(result.root);
    await clickElement(result.container.querySelector('[aria-label="Model"]'));
    expect(mockAgentsApi.adapterModels).not.toHaveBeenCalled();
    expect([...document.querySelectorAll("button")].some(button => button.textContent === "Refresh models")).toBe(false);
    expect(result.container.querySelector('[aria-label="Model"]')?.textContent).toContain("paperclip/gpt-6.1-sol");
  });

  it.each(["grok_local", "paperclip_runner"])("saves Grok 4.7 reasoning effort using the runtime key on %s", async adapterType => {
    const result = await renderForm([], { adapterType, adapterConfig: { ...(adapterType === "paperclip_runner" ? { provider: "acpx", acpxAgent: "grok" } : {}), model: "grok-4.7", reasoningEffort: "high" } });
    roots.push(result.root);
    const effort = [...result.container.querySelectorAll("button")].find(button => button.textContent?.trim() === "High")!;
    expect(effort).toBeTruthy();
    await act(async () => effort.click());
    await flushReact();
    const xhigh = [...document.querySelectorAll("button")].find(button => button.textContent?.trim() === "X-Highxhigh")!;
    expect(xhigh).toBeTruthy();
    await act(async () => xhigh.click());
    await flushReact();
    const save = [...result.container.querySelectorAll("button")].find(button => button.textContent?.trim() === "Save")!;
    await act(async () => save.click());
    expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({ adapterConfig: expect.objectContaining({ reasoningEffort: "xhigh" }) }));
    expect(result.onSave.mock.calls[0][0].adapterConfig.effort).toBeUndefined();
  });

  it("hides the environment override when Local is the only configured environment", async () => {
    const result = await renderForm([
      makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    ]);
    roots.push(result.root);

    expect(result.container.textContent).not.toContain("Secret access");

    expect(result.container.textContent).not.toContain("Environment override");
    expect(result.container.querySelector('[aria-label="Environment override"]')).toBeNull();
  });

  it.each([null, "saved-computer"])("tests native Cursor Cloud without a Computer when the saved target is %s", async defaultEnvironmentId => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableEnvironments: true, enableManagedSandboxOnly: true });
    mockInstanceSettingsApi.get.mockResolvedValue({ defaultEnvironmentId: "instance-computer" });
    mockAdaptersApi.list.mockResolvedValue([{ type: "cursor_cloud", supportedRunners: ["paperclip", "legacy"], defaultRunner: "legacy" }]);
    const result = await renderForm([], {
      adapterType: "paperclip_runner", defaultEnvironmentId,
      adapterConfig: { provider: "cursor_cloud", model: "claude-sonnet-4-5", repoUrl: "https://github.com/example/qualification" },
    }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);

    expect(result.container.querySelector('[aria-label="Environment override"]')).toBeNull();
    await runTest(result.container);
    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledExactlyOnceWith("company-1", "paperclip_runner", expect.objectContaining({ environmentId: null, agentId: "agent-1" }));
    expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
    expect(mockEnvironmentsApi.probe).not.toHaveBeenCalled();
  });

  it("clears a Computer inherited by a new native Cursor Cloud draft", async () => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableEnvironments: true, enableManagedSandboxOnly: true });
    mockAdaptersApi.list.mockResolvedValue([{ type: "cursor_cloud", supportedRunners: ["paperclip", "legacy"], defaultRunner: "legacy" }]);
    const result = await renderCreateForm([], {
      adapterType: "paperclip_runner", runner: "paperclip", defaultEnvironmentId: "previous-computer",
      adapterSchemaValues: { provider: "cursor_cloud", model: "claude-sonnet-4-5" },
    });
    roots.push(result.root);
    expect(result.onChange).toHaveBeenCalledWith({ defaultEnvironmentId: "" });
    expect(result.container.querySelector('[aria-label="Environment override"]')).toBeNull();
  });

  it("tests the native default explicitly when creating Cursor Cloud with automatic runner selection", async () => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableEnvironments: true, enableManagedSandboxOnly: true });
    mockAdaptersApi.list.mockResolvedValue([{ type: "cursor_cloud", supportedRunners: ["paperclip"], defaultRunner: "paperclip" }]);
    const result = await renderCreateForm([], {
      adapterType: "cursor_cloud", runner: "auto", model: "claude-sonnet-4-5",
      adapterSchemaValues: { provider: "cursor_cloud", repoUrl: "https://github.com/example/qualification" },
    }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);
    await runTest(result.container);
    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledExactlyOnceWith("company-1", "cursor_cloud", expect.objectContaining({
      environmentId: null, runner: "paperclip",
    }));
  });

  it("requests the native Kimi model catalog while preserving an explicit saved model", async () => {
    mockAgentsApi.adapterModels.mockResolvedValue([]);
    const result = await renderForm([], {
      adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "kimi", model: "explicit-kimi-model" },
    });
    roots.push(result.root);
    await vi.waitFor(() => expect(mockAgentsApi.adapterModels).toHaveBeenCalledWith("company-1", "paperclip_runner", expect.objectContaining({ provider: "acpx", acpxAgent: "kimi" })));
    expect(result.container.textContent).toContain("explicit-kimi-model");
  });

  it.each(["api_key", "subscription"] as const)("loads saved Antigravity %s models through its selected connection without a Claude fallback", async method => {
    const binding = { provider: "google", method, mode: "responsible_user" } as const;
    const accounts = vi.spyOn(aiConnectionsApi, "list").mockResolvedValue({ currentUserId: "you", canManageConnections: true, connections: [{
      id: "google-account", grantId: "google-grant", companyId: "company-1", provider: "google", method, name: "Verified Google",
      ownership: "personal", ownerUserId: "you", isDefault: true, status: "connected",
    }] });
    mockAgentsApi.adapterModels.mockResolvedValue([{ id: "google-exact-model", label: "My Google model" }]);
    try {
      const result = await renderForm([makeEnvironment({ id: "local-1", name: "Local", driver: "local" })], {
        adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "google-exact-model" }, runtimeConfig: { aiConnection: binding },
      });
      roots.push(result.root);
      await vi.waitFor(() => expect(mockAgentsApi.adapterModels).toHaveBeenCalledWith("company-1", "paperclip_runner", expect.objectContaining({
        provider: "acpx", acpxAgent: "antigravity", aiConnection: binding, agentId: "agent-1",
      })));
      expect(result.container.textContent).toContain("My Google model");
      expect(mockAgentsApi.adapterModels.mock.calls.every(call => call[1] === "paperclip_runner" && call[2]?.acpxAgent === "antigravity")).toBe(true);
      await clickByText(result.container, "My Google model");
      const search = document.body.querySelector<HTMLInputElement>('[placeholder="Search models... (type to create)"]');
      expect(search).not.toBeNull();
      await act(() => setInputValue(search!, "manual-exact-google-model"));
      await flushReact();
      await clickElement(Array.from(document.body.querySelectorAll('[role="option"]')).find(option => option.textContent?.includes("Use manual model")));
      await clickByText(result.container, "Save");
      expect(result.onSave).toHaveBeenCalledWith(expect.objectContaining({ adapterConfig: expect.objectContaining({
        provider: "acpx", acpxAgent: "antigravity", model: "manual-exact-google-model",
      }) }));
    } finally { accounts.mockRestore(); }
  });

  it.each(["antigravity", "copilot"])("honors Cloud availability during saved %s model discovery", async acpxAgent => {
    const result = await renderForm([], {
      adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent, model: "source-model" },
    }, { cloud: true });
    roots.push(result.root);
    await flushReact();
    if (acpxAgent === "copilot") {
      await vi.waitFor(() => expect(mockAgentsApi.adapterModels).toHaveBeenCalledWith("company-1", "paperclip_runner", expect.objectContaining({ provider: "acpx", acpxAgent })));
    } else {
      expect(result.container.querySelector('[aria-label="Model"]')).toBeNull();
      expect(mockAgentsApi.adapterModels).not.toHaveBeenCalled();
    }
  });

  it("refreshes Copilot models after reconnecting the same responsible-user account", async () => {
    const binding = { mode: "responsible_user", provider: "github", method: "api_key" } as const;
    const account = { id: "copilot-account", grantId: "copilot-grant", companyId: "company-1", provider: "github", method: "api_key", name: "My Copilot", ownership: "personal", ownerUserId: "you", isDefault: true, status: "needs_attention" } as const;
    const accountList = vi.spyOn(aiConnectionsApi, "list").mockResolvedValue({ currentUserId: "you", canManageConnections: true, connections: [account] });
    const reconnect = vi.spyOn(aiConnectionsApi, "create").mockResolvedValue({ connectionId: account.id, grantId: account.grantId });
    mockAgentsApi.adapterModels.mockResolvedValueOnce([{ id: "old-model", label: "Old token model" }])
      .mockResolvedValue([{ id: "gpt-5.6-luna", label: "New token model" }]);
    try {
      const result = await renderForm([makeEnvironment({ id: "local-1", name: "Local", driver: "local" })], {
        adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "copilot", model: "gpt-5.6-luna" }, runtimeConfig: { aiConnection: binding },
      });
      roots.push(result.root);
      await vi.waitFor(() => expect(mockAgentsApi.adapterModels).toHaveBeenCalledTimes(1));
      await clickByText(result.container, "Reconnect account");
      const token = document.querySelector<HTMLInputElement>('input[placeholder="github_pat_..."]');
      expect(token).not.toBeNull();
      await act(async () => setInputValue(token!, "github_pat_test_reconnect"));
      await flushReact();
      await clickByText(document.body, "Connect");
      await vi.waitFor(() => expect(reconnect).toHaveBeenCalledWith("company-1", expect.objectContaining({ provider: "github", connectionId: account.id, apiKey: "github_pat_test_reconnect" })));
      await vi.waitFor(() => expect(mockAgentsApi.adapterModels).toHaveBeenCalledTimes(2));
      expect(mockAgentsApi.adapterModels).toHaveBeenLastCalledWith("company-1", "paperclip_runner", expect.objectContaining({ provider: "acpx", acpxAgent: "copilot", aiConnection: binding }));
      await flushReact();
      expect(result.container.textContent).toContain("New token model");
    } finally { accountList.mockRestore(); reconnect.mockRestore(); }
  });

  it("renders GPT-6 Astra and its model-specific reasoning efforts", async () => {
    mockAgentsApi.adapterModels.mockResolvedValue([
      { id: "gpt-5.6-sol", label: "gpt-5.6-sol" },
      { id: "gpt-6-astra", label: "gpt-6-astra" },
    ]);
    const result = await renderForm(
      [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })],
      {
        adapterConfig: {
          model: "gpt-6-astra",
          modelReasoningEffort: "ultra",
        },
      },
    );
    roots.push(result.root);

    expect(result.container.textContent).toContain("gpt-6-astra");
    const effortButton = Array.from(result.container.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "Ultra");
    expect(effortButton).not.toBeUndefined();

    await act(async () => {
      effortButton!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const effortChoices = Array.from(document.body.querySelectorAll("button"))
      .map((button) => button.textContent?.replace(/\s+/g, "").trim());
    expect(effortChoices).toContain("Maxmax");
    expect(effortChoices).toContain("Ultraultra");
    expect(effortChoices).not.toContain("Minimalminimal");
  });

  it("removes a legacy incompatible effort when the model changes to Astra", async () => {
    mockAgentsApi.adapterModels.mockResolvedValue([
      { id: "gpt-5.6-sol", label: "gpt-5.6-sol" },
      { id: "gpt-6-astra", label: "gpt-6-astra" },
    ]);
    const result = await renderForm(
      [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })],
      {
        adapterConfig: {
          model: "gpt-5.6-sol",
          reasoningEffort: "minimal",
        },
      },
    );
    roots.push(result.root);

    const modelButton = Array.from(result.container.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "gpt-5.6-sol");
    expect(modelButton).not.toBeUndefined();
    await act(async () => {
      modelButton!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const astraOption = Array.from(document.body.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "gpt-6-astra");
    expect(astraOption).not.toBeUndefined();
    await act(async () => {
      astraOption!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const saveButton = Array.from(result.container.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "Save");
    expect(saveButton).not.toBeUndefined();
    await act(async () => {
      saveButton!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });

    expect(result.onSave).toHaveBeenCalledWith({
      adapterConfig: { model: "gpt-6-astra" },
      replaceAdapterConfig: true,
    });
  });

  it.each(["modelReasoningEffort", "reasoningEffort", "effort"])("clears native Claude %s when the model does not support it", async key => {
    mockAgentsApi.adapterModels.mockResolvedValue([
      { id: "claude-opus-5-5", label: "claude-opus-5-5" },
      { id: "claude-haiku-4-5", label: "claude-haiku-4-5" },
    ]);
    const result = await renderForm(
      [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })],
      {
        adapterType: "paperclip_runner",
        adapterConfig: {
          provider: "acpx", acpxAgent: "claude",
          model: "claude-opus-5-5",
          [key]: "max",
        },
      },
    );
    roots.push(result.root);

    const modelButton = Array.from(result.container.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "claude-opus-5-5");
    expect(modelButton).not.toBeUndefined();
    await act(async () => {
      modelButton!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const astraOption = Array.from(document.body.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "claude-haiku-4-5");
    expect(astraOption).not.toBeUndefined();
    await act(async () => {
      astraOption!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const saveButton = Array.from(result.container.querySelectorAll("button"))
      .find((button) => button.textContent?.trim() === "Save");
    expect(saveButton).not.toBeUndefined();
    await act(async () => {
      saveButton!.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });

    expect(result.onSave).toHaveBeenCalledWith({
      adapterConfig: { provider: "acpx", acpxAgent: "claude", model: "claude-haiku-4-5" },
      replaceAdapterConfig: true,
    });
  });

  it("names the Claude default for new and existing agents without pinning it", async () => {
    const environments = [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })];
    const existing = await renderForm(environments, { adapterType: "claude_local", adapterConfig: {} });
    roots.push(existing.root);
    const created = await renderCreateForm(environments, { adapterType: "claude_local", model: "" });
    roots.push(created.root);
    expect(existing.container.textContent).toContain("Default (claude-opus-5-5)");
    expect(created.container.textContent).toContain("Default (claude-opus-5-5)");
    expect(existing.onSave).not.toHaveBeenCalled();
  });

  it("renders secret access as dedicated form content", async () => {
    const result = await renderForm(
      [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })],
      {},
      { content: "secrets" },
    );
    roots.push(result.root);

    expect(result.container.textContent).toContain("Secret access");
    expect(result.container.textContent).toContain("No company secret references are bound to this agent yet.");
    expect(result.container.textContent).not.toContain("Environment variables");
  });

  it.each([
    { variant: "current", adapterType: "paperclip_runner" },
    { variant: "current", adapterType: "claude_local" },
    { variant: "classic", adapterType: "paperclip_runner" },
    { variant: "classic", adapterType: "claude_local" },
  ])("shows saved $adapterType environment credentials on the $variant agent Secrets page", async ({ variant, adapterType }) => {
    mockEnvironmentsApi.list.mockResolvedValue([]);
    const container = document.createElement("div");
    const root = createRoot(container);
    roots.push(root);
    const agent = { ...makeAgent({ adapterType, adapterConfig: {
      provider: "acpx", acpxAgent: "claude",
      env: { RELEASE_WEBHOOK: { type: "plain", value: "***REDACTED***" } },
    } }), chainOfCommand: [], access: { canAssignTasks: false, taskAssignSource: "none" as const, membership: null, grants: [] } };
    const Settings = variant === "current" ? ConfigurationTab : ClassicConfigurationTab;
    await act(async () => renderFormView(root, createFormQueryClient(), <MemoryRouter>
      <Settings agent={agent} companyId="company-1" content="secrets"
        onDirtyChange={vi.fn()} onSaveActionChange={vi.fn()} onCancelActionChange={vi.fn()} onSavingChange={vi.fn()}
        updatePermissions={{ mutate: vi.fn(), isPending: false }} />
    </MemoryRouter>));
    await flushReact();

    expect(container.querySelector<HTMLInputElement>('input[aria-label="Variable name"]')?.value).toBe("RELEASE_WEBHOOK");
    expect(container.querySelector<HTMLInputElement>('input[aria-label="Variable value"]')?.value).toBe("***REDACTED***");
    expect(container.textContent).toContain("Environment variables");
    expect(container.textContent).toContain("Secret access");
    expect(container.textContent).not.toContain("No environment variables");
  });

  it("shows concise Environment copy when one runnable non-local environment exists", async () => {
    const result = await renderForm(e2bEnvironments());
    roots.push(result.root);

    const text = result.container.textContent ?? "";
    const selector = await environmentOptions(result.container);

    expect(text).toContain("Environment");
    expect(text).toContain("Environment override");
    expect(selector?.textContent).toContain("Default: Local");
    expect(selector?.textContent).toContain("E2B · sandbox");
    expect(text).not.toContain("Execution");
    expect(text).not.toContain("Leave this unset to inherit the instance default");
    expect(text).not.toContain("Inherit instance default");
  });

  it("shows the environment override for Grok local agents", async () => {
    const result = await renderForm(
      e2bEnvironments(),
      { adapterType: "grok_local" },
    );
    roots.push(result.root);

    const text = result.container.textContent ?? "";
    const selector = await environmentOptions(result.container);

    expect(text).toContain("Environment override");
    expect(selector?.textContent).toContain("E2B · sandbox");
  });

  it("shows the environment override for Kimi local agents", async () => {
    const result = await renderForm(
      e2bEnvironments(),
      { adapterType: "kimi_local" },
    );
    roots.push(result.root);

    const text = result.container.textContent ?? "";
    const selector = await environmentOptions(result.container);

    expect(text).toContain("Environment override");
    expect(selector?.textContent).toContain("E2B · sandbox");
  });

  it.each(["workers", "boat-default", "boat-spare"].flatMap(current => [false, true].map(omitConfig => ({ current, omitConfig }))))(
    "keeps active captured sandbox choices and marks the archived current environment (current: $current, omit config: $omitConfig)",
    async ({ current, omitConfig }) => {
      // Gate-7's 200 list: 17 sandbox rows (one archived) + Local; no config keys.
      // Restricted readers intentionally receive config: {}, not provider credentials.
      const names = ["workers", "boat-plain", "boat-edge-cold", "boat-edge-cold2", "boat-edge-cold3", "boat-edge",
        "boat-paul-try", "boat-paul-smarty", "boat-default", "boat-small", "boat-snap", "boat-snap-short-idle (test, 5 min)",
        "boat-clean", "boat-sync", "boat-spare", "boat-plain-pt", "boat-standin"];
      const environments = names.map(name => {
        const environment = makeEnvironment({ id: name, name, driver: "sandbox", status: name === "boat-spare" ? "archived" : "active" });
        if (omitConfig) delete (environment as Partial<Environment>).config;
        return environment;
      });
      const fake = makeEnvironment({ id: "fake", name: "Internal probe", driver: "sandbox", config: { provider: "fake" } });
      const result = await renderForm([...environments, makeEnvironment({ id: "local", name: "Local" }), fake], {
        adapterType: "paperclip_runner", defaultEnvironmentId: current,
        adapterConfig: { provider: "pi_rpc", model: "saved-model", piRpcThinkingLevel: "medium" },
      });
      roots.push(result.root);
      const options = await environmentOptions(result.container);
      expect([...options.querySelectorAll('[role="option"]')].map(option => option.textContent)).toEqual([
        "Default: Local", ...names.filter(name => name !== "boat-spare").map(name => `${name} · sandbox`),
        ...(current === "boat-spare" ? ["boat-spare · sandbox (archived)"] : []),
      ]);
      expect(options.textContent).not.toContain("Internal probe");
      expect(options.querySelectorAll(`[data-value="${current}"]`)).toHaveLength(1);
      expect([...options.querySelectorAll<HTMLButtonElement>('[role="option"]')].filter(option => option.disabled).map(option => option.dataset.value))
        .toEqual(current === "boat-spare" ? ["boat-spare"] : []);
      if (current === "boat-spare") {
        expect(result.container.querySelector('[aria-label="Environment override"]')?.textContent).toContain("boat-spare · sandbox (archived)");
      }
      expect(result.onSave).not.toHaveBeenCalled();
      const next = current === "workers" ? "boat-small" : "workers";
      await clickElement(options.querySelector(`[data-value="${next}"]`));
      await clickByText(result.container, "Save");
      expect(result.onSave).toHaveBeenCalledWith({ defaultEnvironmentId: next });
    },
  );

  it.each(["sandbox", "ssh", "plugin"] as const)("does not offer an archived %s environment when creating an agent", async driver => {
    const result = await renderCreateForm([
      makeEnvironment({ id: "archived", name: "Old computer", driver, status: "archived" }),
      makeEnvironment({ id: "active", name: "Ready computer", driver: "sandbox" }),
    ]);
    roots.push(result.root);
    const options = await environmentOptions(result.container);
    expect([...options.querySelectorAll('[role="option"]')].map(option => option.textContent)).toEqual([
      "Default: Local", "Ready computer · sandbox",
    ]);
    await clickElement(options.querySelector('[data-value="active"]'));
    expect(result.onChange).toHaveBeenLastCalledWith({ defaultEnvironmentId: "active" });
  });

  it("keeps an existing non-runnable override visible so it can be cleared", async () => {
    const result = await renderForm(
      [
        makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
        makeEnvironment({
          id: "fake-sandbox-1",
          name: "Fake Sandbox",
          driver: "sandbox",
          config: { provider: "fake" },
        }),
      ],
      { defaultEnvironmentId: "fake-sandbox-1" },
    );
    roots.push(result.root);

    const text = result.container.textContent ?? "";
    const selector = await environmentOptions(result.container);

    expect(text).toContain("Environment override");
    expect(selector?.textContent).toContain("Default: Local");
    expect(selector?.textContent).toContain("Fake Sandbox · sandbox");
  });

  it.each(["Paperclip Sandbox", "Paperclip Computer", "Custom managed environment"])("labels the platform-managed instance default %s by its configured name", async (name) => {
    mockInstanceSettingsApi.get.mockResolvedValue({ defaultEnvironmentId: "managed-1" });
    const result = await renderForm([
      makeEnvironment({
        id: "managed-1",
        name,
        driver: "sandbox",
        config: { provider: "daytona" },
        metadata: { managedByPaperclip: true },
      }),
    ]);
    roots.push(result.root);

    const selector = await environmentOptions(result.container);

    expect(selector?.textContent).toContain(`Default: ${name}`);
    expect(selector?.textContent).toContain(name);
    expect(selector?.textContent).not.toContain("(sandbox)");
    expect(selector?.textContent).not.toContain("· sandbox");
  });

  it("uses Paperclip Sandbox while the managed default environment is unavailable", async () => {
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({ enableEnvironments: true, enableManagedSandboxOnly: true });
    mockInstanceSettingsApi.get.mockResolvedValue({ defaultEnvironmentId: null });
    const result = await renderForm([
      makeEnvironment({ id: "other-sandbox", name: "Other sandbox", driver: "sandbox", config: { provider: "daytona" } }),
    ]);
    roots.push(result.root);

    const selector = await environmentOptions(result.container);
    expect(selector?.textContent).toContain("Default: Paperclip Sandbox");
    expect(selector?.textContent).not.toContain("Paperclip Computer");
  });

  it("renders non-local adapter config fields in the Adapter card", async () => {
    const result = await renderForm(
      [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })],
      {
        adapterType: "hermes_gateway",
        adapterConfig: {
          apiBaseUrl: "http://127.0.0.1:8642",
          apiKey: { type: "secret_ref", secretId: "11111111-1111-4111-8111-111111111111" },
        },
      },
    );
    roots.push(result.root);

    expect(result.container.querySelector('[data-testid="hermes-gateway-config-fields"]')).toBeTruthy();
    expect(result.container.textContent).toContain("Hermes Gateway fields");
  });

  it("tests a Codex agent after clearing the primary model to the adapter default", async () => {
    const result = await renderForm([
      makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    ], {
      adapterConfig: { model: "gpt-5.4" },
    }, {
      showAdapterTestEnvironmentButton: true,
    });
    roots.push(result.root);

    const modelButton = Array.from(result.container.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "gpt-5.4",
    );
    expect(modelButton).toBeTruthy();

    await act(async () => {
      modelButton?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const defaultButton = Array.from(document.body.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "Default",
    );
    expect(defaultButton).toBeTruthy();

    await act(async () => {
      defaultButton?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    const testButton = Array.from(result.container.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "Test",
    );
    expect(testButton).toBeTruthy();

    await act(async () => {
      testButton?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledTimes(1);
    expect(mockAgentsApi.testEnvironment.mock.calls[0]?.[2]).toMatchObject({
      adapterConfig: {},
    });
    const adapterConfig = (mockAgentsApi.testEnvironment.mock.calls[0]?.[2] as {
      adapterConfig: Record<string, unknown>;
    }).adapterConfig;
    expect(adapterConfig).not.toHaveProperty("model");
    expect(result.container.textContent).not.toContain("Cannot read properties of undefined");
  });

  it("qualifies an existing native runner's saved computer before its normal Test", async () => {
    const computer = makeEnvironment({ id: "saved-computer", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } });
    const order: string[] = [];
    mockAgentsApi.qualifyRunner.mockImplementation(async () => {
      order.push("qualification");
      return { ok: true, driver: "sandbox", details: { platformQualificationRecorded: true } };
    });
    mockAgentsApi.testEnvironment.mockImplementation(async () => {
      order.push("runtime");
      return { adapterType: "paperclip_runner", status: "pass", checks: [], testedAt: new Date(0).toISOString() };
    });
    const result = await renderForm([computer], { adapterType: "paperclip_runner", defaultEnvironmentId: computer.id,
      adapterConfig: { provider: "opencode", model: "example/model" } }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);
    await runTest(result.container);
    expect(mockAgentsApi.qualifyRunner).toHaveBeenCalledWith("agent-1", computer.id, "company-1");
    expect(order).toEqual(["qualification", "runtime"]);
    expect(result.onSave).not.toHaveBeenCalled();
  });

  it("tests an available managed runner directly without a separate qualification request", async () => {
    const computer = makeEnvironment({ id: "managed-computer", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "replacement-snapshot" }, metadata: { managedByPaperclip: true } });
    mockAdaptersApi.list.mockResolvedValue([
      { type: "opencode_local", supportedRunners: ["legacy", "paperclip"], defaultRunner: "paperclip" },
      { type: "paperclip_runner", supportedRunners: ["paperclip"], defaultRunner: "paperclip" },
    ]);
    mockAgentsApi.qualifyRunner.mockRejectedValue(new Error("Separate qualification is unavailable."));
    const result = await renderForm([computer], { adapterType: "paperclip_runner", defaultEnvironmentId: computer.id,
      adapterConfig: { provider: "opencode", model: "example/model" } }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);
    await runTest(result.container);
    expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledWith("company-1", "paperclip_runner",
      expect.objectContaining({ environmentId: computer.id }));
  });

  it.each(["failed", "missing-proof"])("does not run the native runtime test after %s saved-computer qualification", async state => {
    const computer = makeEnvironment({ id: "saved-computer", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } });
    mockAgentsApi.qualifyRunner.mockResolvedValue({ ok: state !== "failed", driver: "sandbox", summary: "Computer test failed.",
      details: { platformQualificationRecorded: false } });
    const result = await renderForm([computer], { adapterType: "paperclip_runner", defaultEnvironmentId: computer.id,
      adapterConfig: { provider: "opencode" } }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);
    await runTest(result.container);
    expect(mockAgentsApi.qualifyRunner).toHaveBeenCalledTimes(1);
    expect(mockAgentsApi.testEnvironment).not.toHaveBeenCalled();
    expect(result.container.textContent).toContain("Computer test failed.");
  });

  it.each(["openai_dot", "muse", "pool"])("does not turn the %s readiness preview into a computer qualification", async provider => {
    const computer = makeEnvironment({ id: "saved-computer", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } });
    mockAgentsApi.qualifyRunner.mockResolvedValue({ ok: true, driver: "sandbox", details: { platformQualificationRecorded: true } });
    const result = await renderForm([computer], { adapterType: "paperclip_runner", defaultEnvironmentId: computer.id,
      adapterConfig: { provider: provider === "pool" ? "opencode" : provider },
      ...(provider === "pool" ? { runtimeConfig: { aiConnection: { mode: "router", connectionId: "a8d3a9a3-9866-49d8-93d6-c497ae090d05" } } } : {}) },
      { showAdapterTestEnvironmentButton: true, compactTestFeedback: true });
    roots.push(result.root);
    await clickByText(result.container, provider === "pool" ? "Run test" : "Check setup");
    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledTimes(1);
    expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
  });

  it("does not run a native test after settings change during computer qualification", async () => {
    const computer = makeEnvironment({ id: "saved-computer", driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } });
    let finish: (() => void) | undefined;
    mockAgentsApi.qualifyRunner.mockImplementation(() => new Promise(resolve => {
      finish = () => resolve({ ok: true, driver: "sandbox", details: { platformQualificationRecorded: true } });
    }));
    const result = await renderForm([computer], { adapterType: "paperclip_runner", defaultEnvironmentId: computer.id,
      adapterConfig: { provider: "opencode" } }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);
    await runTest(result.container);
    expect(mockAgentsApi.qualifyRunner).toHaveBeenCalledTimes(1);
    await act(async () => setInputValue(result.container.querySelector<HTMLInputElement>('[placeholder="Agent name"]')!, "Changed while testing"));
    await act(async () => finish!());
    await flushReact();
    expect(mockAgentsApi.testEnvironment).not.toHaveBeenCalled();
    expect(result.container.textContent).toContain("Agent settings changed during the test.");
  });

  it("does not qualify a draft computer through the native runtime Test", async () => {
    const computers = ["saved-computer", "draft-computer"].map(id => makeEnvironment({ id, driver: "sandbox", status: "active",
      config: { provider: "daytona", snapshot: "managed-snapshot" } }));
    const result = await renderForm(computers, { adapterType: "paperclip_runner", defaultEnvironmentId: computers[0]!.id,
      adapterConfig: { provider: "opencode" } }, { showAdapterTestEnvironmentButton: true });
    roots.push(result.root);
    await selectEnvironment(result.container, computers[1]!.id);
    await runTest(result.container);
    expect(mockAgentsApi.qualifyRunner).not.toHaveBeenCalled();
    expect(result.onSave).not.toHaveBeenCalled();
  });

  it("omits undefined adapter config entries when testing a create form with the default model", async () => {
    const result = await renderCreateForm([
      makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    ], {
      model: "",
    }, {
      showAdapterTestEnvironmentButton: true,
    });
    roots.push(result.root);

    const testButton = Array.from(result.container.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "Test",
    );
    expect(testButton).toBeTruthy();

    await act(async () => {
      testButton?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledTimes(1);
    expect(mockAgentsApi.testEnvironment.mock.calls[0]?.[2]).toMatchObject({
      adapterConfig: {},
    });
    const adapterConfig = (mockAgentsApi.testEnvironment.mock.calls[0]?.[2] as {
      adapterConfig: Record<string, unknown>;
    }).adapterConfig;
    expect(adapterConfig).not.toHaveProperty("model");
  });

  it("flushes pending environment variable edits before testing adapter config", async () => {
    const result = await renderForm([
      makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    ], {
      adapterConfig: {
        model: "gpt-5.4",
        env: { API_TOKEN: { type: "plain", value: "old-token" } },
      },
    }, {
      showAdapterTestEnvironmentButton: true,
    });
    roots.push(result.root);

    const valueInput = result.container.querySelector<HTMLInputElement>('input[aria-label="Variable value"]');
    expect(valueInput).toBeTruthy();

    await act(async () => {
      setInputValue(valueInput!, "draft-token");
    });
    await flushReact();

    const testButton = Array.from(result.container.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "Test",
    );
    expect(testButton).toBeTruthy();

    await act(async () => {
      testButton?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    expect(mockAgentsApi.testEnvironment).toHaveBeenCalled();
    for (const call of mockAgentsApi.testEnvironment.mock.calls) {
      expect(call).toEqual([
        "company-1",
        "codex_local",
        expect.objectContaining({
          adapterConfig: expect.objectContaining({
            env: { API_TOKEN: { type: "plain", value: "draft-token" } },
          }),
        }),
      ]);
    }
  });

  it("surfaces request failures instead of converting them into model test checks", async () => {
    mockAgentsApi.testEnvironment.mockRejectedValueOnce(new Error("Network unavailable"));

    const result = await renderForm([
      makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
    ], {
      adapterConfig: { model: "gpt-5.4" },
    }, {
      showAdapterTestEnvironmentButton: true,
    });
    roots.push(result.root);

    const testButton = Array.from(result.container.querySelectorAll("button")).find(
      (button) => button.textContent?.trim() === "Test",
    );
    expect(testButton).toBeTruthy();

    await act(async () => {
      testButton?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    await flushReact();

    expect(mockAgentsApi.testEnvironment).toHaveBeenCalledTimes(1);
    expect(result.container.textContent).toContain("Network unavailable");
  });

  it("moves through model options with the same keyboard controls as the harness picker", async () => {
    const curated = [
      { id: "claude-fable-5-1", label: "Claude Fable 5.1" },
      { id: "claude-opus-5-5", label: "Claude Opus 5.5" },
      { id: "claude-haiku-4-5", label: "Claude Haiku 4.5" },
      { id: "claude-opus-4-8", label: "Claude Opus 4.8" },
    ];
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    try {
      await act(() => root.render(<TooltipProvider>
        <ModelDropdown models={curated} value="" onChange={() => {}} open onOpenChange={() => {}} allowDefault={false} required groupByProvider={false} preserveOrder />
      </TooltipProvider>));
      const search = document.body.querySelector("input")!;
      await act(() => { search.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true })); });
      expect(document.activeElement?.textContent).toBe(curated[0].label);
      await act(() => { document.activeElement?.dispatchEvent(new KeyboardEvent("keydown", { key: "End", bubbles: true })); });
      expect(document.activeElement?.textContent).toBe(curated.at(-1)?.label);
      await act(() => { document.activeElement?.dispatchEvent(new KeyboardEvent("keydown", { key: "Home", bubbles: true })); });
      expect(document.activeElement?.textContent).toBe(curated[0].label);
    } finally {
      await act(() => root.unmount());
      container.remove();
    }
  });

  it("hides the Login button before Test and shows it after the adapter_auth_missing check for a Codex sandbox", async () => {
    mockAgentsApi.testEnvironment.mockResolvedValue(AUTH_MISSING_RESULT);
    const result = await renderCodexSandbox();
    roots.push(result.root);

    expect(findButton(result.container, "Sign in")).toBeFalsy();

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeTruthy();
  });

  it.each([
    ["auth_required", false], ["auth_required", true], ["failed", false],
  ] as const)("gates native Codex sandbox login on the shared auth check (%s, %s)", async (diagnostic, authentication) => {
    mockAgentsApi.testEnvironment.mockResolvedValue({
      adapterType: "paperclip_runner", status: "fail", testedAt: new Date(0).toISOString(),
      checks: [
        { code: `codex_hello_probe_${diagnostic}`, level: "error", message: "Native Codex setup failed." },
        ...(authentication ? [{ code: "adapter_auth_missing", level: "error", message: "The selected Codex account needs authentication." }] : []),
      ],
    });
    const result = await renderCodexSandbox({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    roots.push(result.root);
    expect(findButton(result.container, "Sign in")).toBeFalsy();
    await runTest(result.container);
    expect(Boolean(findButton(result.container, "Sign in"))).toBe(authentication);
    if (authentication) {
      await startLogin(result.container);
      expect(mockAgentsApi.startAdapterAuthLogin).toHaveBeenCalledWith("company-1", "codex_local", { environmentId: "sandbox-1" });
    } else {
      expect(mockAgentsApi.startAdapterAuthLogin).not.toHaveBeenCalled();
    }
  });

  it("hides the Codex login for a provider without the login pseudo-terminal capability", async () => {
    // The Codex device login runs on a real pseudo-terminal, so it needs a
    // provider that advertises the login pseudo-terminal capability. E2B reports
    // no capability, so the panel stays hidden even after the auth-missing check.
    mockAgentsApi.testEnvironment.mockResolvedValue(AUTH_MISSING_RESULT);
    const result = await renderForm(
      e2bEnvironments(),
      { adapterType: "codex_local", defaultEnvironmentId: "sandbox-1" },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("shows the login affordance and the displayed-code panel for a third adapter with a projected login capability", async () => {
    // The adapter is not a built-in. Its projected login capability drives the
    // login affordance and the panel, so the form reads the capability, not the
    // adapter name. The displayed-code panel shows the server code.
    mockAgentsApi.testEnvironment.mockResolvedValue(VENDOR_AUTH_MISSING_RESULT);
    const result = await renderVendorSandbox();
    roots.push(result.root);

    expect(findButton(result.container, "Sign in")).toBeFalsy();

    await runTest(result.container);

    // The projected capability gates the login affordance on for the third
    // adapter.
    expect(findButton(result.container, "Sign in")).toBeTruthy();

    await startLogin(result.container);

    // The displayed-code panel shows the one-time code and the authentication
    // URL. It shows no browser-code input, so the dispatcher picked the panel
    // from the projected `displayed_code` mode.
    expect(result.container.textContent).toContain("WXYZ-1234");
    expect(result.container.querySelector('input[aria-label="Browser code"]')).toBeFalsy();
  });

  it("shows the login affordance and the displayed-code panel for a Grok sandbox with a projected login capability", async () => {
    // The panel dispatcher reads the projected `displayed_code` mode from the
    // capability, the same way it does for Codex. It shows the Grok code and
    // URL.
    mockAgentsApi.testEnvironment.mockResolvedValue(GROK_AUTH_MISSING_RESULT);
    const result = await renderGrokSandbox();
    roots.push(result.root);

    expect(findButton(result.container, "Sign in")).toBeFalsy();

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeTruthy();

    await startLogin(result.container);

    expect(result.container.textContent).toContain("WXYZ-1234");
    expect(result.container.querySelector('input[aria-label="Browser code"]')).toBeFalsy();
  });

  it("hides the Login button before Test and shows it after the adapter_auth_missing check for a Claude sandbox", async () => {
    mockAgentsApi.testEnvironment.mockResolvedValue(CLAUDE_AUTH_MISSING_RESULT);
    const result = await renderClaudeSandbox();
    roots.push(result.root);

    expect(findButton(result.container, "Sign in")).toBeFalsy();

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeTruthy();
  });

  it("hides the Login button for a Claude sandbox whose provider lacks the setup-token login capability", async () => {
    mockAgentsApi.testEnvironment.mockResolvedValue(CLAUDE_AUTH_MISSING_RESULT);
    const result = await renderForm(
      e2bEnvironments(),
      { adapterType: "claude_local", defaultEnvironmentId: "sandbox-1" },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    await runTest(result.container);

    // E2B does not advertise the setup-token login capability, so the panel
    // stays hidden even after the auth-missing check.
    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("hides the Login button for a Daytona sandbox while the capabilities report no setup-token support", async () => {
    // Reproduces the reported defect: the Test carries the auth-missing check,
    // but the capabilities endpoint reports `supportsLoginPty: false`
    // for Daytona (a stale persisted plugin manifest). The gate hides the
    // panel. The server-side fix refreshes the persisted manifest so the
    // capability reports true and the panel shows (see the companion positive
    // test above).
    mockAgentsApi.testEnvironment.mockResolvedValue(CLAUDE_AUTH_MISSING_RESULT);
    mockEnvironmentsApi.capabilities.mockResolvedValue(
      getEnvironmentCapabilities(["claude_local", "codex_local"], {
        sandboxProviders: {
          daytona: { supportsLoginPty: false, displayName: "Daytona" },
        },
      }),
    );
    const result = await renderForm(
      daytonaEnvironments(),
      { adapterType: "claude_local", defaultEnvironmentId: "sandbox-1" },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("gates a pseudo-terminal login on the provider pty capability for a non-Claude adapter", async () => {
    // The gate reads the adapter login transport, not the adapter name. This
    // adapter is not `claude_local`, but its login runs on a pseudo-terminal.
    // The E2B provider reports no pty capability, so the panel stays hidden even
    // after the auth-missing check.
    mockAgentsApi.testEnvironment.mockResolvedValue(PTY_VENDOR_AUTH_MISSING_RESULT);
    const result = await renderForm(
      e2bEnvironments(),
      { adapterType: "pty_vendor_local", defaultEnvironmentId: "sandbox-1" },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("shows a pseudo-terminal login for a non-Claude adapter when the provider advertises pty support", async () => {
    // The same non-Claude pseudo-terminal adapter on Daytona. Daytona advertises
    // the pty capability, so the panel shows. This confirms the gate follows the
    // provider capability, not the adapter name.
    mockAgentsApi.testEnvironment.mockResolvedValue(PTY_VENDOR_AUTH_MISSING_RESULT);
    const result = await renderForm(
      daytonaEnvironments(),
      { adapterType: "pty_vendor_local", defaultEnvironmentId: "sandbox-1" },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeTruthy();
  });

  it("shows the Login button when a parent lifts the test feedback and renders the panel from the descriptor", async () => {
    // The create page hides the inline feedback branch and renders the test
    // result and the login panel itself. This harness mirrors that parent: it
    // lifts the feedback and renders `AdapterLoginPanel` from the lifted login
    // descriptor. Without the descriptor the Login button never appears.
    mockAgentsApi.testEnvironment.mockResolvedValue(AUTH_MISSING_RESULT);
    mockEnvironmentsApi.list.mockResolvedValue(daytonaEnvironments());

    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    const queryClient = createFormQueryClient();

    function LiftedFeedbackHarness() {
      const [login, setLogin] = useState<AdapterLoginDescriptor | null>(null);
      return (
        <>
          <AgentConfigForm
            mode="create"
            values={{
              ...defaultCreateValues,
              adapterType: "codex_local",
              defaultEnvironmentId: "sandbox-1",
            }}
            onChange={() => {}}
            hidePromptTemplate
            showAdapterTypeField={false}
            showAdapterTestEnvironmentButton
            onTestFeedbackChange={(feedback) => setLogin(feedback.login)}
          />
          {login && (
            <AdapterLoginPanel
              companyId={login.companyId}
              adapterType={login.adapterType}
              environmentId={login.environmentId}
            />
          )}
        </>
      );
    }

    await act(async () => {
      renderFormView(root, queryClient, <LiftedFeedbackHarness />);
    });
    await flushReact();

    expect(findButton(container, "Sign in")).toBeFalsy();

    await runTest(container);

    expect(findButton(container, "Sign in")).toBeTruthy();
  });

  it("does not show the Login button when the Test result has no adapter_auth_missing check", async () => {
    const result = await renderCodexSandbox();
    roots.push(result.root);

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("does not show the Login button when the effective environment is Local", async () => {
    mockAgentsApi.testEnvironment.mockResolvedValue(AUTH_MISSING_RESULT);
    const result = await renderForm(
      [makeEnvironment({ id: "local-1", name: "Local", driver: "local" })],
      {},
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("shows the Login button for an agent with no own environment under the managed-sandbox-only policy", async () => {
    // The agent has no own environment, so the login target resolves the same
    // way as the adapter Test target. The managed-sandbox-only policy redirects
    // that resolution from the hidden local environment to the managed sandbox.
    // The login affordance must read the managed sandbox, so it shows after the
    // auth-missing check. A login target that stayed local would hide the panel
    // for the target the real run uses.
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({
      enableEnvironments: true,
      enableManagedSandboxOnly: true,
    });
    mockAgentsApi.testEnvironment.mockResolvedValue(CLAUDE_AUTH_MISSING_RESULT);
    const result = await renderForm(
      [
        makeEnvironment({
          id: "local-1",
          name: "Local",
          driver: "local",
          metadata: { defaultForInstance: true },
        }),
        makeEnvironment({
          id: "managed-1",
          name: "Managed",
          driver: "sandbox",
          config: { provider: "daytona" },
          metadata: { managedByPaperclip: true },
        }),
      ],
      { adapterType: "claude_local", defaultEnvironmentId: null },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    expect(findButton(result.container, "Sign in")).toBeFalsy();

    await runTest(result.container);

    expect(findButton(result.container, "Sign in")).toBeTruthy();
  });

  it("keeps the Login button hidden under the managed-sandbox-only policy when no managed sandbox is available", async () => {
    // The policy is on, but no managed sandbox environment exists, so the login
    // target resolution fails closed. The render catches that failure and
    // resolves no login environment, so the affordance stays hidden. The Test
    // surfaces the same case as a fail-closed error.
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({
      enableEnvironments: true,
      enableManagedSandboxOnly: true,
    });
    mockAgentsApi.testEnvironment.mockResolvedValue(CLAUDE_AUTH_MISSING_RESULT);
    const result = await renderForm(
      [
        makeEnvironment({
          id: "local-1",
          name: "Local",
          driver: "local",
          metadata: { defaultForInstance: true },
        }),
      ],
      { adapterType: "claude_local", defaultEnvironmentId: null },
      { showAdapterTestEnvironmentButton: true },
    );
    roots.push(result.root);

    expect(findButton(result.container, "Sign in")).toBeFalsy();
  });

  it("shows the loading state while the session starts and the prompt is not ready", async () => {
    mockAgentsApi.testEnvironment.mockResolvedValue(AUTH_MISSING_RESULT);
    mockAgentsApi.getAdapterAuthLoginStatus.mockResolvedValue({
      sessionId: "session-1",
      environmentId: "sandbox-1",
      status: "starting",
      expiresAt: null,
      failure: null,
      prompt: null,
    });
    const result = await renderCodexSandbox();
    roots.push(result.root);

    await runTest(result.container);
    await startLogin(result.container);

    expect(result.container.textContent).toContain("Preparing...");
    expect(result.container.textContent).not.toContain("https://");
  });

  it("shows expiry for an ended OpenAI session after its code deadline", async () => {
    const container = document.createElement("div");
    const root = createRoot(container);
    roots.push(root);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    mockAgentsApi.getAdapterAuthLoginStatus.mockResolvedValue({
      sessionId: "session-1", environmentId: "sandbox-1", status: "waiting_for_user",
      expiresAt: new Date(Date.now() - 1).toISOString(),
      prompt: { url: "https://auth.example.test/device", code: "WXYZ-1234" },
    });
    await act(() => root.render(
      <QueryClientProvider client={client}>
        <OnboardingSignInMark.Provider value={<span />}>
          <AdapterLoginPanel companyId="company-1" environmentId="sandbox-1"
            adapterType="codex_local" autoStart chrome="onboarding" />
        </OnboardingSignInMark.Provider>
      </QueryClientProvider>,
    ));
    await vi.waitFor(() => expect(container.textContent).toContain("WXYZ-1234"));
    expect(container.textContent).not.toContain("This sign-in expired.");
    client.setQueryData(["adapter-login-status", "company-1", "codex_local", "session-1"], {
      sessionId: "session-1", environmentId: "sandbox-1", status: "failed", prompt: null,
      expiresAt: new Date(Date.now() - 1).toISOString(),
      failure: { reason: "login_command_failed", message: null },
    });
    await vi.waitFor(() => expect(container.textContent).toContain("This sign-in expired."));
    expect(container.textContent).toContain("Retry sign in");
  });

  it.each([
    ["codex_local", mockAgentsApi.getActiveAdapterAuthLoginSession, mockAgentsApi.startAdapterAuthLogin],
    ["claude_local", mockAgentsApi.getActiveClaudeSetupTokenLoginSession, mockAgentsApi.startClaudeSetupTokenLogin],
  ])("shows another computer's active %s sign-in without retrying it or reporting it to Sentry", async (adapterType, getActive, start) => {
    const container = document.createElement("div");
    const root = createRoot(container);
    roots.push(root);
    const reportError = vi.fn();
    const client = createAppQueryClient({
      connectivity: { reportError: () => {}, getSnapshot: () => ({ status: "online" }) as ReturnType<ConnectivityStore["getSnapshot"]> },
      reportError,
    });
    getActive.mockResolvedValue({
      sessionId: "session-other", agentId: "agent-2", environmentId: "sandbox-1", aiConnection: null,
    });
    // No stored Claude token: the status route answers 404.
    mockAgentsApi.getClaudeOAuthTokenStatus.mockRejectedValue(new ApiError("Not found", 404, null));
    await act(() => root.render(
      <QueryClientProvider client={client}>
        <AdapterLoginPanel companyId="company-1" environmentId="sandbox-1" adapterType={adapterType}
          requiresAgent agentId="agent-1" autoStart />
      </QueryClientProvider>,
    ));
    await vi.waitFor(
      () => expect(container.textContent).toContain("Another sign-in attempt is active."),
      { timeout: 10_000 },
    );
    expect(getActive).toHaveBeenCalledTimes(1);
    expect(start).not.toHaveBeenCalled();
    expect(reportError).not.toHaveBeenCalled();
    client.clear();
  }, 15_000);

  it("blocks the displayed login code from session replay", async () => {
    mockAgentsApi.testEnvironment.mockResolvedValue(AUTH_MISSING_RESULT);
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    await act(async () => {
      root.render(
        <QueryClientProvider client={queryClient}>
          <ToastProvider>
            <TooltipProvider>
              <AgentConfigForm
                mode="edit"
                agent={makeAgent({ defaultEnvironmentId: "sandbox-1" })}
                onSave={vi.fn()}
                hidePromptTemplate
                showAdapterTypeField={false}
                showAdapterTestEnvironmentButton
              />
            </TooltipProvider>
          </ToastProvider>
        </QueryClientProvider>,
      );
    });
    await flushReact();

    await clickByText(container, "Test");
    await clickByText(container, "Sign in");
    await flushReact();

    expect(isBlockedFromReplay("WXYZ-1234", document.body)).toBe(true);
  });

  it("offers Google Antigravity in the Harness dropdown, displays its logo, exposes Daytona and Unikraft environments, and saves native ACPX config", async () => {
    mockEnvironmentsApi.list.mockResolvedValue([
      makeEnvironment({ id: "local-1", name: "Local", driver: "local" }),
      makeEnvironment({ id: "daytona-sbx", name: "Paperclip Sandbox", driver: "sandbox", config: { provider: "daytona" } }),
      makeEnvironment({ id: "daytona-plugin", name: "Paperclip Sandbox (Daytona)", driver: "plugin", config: { pluginKey: "paperclip-cloud.plugin-agent-computer", driverKey: "daytona-tasks" } }),
      makeEnvironment({ id: "unikraft-computer", name: "Paperclip Computer", driver: "plugin", config: { pluginKey: "paperclip-cloud.plugin-agent-computer", driverKey: "tasks" } }),
    ]);
    mockInstanceSettingsApi.getExperimental.mockResolvedValue({
      enableEnvironments: true,
      enableNativeRunner: false,
    });
    const onSave = vi.fn().mockResolvedValue(undefined);
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    await act(async () => {
      root.render(
        <QueryClientProvider client={queryClient}>
          <ToastProvider>
            <TooltipProvider>
              <AgentConfigForm
                mode="edit"
                agent={makeAgent({ adapterType: "process", adapterConfig: {} })}
                onSave={onSave}
                hidePromptTemplate
                showAdapterTypeField
              />
            </TooltipProvider>
          </ToastProvider>
        </QueryClientProvider>,
      );
    });
    await flushReact();

    const harnessTrigger = container.querySelector<HTMLButtonElement>('button[aria-label="Harness"]');
    expect(harnessTrigger).not.toBeNull();
    await act(async () => {
      harnessTrigger!.click();
    });
    await flushReact();

    const antigravityOption = Array.from(document.body.querySelectorAll<HTMLElement>('[data-value="antigravity_runtime"]'))[0];
    expect(antigravityOption).toBeDefined();
    expect(antigravityOption!.textContent).toContain("Google Antigravity");
    expect(antigravityOption!.querySelector('img[src="/brands/apps/antigravity.svg"]')).not.toBeNull();

    await act(async () => {
      antigravityOption!.click();
    });
    await flushReact();

    // Top Harness trigger displays Google Antigravity with its logo, and redundant inner ACP agent dropdown is hidden.
    expect(container.querySelector('button[aria-label="Harness"]')?.textContent).toContain("Google Antigravity");
    expect(container.querySelector('button[aria-label="Harness"] img[src="/brands/apps/antigravity.svg"]')).not.toBeNull();
    expect(container.querySelector('button[aria-label="ACP agent"]')).toBeNull();

    // Both Daytona sandbox/plugin and Unikraft Paperclip Computer environments are selectable.
    const envTrigger = Array.from(container.querySelectorAll<HTMLButtonElement>("button")).find(
      (button) => button.textContent?.includes("Default: Local"),
    );
    expect(envTrigger).toBeDefined();
    await act(async () => {
      envTrigger!.click();
    });
    await flushReact();
    expect(document.body.textContent).toContain("Paperclip Sandbox");
    expect(document.body.textContent).toContain("Paperclip Sandbox (Daytona)");
    expect(document.body.textContent).toContain("Paperclip Computer");

    await clickByText(container, "Save");
    expect(onSave).toHaveBeenCalledTimes(1);
    expect(onSave).toHaveBeenCalledWith(expect.objectContaining({
      adapterType: "paperclip_runner",
      replaceAdapterConfig: true,
      adapterConfig: expect.objectContaining({
        provider: "acpx",
        acpxAgent: "antigravity",
        lifecycleMode: "per_turn",
      }),
    }));
  });

  it("displays an existing Antigravity paperclip_runner agent as Google Antigravity without exposing internal runner harness pickers", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    await act(async () => {
      root.render(
        <QueryClientProvider client={queryClient}>
          <ToastProvider>
            <TooltipProvider>
              <AgentConfigForm
                mode="edit"
                agent={makeAgent({
                  adapterType: "paperclip_runner",
                  adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-3.8-flash-low", lifecycleMode: "per_turn" },
                })}
                onSave={vi.fn()}
                hidePromptTemplate
                showAdapterTypeField
              />
            </TooltipProvider>
          </ToastProvider>
        </QueryClientProvider>,
      );
    });
    await flushReact();

    expect(container.querySelector('button[aria-label="Harness"]')?.textContent).toContain("Google Antigravity");
    expect(container.querySelector('button[aria-label="Harness"] img[src="/brands/apps/antigravity.svg"]')).not.toBeNull();
    expect(container.querySelector('button[aria-label="ACP agent"]')).toBeNull();
  });

  it("displays an existing Copilot paperclip_runner agent as GitHub Copilot and keeps its saved model on re-selection", async () => {
    const onSave = vi.fn().mockResolvedValue(undefined);
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    await act(async () => {
      root.render(
        <QueryClientProvider client={queryClient}>
          <ToastProvider>
            <TooltipProvider>
              <AgentConfigForm
                mode="edit"
                agent={makeAgent({
                  adapterType: "paperclip_runner",
                  adapterConfig: { provider: "acpx", acpxAgent: "copilot", model: "gpt-5.4", lifecycleMode: "per_turn" },
                })}
                onSave={onSave}
                hidePromptTemplate
                showAdapterTypeField
              />
            </TooltipProvider>
          </ToastProvider>
        </QueryClientProvider>,
      );
    });
    await flushReact();

    const harnessTrigger = container.querySelector<HTMLButtonElement>('button[aria-label="Harness"]');
    expect(harnessTrigger?.textContent).toContain("GitHub Copilot");
    expect(harnessTrigger?.querySelector('img[src="/brands/apps/github-copilot.svg"]')).not.toBeNull();
    expect(container.querySelector('button[aria-label="ACP agent"]')).toBeNull();
    expect(container.textContent).toContain("gpt-5.4");

    await act(async () => {
      harnessTrigger!.click();
    });
    await flushReact();
    const copilotOption = document.body.querySelector<HTMLElement>('[data-value="copilot_runtime"]');
    expect(copilotOption).not.toBeNull();
    await act(async () => {
      copilotOption!.click();
    });
    await flushReact();

    // Re-selecting the active Copilot harness is a no-op and preserves the saved model.
    expect(container.textContent).toContain("gpt-5.4");
    expect(container.textContent).not.toContain("Unsaved changes");
  });

  it("keeps native ACPX harnesses opt-in on AdapterTypeDropdown so raw adapter callers never offer them", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    roots.push(root);
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });

    await act(async () => {
      root.render(
        <QueryClientProvider client={queryClient}>
          <AdapterTypeDropdown value="codex_local" onChange={vi.fn()} disabledTypes={new Set()} />
        </QueryClientProvider>,
      );
    });
    await flushReact();

    const trigger = container.querySelector<HTMLButtonElement>('button[aria-label="Harness"]');
    expect(trigger).not.toBeNull();
    await act(async () => {
      trigger!.click();
    });
    await flushReact();

    expect(document.body.querySelector('[data-value="antigravity_runtime"]')).toBeNull();
    expect(document.body.querySelector('[data-value="copilot_runtime"]')).toBeNull();
  });
});
