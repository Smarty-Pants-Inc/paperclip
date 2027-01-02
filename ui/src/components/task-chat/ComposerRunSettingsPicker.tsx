import { uiStyle } from "@/lib/ui-refresh";
import { useContext, useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode, type Ref } from "react";
import { useQuery } from "@tanstack/react-query";
import { ArrowLeft, Check, ChevronDown, ChevronRight, Plus, RotateCcw, Search, X, Zap } from "lucide-react";
import { aiConnectionBindingSchema, aiRoutingHarness, aiRuntimeConnectionBindingSchema, agentHarnessType, type Agent, type IssueAssigneeAdapterOverrides, isMuseWireProvider } from "@paperclipai/shared";
import { useConnectionModels } from "@/components/ai-connections/useConnectionModels";
import { agentDisplayAdapterType, getAdapterLabel } from "@/adapters/adapter-display-registry";
import { agentsApi, type AdapterModel } from "@/api/agents";
import { useCloudInstance } from "@/hooks/useCloudInstance";
import { useCloudHarnessPolicy } from "@/hooks/useCloudHarnessPolicy";
import { queryKeys } from "@/lib/queryKeys";
import { ACCOUNT_BOUND_MODEL_DISCOVERY_QUERY_OPTIONS, nativeTaskModelCatalogOptions } from "@/lib/native-model-catalog";
import { cn } from "@/lib/utils";
import { modelAnswer, modelSettingLabel, useModelAnswers, withAnswerNames } from "@/lib/model-answers";
import { useMobileEntityPickerViewportStyle } from "@/hooks/useMobileEntityPickerViewportStyle";
import { confirmTaskEffortModel, getLastComposerEffort, readRecentTaskRunSettings, rememberComposerEffort, rememberTaskRunSettings } from "@/lib/recent-composer-effort";
import { getCompanyRecentAssigneeSelectionIds, trackRecentAssigneeSelection } from "@/lib/recent-assignees";
import { orderItemsBySelectedAndRecent } from "@/lib/recent-selections";
import type { InlineEntityOption } from "@/components/InlineEntitySelector";
import { Dialog, DialogClose, DialogContent, DialogTitle, DialogTrigger } from "@/components/ui/dialog";
import { Popover, PopoverAnchor, PopoverContent, PopoverTrigger } from "@/components/ui/popover";
import {
  composerCatalogProvider, composerDefaultModel, composerEfforts, composerFastAvailable, DEFAULT_COMPOSER_RUN_SETTINGS,
  EFFORT_LABELS, readComposerRunSettings, supportsComposerModel,
  type ComposerRunSettings,
} from "./composer-run-settings";
import "./composer-run-settings.css";
import { ToolDisplayContext } from "./expansion-state";
import { useReasoningDisplay, type ReasoningDisplay } from "./reasoning-display";
import { AgentChatDeliverySetting } from "./agent-chat-delivery";

interface Props {
  companyId: string;
  assigneeValue: string;
  currentAssigneeValue: string;
  options: InlineEntityOption[];
  agents: ReadonlyMap<string, Agent>;
  overrides?: IssueAssigneeAdapterOverrides | null;
  settings: ComposerRunSettings | null;
  rememberTaskSettings?: boolean;
  onSettingsChange: (settings: ComposerRunSettings | null) => void;
  onAssigneeChange: (value: string) => void;
  /** Conversations keep their agent identity; only model/effort is editable here. */
  allowAssigneeChange?: boolean;
  disabled?: boolean;
  mobile?: boolean;
  /** The phone row uses a single two-line model/level trigger. */
  triggerLayout?: "inline" | "stacked";
  triggerRef?: Ref<HTMLButtonElement>;
  /** Storybook can supply a fixed catalog; the app loads it for the selected harness. */
  modelOptionsOverride?: readonly (AdapterModel & { detail?: string })[];
  renderAssigneeIdentity?: (value: string, label: string, placement: "trigger" | "option") => ReactNode;
  /** Initial presentation state for embedded examples; ordinary composers start closed. */
  initialOpen?: boolean;
  initialView?: "settings" | "agents" | "models";
  initialModelSearch?: string;
  initialAssigneeSearch?: string;
  /** The live reply cannot take a steer: the agent's Steer default is shown as waiting instead. */
  steerUnavailable?: boolean;
  /** Agent Chat only: the agent's default for a message sent while it works. A task chat never interrupts this way. */
  showDeliveryDefault?: boolean;
}

const PICKER_HARNESS_LABEL_OVERRIDES: Record<string, string> = {
  antigravity_runtime: "Antigravity",
  muse: "Muse",
  claude_managed: "Claude Managed",
  aws_agentcore: "AWS AgentCore",
};

const NO_ASSIGNEE_OPTION: InlineEntityOption = { id: "", label: "No assignee", searchText: "Unassigned" };
const RECENT_ASSIGNEE_LIMIT = 5;

function harnessLabel(agent: Agent | undefined): string {
  if (!agent) return "Choose an agent";
  const displayType = agentDisplayAdapterType(agent);
  const providerKey = displayType === "paperclip_runner" && typeof agent.adapterConfig?.provider === "string"
    ? agent.adapterConfig.provider
    : displayType;
  const harness = PICKER_HARNESS_LABEL_OVERRIDES[providerKey] ?? getAdapterLabel(displayType);
  const provider = composerCatalogProvider(agent);
  return provider === "openrouter" ? `${harness} · OpenRouter` : harness;
}

function unavailableModelReason(agent: Agent | undefined): string {
  if (!agent) return "Choose an agent to select its model and effort.";
  if (agent.adapterType === "paperclip_runner" && agent.adapterConfig.provider === "own_computer") return "The program on this person's computer chooses its model.";
  if (agent.adapterType === "paperclip_runner" && agent.adapterConfig.provider === "muse") return "Muse chooses its model and effort. Paperclip has no per-task override.";
  if (agent?.adapterType === "process") return "This agent runs a command. Its harness does not expose a model or effort setting.";
  if (agent?.adapterType === "http") return "This agent calls an HTTP endpoint. The destination service chooses its model.";
  return "This gateway chooses its model remotely; Paperclip has no per-task model setting for it.";
}

function AnimatedBody({ children }: { children: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  const [height, setHeight] = useState<number | null>(null);
  useLayoutEffect(() => {
    const element = ref.current;
    if (!element) return;
    const measure = () => setHeight(element.getBoundingClientRect().height);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return <div className="composer-run-settings-height" style={{ height: height ?? "auto" }}><div ref={ref}>{children}</div></div>;
}

export function ComposerRunSettingsPicker({
  companyId, assigneeValue, currentAssigneeValue, options, agents, overrides,
  settings, rememberTaskSettings = false, onSettingsChange, onAssigneeChange, allowAssigneeChange = true, disabled = false, mobile: mobileProp, triggerRef, modelOptionsOverride, renderAssigneeIdentity,
  triggerLayout = "inline",
  initialOpen = false, initialView = "settings", initialModelSearch = "", initialAssigneeSearch = "", steerUnavailable = false, showDeliveryDefault = false,
}: Props) {
  const [open, setOpen] = useState(initialOpen);
  const [requestedView, setView] = useState<"settings" | "agents" | "models">(initialView);
  const [modelSearch, setModelSearch] = useState(initialModelSearch);
  const [assigneeSearch, setAssigneeSearch] = useState(initialAssigneeSearch);
  const [highlightedAssignee, setHighlightedAssignee] = useState(0);
  const [narrow, setNarrow] = useState(() => typeof window !== "undefined" && typeof window.matchMedia === "function" && window.matchMedia("(max-width: 639px)").matches);
  useEffect(() => {
    if (typeof window.matchMedia !== "function") return;
    const query = window.matchMedia("(max-width: 639px)");
    const update = () => setNarrow(query.matches);
    query.addEventListener("change", update);
    return () => query.removeEventListener("change", update);
  }, []);
  const mobile = mobileProp ?? narrow;
  const mobileViewportStyle = useMobileEntityPickerViewportStyle(open);
  const agentId = assigneeValue.startsWith("agent:") ? assigneeValue.slice(6) : "";
  const agent = agents.get(agentId);
  const reasoning = useReasoningDisplay(agent?.adapterType, agentId || null, companyId);
  const toolDisplay = useContext(ToolDisplayContext);
  const cloud = Boolean(useCloudInstance());
  const harnessPolicy = useCloudHarnessPolicy();
  const modelSupported = supportsComposerModel(agent) && (!cloud || Boolean(agent && harnessPolicy.isCloudHarnessAllowed(agent.adapterType, agent.adapterConfig)));
  const view = (requestedView === "models" && !modelSupported) || (requestedView === "agents" && !allowAssigneeChange)
    ? "settings"
    : requestedView;
  const provider = composerCatalogProvider(agent);
  const isMuseRunner = agent?.adapterType === "paperclip_runner" && isMuseWireProvider(provider);
  useEffect(() => {
    if (isMuseRunner && settings !== null) onSettingsChange(null);
  }, [isMuseRunner, settings, onSettingsChange]);
  const binding = aiRuntimeConnectionBindingSchema.safeParse(agent?.runtimeConfig?.aiConnection).data;
  const poolId = binding?.mode === "router" ? binding.connectionId : undefined;
  const nativeCatalog = nativeTaskModelCatalogOptions(agent);
  const acpxAgent = agent?.adapterType === "paperclip_runner" && provider === "acpx" && typeof agent.adapterConfig.acpxAgent === "string" ? agent.adapterConfig.acpxAgent : undefined;
  const connectionModels = useConnectionModels(agent && modelSupported && !modelOptionsOverride ? companyId : null, aiConnectionBindingSchema.safeParse(agent?.runtimeConfig?.aiConnection).data, aiRoutingHarness(agent?.adapterType ?? "", provider, acpxAgent));
  const preferenceScope = rememberTaskSettings && agent && modelSupported
    ? JSON.stringify([companyId, agentId, agent.adapterType, provider, acpxAgent, poolId])
    : null;
  const hasTaskOverrides = Boolean(rememberTaskSettings && overrides);
  const remembered = useMemo(
    () => preferenceScope && !hasTaskOverrides ? readRecentTaskRunSettings(preferenceScope) : undefined,
    [preferenceScope, hasTaskOverrides, settings],
  );
  const nativeCatalogScope = JSON.stringify(nativeCatalog ?? null);
  const requestNativeModels = Boolean(nativeCatalog && open && view !== "agents" && !modelOptionsOverride);
  const { data: fetchedData, isPending: modelsPending, isError: modelsError, refetch: refreshModels } = useQuery({
    queryKey: agent && modelSupported
      ? [...queryKeys.agents.adapterModels(companyId, agent.adapterType, agent.defaultEnvironmentId ?? null, provider), poolId ?? null, nativeCatalog ?? null, acpxAgent ?? null]
      : ["agents", "composer-models", "none"],
    queryFn: () => agentsApi.adapterModels(companyId, agent!.adapterType, {
      environmentId: agent!.defaultEnvironmentId ?? null, provider, poolId, acpxAgent, ...nativeCatalog,
    }),
    ...(nativeCatalog ? ACCOUNT_BOUND_MODEL_DISCOVERY_QUERY_OPTIONS : {}),
    // Pi still reads the server list for each model's pack levels when its connection names the models.
    enabled: Boolean(agent && modelSupported && !modelOptionsOverride && (!connectionModels || provider === "pi_rpc") && (!nativeCatalog || requestNativeModels)),
  });
  useEffect(() => {
    if (requestNativeModels) void refreshModels();
  }, [requestNativeModels, nativeCatalogScope, companyId, agent?.defaultEnvironmentId, refreshModels]);
  const fetchedModels = fetchedData ?? [];
  // Pi levels are unknown until discovery answers once; a failed discovery retries when the picker opens.
  const piLevelsFailed = provider === "pi_rpc" && !modelOptionsOverride && modelsError && fetchedData === undefined;
  useEffect(() => {
    if (open && piLevelsFailed) void refreshModels();
  }, [open, piLevelsFailed, refreshModels]);
  // The server resolves instance-declared models first and otherwise returns the
  // adapter's curated catalog. Do not replace a declared Codex list locally.
  // Fork: the choices name the model that answers and, beside it, the saved name.
  const modelAnswers = useModelAnswers();
  const models: readonly (AdapterModel & { detail?: string })[] = withAnswerNames(modelAnswers, modelOptionsOverride
    ?? connectionModels?.models ?? fetchedModels);
  const catalogPending = (connectionModels ? connectionModels.isLoading : modelsPending) && !modelOptionsOverride;
  // undefined: not known yet (discovery pending or failed); null: the server lists no pinned catalog.
  const piLevels = useMemo(() => {
    const source = modelOptionsOverride ?? fetchedData;
    if (provider !== "pi_rpc" || !source) return provider === "pi_rpc" ? undefined : null;
    // An empty list is known (the model offers no level both protocols accept), not unknown.
    const listed = source.filter(item => Array.isArray(item.levels));
    return listed.length ? new Map(listed.map(item => [item.id, item.levels!])) : null;
  }, [provider, modelOptionsOverride, fetchedData]);
  const base = assigneeValue === currentAssigneeValue
    ? readComposerRunSettings(overrides, agent?.adapterType, agent?.adapterConfig)
    : DEFAULT_COMPOSER_RUN_SETTINGS;
  const rememberedModel = remembered?.model ?? null;
  const selected = settings ?? { ...base, model: rememberedModel ?? base.model };
  const configuredModel = composerDefaultModel(agent);
  const model = selected.model ?? configuredModel;
  const modelName = models.find((item) => item.id === model)?.label ?? model ?? "";
  const catalogIds = models.map((item) => item.id);
  const effortValidatedForModel = remembered?.effort && remembered.effortModel === model;
  const knownEffortModels = effortValidatedForModel
    ? [...catalogIds, model]
    : catalogIds;
  const choices = composerEfforts(agent, model, knownEffortModels, piLevels);
  const [touchPreview, setTouchPreview] = useState<number | null>(null);
  const shownEffort = touchPreview === null ? selected.effort : choices[touchPreview - 1];
  const effort = shownEffort && choices.includes(shownEffort) ? shownEffort : null;
  const effortIndex = effort ? choices.indexOf(effort) + 1 : 0;
  const piLevel = agent?.adapterType === "pi_local" || provider === "pi_rpc";
  const defaultEffort = readComposerRunSettings({ adapterConfig: agent?.adapterConfig }, agent?.adapterType, agent?.adapterConfig, true).effort ?? (provider === "pi_rpc" ? "medium" : null);
  const effectiveEffort = piLevel ? selected.effort ?? defaultEffort : effort;
  const levelName = (value: string) => EFFORT_LABELS[value] ?? value;
  // A saved or inherited Pi level the model does not offer stays visible as such until the person replaces it.
  const unsupportedEffort = provider === "pi_rpc" && choices.length && effectiveEffort && !choices.includes(effectiveEffort) ? effectiveEffort : null;
  const unsupportedLabel = unsupportedEffort ? `${levelName(unsupportedEffort)}, not offered` : null;
  const effectiveEffortLabel = unsupportedLabel ?? (effectiveEffort ? levelName(effectiveEffort) : "Default");
  const nextEffort = effort ?? defaultEffort;
  const nextEffortLabel = unsupportedLabel ?? (nextEffort ? levelName(nextEffort) : "Default");
  const effortLabel = unsupportedLabel ?? (effort ? levelName(effort) : piLevel ? `Default (${nextEffortLabel})` : "Default");
  // Catalog labels are preferred. Until discovery returns, omit provider prefixes
  // without guessing a friendlier name for a custom model ID.
  // Fork: the closed composer has room for the answering model only.
  const answer = modelAnswer(modelAnswers, model);
  const shortModelName = answer?.shown ?? (modelName && modelName !== model ? modelName : (modelName || "Default").split("/").pop() || "Default");
  const stacked = triggerLayout === "stacked";
  const fastAvailable = composerFastAvailable(agent, model);
  const preferredEffort = hasTaskOverrides ? undefined : remembered ? remembered.effort : getLastComposerEffort(companyId);
  const restoredEffort = preferredEffort && choices.includes(preferredEffort) ? preferredEffort : null;
  // A delayed result may fill in effort for the draft settings we supplied.
  // Replacing those settings with a user edit or recovered draft cancels it.
  const pendingEffort = useRef<{ scope: string; settings: ComposerRunSettings } | null>(null);
  useEffect(() => {
    if (piLevel || !modelSupported || hasTaskOverrides) return; // ours: a Pi thinking level takes precedence over a remembered effort
    if (settings) {
      const pending = pendingEffort.current;
      if (!restoredEffort || pending?.settings !== settings || pending.scope !== preferenceScope) return;
    } else if (base.effort || (!rememberedModel && !restoredEffort)) {
      return;
    }
    if (preferenceScope && remembered && restoredEffort) {
      confirmTaskEffortModel(preferenceScope, remembered, model);
    }
    const next = { model: selected.model, effort: restoredEffort, fast: selected.fast };
    pendingEffort.current = preferenceScope && catalogPending && preferredEffort && !restoredEffort
      ? { scope: preferenceScope, settings: next }
      : null;
    onSettingsChange(next);
  }, [settings, modelSupported, piLevel, hasTaskOverrides, base.effort, rememberedModel, restoredEffort, catalogPending, preferredEffort, preferenceScope, remembered, model, selected.model, selected.fast, onSettingsChange]);
  const changed = Boolean(selected.model || selected.effort || selected.fast);
  const assigneeOptions = useMemo(() => {
    if (!open || view !== "agents") return [];
    const agentOptions: InlineEntityOption[] = [];
    const peopleOptions: InlineEntityOption[] = [];
    const available = new Set<string>();
    for (const item of options) {
      const { id } = item;
      if (!id) continue;
      available.add(id);
      if (id.startsWith("agent:")) agentOptions.push(item);
      else peopleOptions.push(item);
    }
    const recentIds = [...new Set(getCompanyRecentAssigneeSelectionIds(companyId))]
      .filter((id) => available.has(id));
    return orderItemsBySelectedAndRecent(
      [...agentOptions, ...peopleOptions, NO_ASSIGNEE_OPTION], null, recentIds, RECENT_ASSIGNEE_LIMIT,
    );
  }, [open, view, options, companyId]);
  const assigneeQuery = assigneeSearch.trim().toLowerCase();
  const filteredAssignees = !assigneeQuery ? assigneeOptions : assigneeOptions.filter((item) => {
    const optionAgent = agents.get(item.id.startsWith("agent:") ? item.id.slice(6) : "");
    return `${item.label} ${item.searchText ?? ""} ${optionAgent?.role ?? ""} ${harnessLabel(optionAgent)}`
      .toLowerCase().includes(assigneeQuery);
  });
  const query = modelSearch.trim();
  const filteredModels = models.filter((item) =>
    `${item.label} ${item.id}`.toLowerCase().includes(query.toLowerCase()));
  const exactMatch = models.some((item) => item.id.toLowerCase() === query.toLowerCase());
  const needsProvider = agent && (["opencode_local", "pi_local", "kimi_local"].includes(agent.adapterType)
    || (agent.adapterType === "paperclip_runner" && provider === "opencode"));
  const manualValid = query.length > 0 && !/\s/.test(query)
    && (!needsProvider || /^[^/]+\/.+[^/]$/.test(query))
    && (provider !== "openrouter" || /^openrouter\/[^/]+\/.+[^/]$/.test(query));

  const previousAgentId = useRef(agentId);
  useEffect(() => {
    if (previousAgentId.current === agentId) return;
    previousAgentId.current = agentId;
    setView((current) => current === "agents" ? "agents" : "settings");
    setModelSearch("");
  }, [agentId]);

  const chooseAssignee = (value: string) => {
    if (value) trackRecentAssigneeSelection(value, companyId);
    if (value !== assigneeValue || value === "") {
      onAssigneeChange(value);
      onSettingsChange(null);
    }
    setOpen(false);
    setView("settings");
    setAssigneeSearch("");
  };
  const saveSelection = (next: ComposerRunSettings, effortModel: string, effortPreference = next.effort) => {
    if (preferenceScope) rememberTaskRunSettings(preferenceScope, next.model, effortPreference, effortModel);
    onSettingsChange(next);
  };
  // A range can fire input on touch-down, before the browser recognizes a vertical pan.
  // Commit touch changes only on release; a scroll cancels the pointer instead.
  const effortTouch = useRef<{ id: number; value?: number } | null>(null);
  const chooseEffort = (index: number) => {
    const nextEffort = index === 0 ? null : choices[index - 1]!;
    // The Default position never silently drops a saved level the model does not offer; Reset does.
    if (nextEffort === null && unsupportedEffort && selected.effort === unsupportedEffort) return;
    rememberComposerEffort(companyId, nextEffort);
    saveSelection({ ...selected, effort: nextEffort }, model);
  };
  const chooseModel = (value: string | null) => {
    const effortModel = value ?? configuredModel;
    const nextChoices = composerEfforts(agent, effortModel, knownEffortModels, piLevels);
    const preferred = selected.effort ?? (piLevel ? null : preferredEffort);
    // A Pi chat's level changes only by an explicit level pick or reset, never as a side effect of a model pick:
    // a level the new model does not offer stays, is shown as not offered, and Send refuses it.
    const keepLevel = provider === "pi_rpc" && preferred;
    const next = { model: value, effort: preferred && (keepLevel || nextChoices.includes(preferred)) ? preferred : null, fast: false };
    if (preferenceScope && catalogPending && preferred && !nextChoices.length) {
      const validatedEffortModel = choices.includes(preferred) ? model : remembered?.effortModel ?? "";
      pendingEffort.current = { scope: preferenceScope, settings: next };
      saveSelection(next, validatedEffortModel, preferred);
    } else {
      saveSelection(next, effortModel);
    }
    setView("settings");
    setModelSearch("");
  };
  const reset = () => {
    rememberComposerEffort(companyId, null);
    saveSelection(DEFAULT_COMPOSER_RUN_SETTINGS, configuredModel);
  };
  const closeButton = mobile ? <DialogClose asChild><button type="button" aria-label="Close picker" className="grid size-8 place-items-center rounded-md text-muted-foreground hover:bg-accent"><X className="size-4" /></button></DialogClose> : null;
  const Trigger = mobile ? DialogTrigger : PopoverTrigger;
  const stackedModelTrigger = <Trigger asChild><button ref={triggerRef} type="button" disabled={disabled}
    aria-label={choices.length ? `Model and level: ${shortModelName}, ${nextEffortLabel}` : `Model: ${shortModelName}`}
    aria-haspopup="dialog" aria-expanded={open && view !== "agents"} onClick={() => setView("settings")}
    className="composer-run-settings-stacked-trigger flex min-w-0 max-w-full items-center justify-between gap-1 rounded-lg px-1 text-left hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50">
    <span className="min-w-0">
      <span data-testid="task-chat-composer-model-label" className="composer-run-settings-model-label block min-w-0 truncate text-foreground">{shortModelName}</span>
      {choices.length ? <span data-testid="task-chat-composer-level-label" className="composer-run-settings-level-label block truncate text-muted-foreground">{nextEffortLabel}</span> : null}
    </span>
    <ChevronDown className="size-3 shrink-0 text-muted-foreground" aria-hidden />
  </button></Trigger>;
  const modelTrigger = <button ref={allowAssigneeChange ? undefined : triggerRef} type="button" disabled={disabled} aria-label="Select model and effort" aria-haspopup="dialog" aria-expanded={open && view !== "agents"} onClick={() => { setView("settings"); if (allowAssigneeChange) setOpen(true); }}
    className="flex h-8 min-w-0 max-w-full items-center gap-1.5 rounded-full px-2.5 text-muted-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50">
    <span data-testid="task-chat-composer-model-label" className="min-w-0 truncate text-foreground/70">{open && !piLevel ? "Select model" : shortModelName}</span>
    {piLevel || (!open && effort) ? <span className={cn("shrink-0", !piLevel && "hidden sm:inline")} title={piLevel ? `Reasoning level: ${effectiveEffortLabel} (${selected.effort ? "chat override" : "agent default"})` : undefined}>{piLevel ? `· ${effectiveEffortLabel}` : effortLabel}</span> : null}
    <ChevronDown className="size-3 shrink-0" aria-hidden />
  </button>;
  const AssigneeHeader = allowAssigneeChange ? "button" : "div";
  const triggers = <div data-testid="task-chat-composer-selection" className={cn("flex min-w-0 max-w-full items-center text-xs font-medium", stacked ? "composer-run-settings-stacked" : "rounded-full bg-muted")}>
    {stacked && modelSupported ? stackedModelTrigger : <>
    {allowAssigneeChange ? <Trigger asChild><button ref={triggerRef} type="button" disabled={disabled} aria-label="Select assignee" data-testid="task-chat-composer-assignee"
      onClick={() => { setView("agents"); setHighlightedAssignee(0); }}
      className="flex h-8 min-w-0 max-w-full items-center gap-1.5 rounded-full px-2.5 hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50">
      {renderAssigneeIdentity?.(assigneeValue, agent?.name ?? "Unassigned", "trigger")}
      <span data-testid="task-chat-composer-assignee-label" className="min-w-0 truncate">{assigneeValue ? options.find((item) => item.id === assigneeValue)?.label ?? "Unassigned" : NO_ASSIGNEE_OPTION.label}</span>
      {!modelSupported ? <ChevronDown className="size-3 shrink-0 text-muted-foreground" aria-hidden /> : null}
    </button></Trigger> : null}
    {modelSupported ? <>
      {allowAssigneeChange ? <><span className="text-muted-foreground" aria-hidden>·</span>{modelTrigger}</> : <Trigger asChild>{modelTrigger}</Trigger>}
    </> : null}
    </>}
  </div>;

  const showDelivery = showDeliveryDefault && agent?.adapterType === "paperclip_runner";
  const rowFocus = "hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring";
  // A native select over the whole row: the row reads like Model's, and the platform's own picker opens on touch.
  const selectRow = (label: string, value: string, choices: readonly [string, string][], onChange: (value: string) => void, disabled = false) =>
    <label className={cn("composer-run-setting-row relative has-[select:focus-visible]:ring-2 has-[select:focus-visible]:ring-ring", disabled ? "opacity-60" : "hover:bg-accent")}>
      <span className="min-w-0 flex-1 truncate text-muted-foreground">{label}</span>
      <span className="shrink-0 font-medium" aria-hidden>{choices.find(([id]) => id === value)?.[1]}</span>
      <ChevronDown className="size-4 shrink-0 text-muted-foreground" aria-hidden />
      <select aria-label={label} value={value} disabled={disabled} onChange={event => onChange(event.target.value)}
        className="composer-run-setting-select appearance-none">
        {choices.map(([id, text]) => <option key={id} value={id}>{text}</option>)}
      </select>
    </label>;
  const body = view === "settings" ? <div className="min-h-0 overflow-y-auto overscroll-contain touch-pan-y p-2" data-testid="composer-run-settings-view">
    <div className="flex items-center gap-1">
      <AssigneeHeader type={allowAssigneeChange ? "button" : undefined} aria-label={allowAssigneeChange ? "Choose assignee" : undefined} onClick={allowAssigneeChange ? () => setView("agents") : undefined}
        className={cn("flex min-w-0 flex-1 items-center gap-2 rounded-md px-2 py-1 text-left", allowAssigneeChange && rowFocus)}>
        {renderAssigneeIdentity?.(assigneeValue, agent?.name ?? "Unassigned", "option") ?? <span className="grid size-6 shrink-0 place-items-center rounded-md bg-secondary text-xs font-semibold text-secondary-foreground">{agent?.name.slice(0, 1) ?? "?"}</span>}
        <span className="min-w-0 flex-1"><span className="block truncate text-sm font-medium">{agent?.name ?? options.find((item) => item.id === assigneeValue)?.label ?? "Unassigned"}</span><span className="block truncate text-xs text-muted-foreground">{harnessLabel(agent)}</span></span>
        {allowAssigneeChange ? <ChevronDown className="size-4 shrink-0 text-muted-foreground" aria-hidden /> : null}
      </AssigneeHeader>
      {!choices.length && modelSupported ? <button type="button" aria-label="Reset to agent default" title="Reset to agent default" disabled={!changed} onClick={reset} className="grid size-8 place-items-center rounded-md text-muted-foreground hover:bg-accent disabled:opacity-40"><RotateCcw className="size-4" /></button> : null}
      {closeButton}
    </div>
    {modelSupported ? <div className="mt-2">
      <button type="button" aria-label="Choose exact model" onClick={() => setView("models")} className={cn("composer-run-setting-row", rowFocus)}>
        <span className="shrink-0 text-muted-foreground">Model</span>
        <span className="min-w-0 flex-1 truncate text-right font-medium">{modelSettingLabel(modelAnswers, model) ?? (modelName || "Default")}</span>
        <ChevronRight className="size-4 shrink-0 text-muted-foreground" aria-hidden />
      </button>
      {choices.length ? <div className="px-2 pt-1">
        <div className="flex items-center gap-1">
          <label htmlFor="composer-run-effort" className="flex min-w-0 flex-1 items-center justify-between gap-2 text-sm">
            <span className="text-muted-foreground">Reasoning</span><strong data-testid="selected-effort" className="font-medium">{effortLabel}</strong>
          </label>
          {fastAvailable ? <button type="button" aria-label="Fast mode" aria-pressed={selected.fast} title="Fast mode" onClick={() => onSettingsChange({ ...selected, fast: !selected.fast })} className={cn("grid size-8 shrink-0 place-items-center rounded-md hover:bg-accent", selected.fast ? "composer-run-settings-accent bg-accent" : "text-muted-foreground")}><Zap className="size-4" /></button> : null}
          <button type="button" aria-label="Reset to agent default" title="Reset to agent default" disabled={!changed} onClick={reset} className="-mr-2 grid size-8 shrink-0 place-items-center rounded-md text-muted-foreground hover:bg-accent disabled:opacity-40"><RotateCcw className="size-4" /></button>
        </div>
        <div className="composer-run-effort-control" style={{ "--fill": `${effortIndex / choices.length * 100}%` } as CSSProperties}>
          <div className="composer-run-effort-rail" aria-hidden="true" />
          <div className="composer-run-effort-marks" aria-hidden="true">
            {[null, ...choices].map((choice, index) => <span key={choice ?? "default"} data-selected={index <= effortIndex} />)}
          </div>
          <input id="composer-run-effort" type="range" min={0} max={choices.length} step={1} value={effortIndex} aria-label={piLevel ? "Reasoning level" : "Effort"} aria-valuetext={effort ? EFFORT_LABELS[effort] ?? effort : unsupportedLabel ?? "Default"} aria-describedby="composer-run-effort-notes"
            onPointerDown={event => {
              if (event.isPrimary && event.pointerType === "touch") effortTouch.current = { id: event.pointerId };
            }}
            onPointerCancel={event => {
              if (effortTouch.current?.id !== event.pointerId) return;
              effortTouch.current = null;
              setTouchPreview(null);
            }}
            onPointerUp={event => {
              const touch = effortTouch.current;
              if (touch?.id !== event.pointerId) return;
              effortTouch.current = null;
              setTouchPreview(null);
              if (touch.value !== undefined) chooseEffort(touch.value);
            }}
            onChange={event => {
              const value = event.target.valueAsNumber;
              if (effortTouch.current) {
                effortTouch.current.value = value;
                setTouchPreview(value);
              } else chooseEffort(value);
            }}
            className="composer-run-effort-range" />
        </div>
        <div data-testid="composer-run-effort-ends" className="flex justify-between text-xs text-muted-foreground"><span>Default</span><span>{EFFORT_LABELS[choices[choices.length - 1]!] ?? choices[choices.length - 1]}</span></div>
        {/* A level never changes a sent message or the reply in progress: one line says when it takes effect. */}
        <p id="composer-run-effort-notes" role="status" className="mt-2 text-xs text-muted-foreground">
          {unsupportedEffort ? <span data-testid="composer-run-effort-unsupported" className="text-destructive">This model does not offer {levelName(unsupportedEffort)}. Choose a level{changed ? " or reset to the agent default" : ""} before you send.</span>
            : "Applies from your next message."}
        </p>
      </div> : provider === "pi_rpc" ? <div role="status" data-testid="composer-run-effort-unknown" className="mt-1 flex items-center gap-2 px-2 text-xs text-muted-foreground">
        <span className="min-w-0 flex-1">{piLevelsFailed ? "Couldn't load this model's reasoning levels." : piLevels === undefined ? "Loading reasoning levels…" : "This model is not in this chat's model catalog."}</span>
        {piLevelsFailed ? <button type="button" onClick={() => void refreshModels()} className="rounded-md px-2 py-1 text-foreground hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">Retry</button> : null}
      </div> : null}
    </div> : agent ? <div className="mt-2 rounded-md bg-muted/40 px-3 py-2 text-xs text-muted-foreground" data-testid="model-unavailable">{unavailableModelReason(agent)}</div> : null}
    {showDelivery || reasoning.supported || toolDisplay ? <div className="mt-2 border-t border-border pt-2" data-testid="composer-run-preferences">
      {showDelivery && agent ? <AgentChatDeliverySetting agent={agent} companyId={companyId} steerUnavailable={steerUnavailable} /> : null}
      {reasoning.supported ? selectRow("Show reasoning", reasoning.display, [["inline", "Inline"], ["folded", "Folded"]], value => reasoning.setDisplay(value as ReasoningDisplay), !reasoning.canSave) : null}
      {reasoning.supported && reasoning.error ? <p role="alert" className="px-2 pb-1 text-xs text-destructive">Couldn’t save Show reasoning. Check your connection and try again.</p> : null}
      {toolDisplay ? selectRow("Show tools", toolDisplay.full ? "full" : "condensed", [["condensed", "Condensed"], ["full", "Full"]], value => toolDisplay.setFull(value === "full")) : null}
    </div> : null}
  </div> : view === "agents" ? <div className="composer-run-settings-list-view p-2">
    <div className="flex items-center gap-2 px-1 py-1.5"><span className="min-w-0 flex-1 text-xs font-semibold">Choose assignee</span>{closeButton}</div>
    <div className="relative mt-2"><Search className="pointer-events-none absolute left-2.5 top-2.5 size-4 text-muted-foreground" aria-hidden /><input autoFocus type="search" aria-label="Search assignees" placeholder="Search assignees…" value={assigneeSearch} onChange={(event) => { setAssigneeSearch(event.target.value); setHighlightedAssignee(0); }} onKeyDown={(event) => {
      if (event.key === "ArrowDown" || event.key === "ArrowUp") { event.preventDefault(); setHighlightedAssignee((current) => filteredAssignees.length ? (current + (event.key === "ArrowDown" ? 1 : -1) + filteredAssignees.length) % filteredAssignees.length : 0); }
      if (event.key === "Enter" && filteredAssignees.length) { event.preventDefault(); chooseAssignee(filteredAssignees[Math.min(highlightedAssignee, filteredAssignees.length - 1)]!.id); }
    }} className={`h-9 w-full rounded-md border ${uiStyle("border-border bg-background pl-8 pr-2 text-sm outline-none placeholder:text-muted-foreground focus-visible:ring-2 focus-visible:ring-ring", "field-outline bg-background pl-8 pr-2 text-sm")}`} /></div>
    <div className="mt-2 min-h-0 max-h-60 overflow-y-auto overscroll-contain touch-pan-y" role="listbox" aria-label="Assignees">{filteredAssignees.map((item, index) => {
      const optionAgent = agents.get(item.id.startsWith("agent:") ? item.id.slice(6) : "");
      return <button key={item.id} type="button" role="option" aria-selected={item.id === assigneeValue} onMouseEnter={() => setHighlightedAssignee(index)} onClick={() => chooseAssignee(item.id)} className={cn("flex w-full items-center gap-2 rounded-md px-2 py-2 text-left focus-visible:outline-none", highlightedAssignee === index ? "bg-accent" : "hover:bg-accent")}>{renderAssigneeIdentity?.(item.id, item.label, "option")}<span className="min-w-0 flex-1"><span className="block truncate text-sm font-medium">{item.label}</span>{optionAgent ? <span className="block truncate text-xs text-muted-foreground">{optionAgent.role}</span> : null}</span>{optionAgent ? <span className="truncate text-xs text-muted-foreground">{harnessLabel(optionAgent)}</span> : null}{item.id === assigneeValue ? <Check className="composer-run-settings-accent size-4" /> : null}</button>;
    })}{!filteredAssignees.length ? <p className="px-2 py-2 text-xs text-muted-foreground">No matches.</p> : null}</div>
  </div> : <div className="composer-run-settings-list-view p-2">
    <div className="flex items-center gap-2 px-1 py-1.5"><button type="button" aria-label="Back to selection" onClick={() => setView("settings")} className="grid size-7 place-items-center rounded-md hover:bg-accent"><ArrowLeft className="size-4" /></button><span className="min-w-0 flex-1"><span className="block text-xs font-semibold">Choose model</span><span className="block truncate text-xs text-muted-foreground">{harnessLabel(agent)}</span></span>{closeButton}</div>
    <div className="relative mt-2"><Search className="pointer-events-none absolute left-2.5 top-2.5 size-4 text-muted-foreground" aria-hidden /><input autoFocus type="search" aria-label="Search or paste a model ID" placeholder="Search or paste a model ID" value={modelSearch} onChange={(event) => setModelSearch(event.target.value)} onKeyDown={(event) => { if (event.key === "Enter" && manualValid && !exactMatch) chooseModel(query); }} className={`h-9 w-full rounded-md border ${uiStyle("border-border bg-background pl-8 pr-2 text-sm outline-none placeholder:text-muted-foreground focus-visible:ring-2 focus-visible:ring-ring", "field-outline bg-background pl-8 pr-2 text-sm")}`} /></div>
    <div className="mt-2 min-h-0 max-h-60 overflow-y-auto overscroll-contain touch-pan-y" role="listbox" aria-label="Models">
      {!query ? <button type="button" role="option" aria-selected={selected.model === null} onClick={() => chooseModel(null)} className="flex w-full items-center gap-2 rounded-md px-2.5 py-2 text-left hover:bg-accent"><span className="min-w-0 flex-1"><span className="block text-sm font-medium">Use agent default</span><span className="block truncate text-xs text-muted-foreground">{models.find((item) => item.id === configuredModel)?.label || modelSettingLabel(modelAnswers, configuredModel) || configuredModel || "Default"}</span></span>{selected.model === null ? <Check className="composer-run-settings-accent size-4" /> : null}</button> : null}
      {filteredModels.map((item) => <button type="button" role="option" aria-selected={selected.model === item.id} key={item.id} onClick={() => chooseModel(item.id)} className="flex w-full items-center gap-3 rounded-md px-2.5 py-2 text-left text-sm transition-colors hover:bg-accent focus-visible:bg-accent focus-visible:outline-none"><span className="min-w-0 flex-1"><span className="block truncate font-medium">{item.label}</span><span className="block truncate font-mono text-xs text-muted-foreground">{item.id}</span></span>{item.detail || item.id === configuredModel ? <span className="shrink-0 text-xs text-muted-foreground">{item.detail ?? "Agent default"}</span> : null}{selected.model === item.id ? <Check className="composer-run-settings-accent size-4 shrink-0" /> : null}</button>)}
      {catalogPending ? <p className="px-2.5 py-2 text-xs text-muted-foreground">Loading models…</p> : null}
      {!catalogPending && !filteredModels.length && query ? <p className="px-2.5 py-2 text-xs text-muted-foreground">No catalog match.</p> : null}
    </div>
    {query && !exactMatch ? <div className="mt-2 border-t border-border pt-2"><button type="button" disabled={!manualValid} onClick={() => chooseModel(query)} className="flex w-full items-center gap-2 rounded-md px-2.5 py-2 text-left text-sm hover:bg-accent disabled:opacity-40"><Plus className="size-4 shrink-0" aria-hidden /><span className="min-w-0 flex-1 truncate">Use exact ID <span className="font-mono font-semibold">{query}</span></span></button>{!manualValid ? <p className="px-2.5 text-xs text-destructive">{provider === "openrouter" ? "Use openrouter/provider/model with no spaces." : "Model IDs cannot contain spaces."}</p> : null}</div> : null}
    <p className="px-2.5 pb-1 pt-2 text-xs text-muted-foreground">{provider === "openrouter" ? "Custom IDs: openrouter/provider/model. Provider access is checked when the run starts." : "Custom model IDs can be pasted here. Provider access is checked when the run starts."}</p>
  </div>;

  const onOpenChange = (next: boolean) => {
    setOpen(next);
    if (!next) {
      effortTouch.current = null;
      setTouchPreview(null);
      setView("settings");
      setModelSearch("");
      setAssigneeSearch("");
    }
  };
  // A fixed agent without model settings has no selector in the phone row.
  if (stacked && !modelSupported && !allowAssigneeChange) return null;
  // The desktop portal needs its own scroll lock inside the new-task dialog.
  return mobile ? <Dialog open={open} onOpenChange={onOpenChange}>{triggers}<DialogContent aria-describedby={undefined} showCloseButton={false} style={mobileViewportStyle} className="composer-mobile-dialog gap-0 overflow-hidden p-0" data-testid="composer-mobile-dialog"><DialogTitle className="sr-only">{view === "agents" ? "Select assignee" : modelSupported ? "Select model and effort" : "Agent run settings"}</DialogTitle><AnimatedBody>{body}</AnimatedBody></DialogContent></Dialog>
    : <Popover modal open={open} onOpenChange={onOpenChange}><PopoverAnchor asChild>{triggers}</PopoverAnchor><PopoverContent side="top" align="end" sideOffset={8} className="w-80 max-w-full p-0 shadow-sm" data-testid="composer-model-popover"><AnimatedBody>{body}</AnimatedBody></PopoverContent></Popover>;
}
