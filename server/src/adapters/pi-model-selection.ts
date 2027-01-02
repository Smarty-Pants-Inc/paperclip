import { heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, or, sql } from "drizzle-orm";
import { aiConnectionMetadataSchema, aiRoutingBaseUrl, aiRuntimeConnectionBindingSchema } from "@paperclipai/shared";
import { HttpError, unprocessable } from "../errors.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { listGatewayModels, peekGatewayModels } from "../services/gateway-models.js";
import { readPinnedPiChatModels } from "../services/native-runtime/remote-provider-pack.js";
import { parseObject } from "./utils.js";
import { isUnchosenPiTaskLevel, PI_TASK_LEVEL_KEYS, PaperclipRunnerProviderProfileError, piRpcThinking, projectPaperclipRunnerTaskConfig } from "../services/native-runtime/provider-profile.js";
import { assertModelPolicy, loadModelPolicy, type ModelPolicyPoint } from "../services/model-policy.js";

export const PI_MODEL_PROVIDER_REQUIRED = "pi_model_provider_required";

function hireChoiceError(fields: string[], harness: "Pi" | "Codex", requirement: string) {
  return unprocessable(
    `${requirement} Board: see Company settings → Connections (/company/settings/connections) or GET /api/companies/{companyId}/ai-connections. Agents: read the company skill hiring-models. If unavailable, use GET /api/agents/{id} to copy the choices from a working ${harness} agent you can read, or ask your manager.`,
    { code: "agent_runner_config_incompatible", fields },
  );
}

export function piHireChoiceError(fields: string[], reason = "") {
  return hireChoiceError(
    fields,
    "Pi",
    `Pi requires an explicit provider/model and reasoning level (off, minimal, low, medium, high, xhigh, max).${reason}`,
  );
}

export function nativeCodexHireChoiceError(fields: string[]) {
  return hireChoiceError(fields, "Codex", "Paperclip Runner Codex requires explicit `model` and `modelReasoningEffort` fields.");
}

export function normalizePiHireConfig(adapterConfig: Record<string, unknown>, config = adapterConfig, setupOnly = false) {
  const model = typeof config.model === "string" ? config.model.trim() : "";
  const fields = !(setupOnly && !model) && !/^[^/\s]+\/\S+$/.test(model) ? ["model"] : [];
  const level = ["piRpcThinkingLevel", "piThinkingLevel", "thinking", "modelReasoningEffort", "reasoningEffort", "effort"]
    .map(key => config[key]).find(value => value != null && (typeof value !== "string" || (value.trim() && value !== "auto")));
  const hasLevel = level !== undefined && level !== "auto";
  let resolved: ReturnType<typeof piRpcThinking> | undefined;
  let reason = "";
  try {
    for (const key of ["piThinkingLevel", "thinking"]) piRpcThinking({ ...config, piRpcThinkingLevel: config[key] });
    piRpcThinking(config);
    if (hasLevel) resolved = piRpcThinking({ ...config, piRpcThinkingLevel: level });
    else if (!setupOnly) fields.push("piRpcThinkingLevel");
  } catch (error) {
    if (!(error instanceof PaperclipRunnerProviderProfileError)) throw error;
    fields.push("piRpcThinkingLevel");
    reason = ` ${error.message}.`;
  }
  if (fields.length) throw piHireChoiceError(fields, reason);
  const { piThinkingLevel, thinking, ...nativeConfig } = adapterConfig;
  return { ...nativeConfig, piRpcThinkingLevel: resolved };
}

const PI_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];

/** True for a native Pi agent (Paperclip Runner with the pi_rpc provider), the agents the model policy covers. */
export function isNativePiAgent(agent: { adapterType: string; adapterConfig: unknown } | null | undefined): boolean {
  return agent?.adapterType === "paperclip_runner" && parseObject(agent.adapterConfig).provider === "pi_rpc";
}

type PolicyAssignee = { id?: string; adapterType: string; adapterConfig: unknown; role?: string | null; runtimeConfig?: unknown };
/** The provider of the assignee's own bound AI connection, which serves its Pi runs; none for a router pool or no binding. */
const connectionProvider = (assignee: PolicyAssignee | null) => (binding => binding?.mode === "router" ? null : binding?.provider)(
  aiRuntimeConnectionBindingSchema.safeParse(parseObject(assignee?.runtimeConfig).aiConnection).data);

/** A new native Pi agent (hire, create, approval) against the deployment's model policy, when it sets one. */
export function assertPiHireModelPolicy(role: unknown, config: Record<string, unknown>, agentId?: string | null, packageKey?: string): void {
  const policy = loadModelPolicy();
  if (!policy) return;
  assertModelPolicy(policy, { point: "hire", role: typeof role === "string" ? role : null, agentId, packageKey, model: config.model,
    thinking: config.piRpcThinkingLevel });
}

/** create_task/reassign_task `model` and `reasoningLevel` (as hire_agent) for a native Pi assignee, as its task override, before any
 * write, wake or stop. Under a pinned policy both are required and checked for the assignee; without one, both or neither. A person
 * or another adapter takes neither. Returns the override to save, or undefined (nothing named and nothing required). */
export function nativeToolAssigneeOverrides(
  assignee: PolicyAssignee | null,
  pick: { model?: unknown; reasoningLevel?: unknown },
  point: Exclude<ModelPolicyPoint, "hire">,
): { adapterConfig: Record<string, unknown> } | undefined {
  const model = pick.model ?? null, reasoningLevel = pick.reasoningLevel ?? null;
  const named = model !== null || reasoningLevel !== null;
  if (!isNativePiAgent(assignee)) {
    if (named) {
      throw unprocessable("model and reasoningLevel apply only to a native Pi assignee; omit them for this assignee.",
        { code: "native_task_model_not_applicable" });
    }
    return undefined;
  }
  const overrides = named ? { adapterConfig: {
    ...(model !== null ? { model } : {}), ...(reasoningLevel !== null ? { piRpcThinkingLevel: reasoningLevel } : {}),
  } } : undefined;
  const policy = loadModelPolicy();
  if (policy) {
    try {
      assertModelPolicy(policy, { point, role: assignee?.role ?? null, agentId: assignee?.id ?? null, model, thinking: reasoningLevel, providerFamily: connectionProvider(assignee) });
    } catch (error) {
      if (!(error instanceof HttpError)) throw error;
      throw unprocessable(`${error.message} Name both model and reasoningLevel in this tool's input (company skill `
        + "hiring-models). Fallback: call_api with POST /api/companies/{companyId}/issues or PATCH /api/issues/{issueId} "
        + "and assigneeAdapterOverrides.adapterConfig.model and .piRpcThinkingLevel.", error.details);
    }
  } else if (named && (model === null || reasoningLevel === null)) {
    throw unprocessable("Name both model and reasoningLevel for a native Pi assignee, or neither (company skill hiring-models).",
      { code: "native_task_model_incomplete", fields: [model === null ? "model" : "reasoningLevel"] });
  }
  return overrides;
}

function readPiTaskModelChoice(overrides: unknown) {
  const config = parseObject(parseObject(overrides).adapterConfig);
  const thinking = PI_TASK_LEVEL_KEYS.map(key => config[key]).find(value => !isUnchosenPiTaskLevel(value));
  return { model: config.model, thinking };
}

/** Whether the task override chooses a Pi model or level, rather than inheriting both. */
export function hasPiTaskModelChoice(overrides: unknown): boolean {
  const { model, thinking } = readPiTaskModelChoice(overrides);
  return (typeof model === "string" && model.trim() !== "") || thinking !== undefined;
}

/** A new assignment of a native Pi agent by another agent: under a model policy the submitted override names both model and
 * level (nothing inherited), checked for the assignee. Other assignees and servers without a policy keep stock behavior. */
export function assertAgentTaskModelPolicy(
  assignee: PolicyAssignee | null,
  overrides: unknown,
  point: Exclude<ModelPolicyPoint, "hire">,
): void {
  if (!isNativePiAgent(assignee)) return;
  const policy = loadModelPolicy();
  if (!policy) return;
  assertModelPolicy(policy, { point, role: assignee?.role ?? null, agentId: assignee?.id ?? null, ...readPiTaskModelChoice(overrides), providerFamily: connectionProvider(assignee) });
}

/** An agent that tasks a native Pi agent chooses the level itself (smarty-dev#22761): an incomplete request
 * is sent back with where to look. Callers pass an agent's SUBMITTED override and the agent that will hold
 * the task. Only for a native Pi assignee (a `pi_rpc` Runner agent; never decided by a tag inside the
 * override). It judges the EFFECTIVE submitted choice: "auto", blank and null on a level key the native Pi
 * run reads choose nothing and are dropped first (as projectPaperclipRunnerTaskConfig drops them). The request
 * is refused only when such a placeholder was sent and no read level key carries an explicit level, so
 * {effort:"auto", piRpcThinkingLevel:"low"} passes and runs low. Every other request keeps stock behavior.
 */
export function assertAgentPiTaskLevel(
  assignee: { id?: string; adapterType: string; adapterConfig: unknown } | null,
  overrides: unknown,
): void {
  if (assignee?.adapterType !== "paperclip_runner" || parseObject(assignee.adapterConfig).provider !== "pi_rpc") return;
  if (!piTaskLevelUnchosen(overrides)) return;
  const config = parseObject(parseObject(overrides).adapterConfig);
  const sent = PI_TASK_LEVEL_KEYS.filter(key => Object.prototype.hasOwnProperty.call(config, key));
  // Name what the run would use instead, by the projection's own precedence: the assignee's saved level.
  let fallback = "";
  try { fallback = ` (without one, this task would run at this assignee's own saved level, ${piRpcThinking(projectPaperclipRunnerTaskConfig("pi_rpc", assignee.adapterConfig, config))})`; } catch { /* stock validation reports it */ }
  throw unprocessable(
    `Choose the Pi reasoning level for this task yourself and send it as assigneeAdapterOverrides.adapterConfig.piRpcThinkingLevel, one of ${PI_LEVELS.join(", ")}, `
    + `with the provider/model you chose, for example {"assigneeAdapterOverrides":{"adapterConfig":{"model":"<provider/model>","piRpcThinkingLevel":"high"}}}. `
    + `This request sent ${sent.map(key => `${key}: ${JSON.stringify(config[key] ?? null)}`).join(", ")} and no level, so nothing was saved: "auto", blank and null choose no level${fallback}. `
    + `Read the company skill hiring-models for the models and levels to choose from; GET /api/agents/${assignee.id ?? "{agentId}"} shows this assignee's own saved model and level.`,
    { code: "pi_task_level_required", fields: sent, allowed: PI_LEVELS },
  );
}

/** The level keys the native Pi run reads, as an override carries them (present keys only). */
export function piTaskLevelFields(overrides: unknown): Record<string, unknown> {
  const config = parseObject(parseObject(overrides).adapterConfig);
  return Object.fromEntries(PI_TASK_LEVEL_KEYS.filter(key => Object.prototype.hasOwnProperty.call(config, key)).map(key => [key, config[key]]));
}

/** The override part of assertAgentPiTaskLevel: a placeholder was sent and no read level key carries an explicit level. */
export function piTaskLevelUnchosen(overrides: unknown): boolean {
  const config = parseObject(parseObject(overrides).adapterConfig);
  const sent = PI_TASK_LEVEL_KEYS.filter(key => Object.prototype.hasOwnProperty.call(config, key));
  return sent.some(key => isUnchosenPiTaskLevel(config[key]))
    && !sent.some(key => !isUnchosenPiTaskLevel(config[key]) && [...PI_LEVELS, "none"].includes(config[key] as string));
}

/** Validate the same effective reasoning selection that the Pi runtime consumes. */
export function validatePiReasoningSelection(
  agent: { adapterType: string; adapterConfig: unknown },
  overrides?: unknown,
): void {
  const saved = parseObject(agent.adapterConfig);
  if (agent.adapterType !== "paperclip_runner" || saved.provider !== "pi_rpc") return;
  try {
    const config = overrides === undefined ? saved : projectPaperclipRunnerTaskConfig(
      "pi_rpc", saved, parseObject(parseObject(overrides).adapterConfig),
    );
    piRpcThinking(config);
  } catch (error) {
    if (error instanceof PaperclipRunnerProviderProfileError) throw unprocessable(error.message);
    throw error;
  }
}

type PiSelectionAgent = { id: string; companyId: string; adapterType: string; adapterConfig: unknown; runtimeConfig: unknown };

type PiChatScope = {
  id: string;
  environmentId: () => Promise<string | undefined>;
  // A Send makes no network call: it reads only a fresh cached gateway list.
  send?: true;
};

/** The environment whose pinned pack seals a managed Pi chat's models and levels: an active sandbox outside Kubernetes. */
export function piChatCatalogEnvironmentId(
  environment: { id: string; driver: string; status: string } | null | undefined,
  settings: { general: { executionMode?: string } } | null | undefined,
): string | undefined {
  return settings && settings.general.executionMode !== "kubernetes"
    && environment?.driver === "sandbox" && environment.status === "active" ? environment.id : undefined;
}

/** The pinned pack's chat models for both gateway protocols, as `paperclip/<id>` with their levels; null without a catalog. */
export async function piChatCatalogModels(environmentId: string) {
  const models = new Map<string, readonly string[]>();
  for (const provider of ["openai", "anthropic"] as const) {
    for (const [id, levels] of (await readPinnedPiChatModels(provider, environmentId)) ?? []) {
      const other = models.get(id);
      // An ID sealed under both protocols offers only the levels both accept.
      models.set(id, other ? other.filter(level => levels.includes(level)) : levels);
    }
  }
  return models.size ? [...models].map(([id, levels]) => ({ id: `paperclip/${id}`, label: id, levels })) : null;
}

type ChosenAiConnection = Awaited<ReturnType<ReturnType<typeof aiConnectionService>["select"]>>;

/** Where a chosen connection lists its models; none unless it is a gateway or a local endpoint. */
function piGatewayRoute(service: ReturnType<typeof aiConnectionService>, selection: ChosenAiConnection) {
  const route = aiConnectionMetadataSchema.safeParse(selection.connection.config.ai).data?.routing;
  if (!route || !["gateway", "local"].includes(route.kind)) return;
  const headers = async (): Promise<Record<string, string>> => {
    if (route.auth === "none") return {};
    const credential = await service.runtimeCredential(selection);
    return route.auth === "api_key" ? { "x-api-key": credential } : { Authorization: `Bearer ${credential}` };
  };
  return { url: aiRoutingBaseUrl(route, "pi_rpc"), connectionId: selection.connection.id, headers, protocol: route.protocol };
}

// Strip only the managed provider prefix. A namespaced gateway ID retains
// all subsequent slashes (for example paperclip/qwen/qwen3 -> qwen/qwen3).
const piGatewayModelId = (model: string) => model.startsWith("paperclip/") ? model.slice("paperclip/".length) : model;

const notOfferedByGateway = (model: string) => `Pi cannot use model ${JSON.stringify(model)}: not offered by the gateway`;

async function getPiGatewaySelection(
  db: Db,
  agent: PiSelectionAgent,
  responsibleUserId: string | null,
  overrides: unknown,
) {
  const saved = parseObject(agent.adapterConfig);
  if (agent.adapterType !== "paperclip_runner" || saved.provider !== "pi_rpc") return;
  const config = overrides === undefined ? saved : projectPaperclipRunnerTaskConfig(
    "pi_rpc", saved, parseObject(parseObject(overrides).adapterConfig),
  );
  if (typeof config.model !== "string" || !config.model) return;
  const binding = aiRuntimeConnectionBindingSchema.safeParse(parseObject(agent.runtimeConfig).aiConnection).data;
  // Router pools own their model selection; unmanaged Pi providers have no
  // server-owned gateway connection to consult.
  if (!binding || binding.mode === "router") return;
  const service = aiConnectionService(db);
  const selection = await service.select({ companyId: agent.companyId, agentId: agent.id, userId: responsibleUserId,
    adapterType: agent.adapterType, runnerProvider: "pi_rpc", model: config.model, binding,
    allowLegacyValidation: true,
  }).catch(() => null);
  if (!selection) return; // Existing connection validation owns access/config errors.
  const route = piGatewayRoute(service, selection);
  return route && { config, model: config.model, ...route };
}

/** How many of a connection's models a refused hire is told. */
const LISTED_GATEWAY_MODELS = 20;

/** A hire proposal sent back and submitted again with its own model: the check of the hire, against the connection the
 * proposal names or the waiting agent already has. */
export async function assertPiGatewayServesResubmittedHire(
  db: Db,
  waiting: PiSelectionAgent & { defaultEnvironmentId: string | null },
  proposal: Record<string, unknown>,
  responsibleUserId: string | null,
): Promise<void> {
  const agent = {
    adapterType: typeof proposal.adapterType === "string" ? proposal.adapterType : waiting.adapterType,
    adapterConfig: parseObject(proposal.adapterConfig),
    defaultEnvironmentId: waiting.defaultEnvironmentId,
  };
  if (!isNativePiAgent(agent)) return;
  const runtimeConfig = proposal.runtimeConfig ? parseObject(proposal.runtimeConfig) : parseObject(waiting.runtimeConfig);
  const binding = aiRuntimeConnectionBindingSchema.safeParse(runtimeConfig.aiConnection).data;
  if (!binding || binding.mode === "router") return;
  const selection = await aiConnectionService(db).select({ companyId: waiting.companyId, agentId: waiting.id, userId: responsibleUserId,
    adapterType: agent.adapterType, runnerProvider: "pi_rpc", model: agent.adapterConfig.model, binding, allowUninstalledPersonal: true,
  }).catch(() => null);
  if (selection) await assertPiGatewayServesNewAgentModel(db, agent, selection); // Approval owns access errors.
}

/** The gateway's models as a refusal names them: with the pinned pack's chat catalog at hand, only models it lists. A
 * gateway also serves image and audio models that no agent can work with, and its list does not say which they are. */
async function namedGatewayModels(models: ReadonlySet<string>, protocol: string | undefined, environmentId: string | null | undefined, sent: string) {
  const provider = protocol === "responses" ? "openai" : protocol === "messages" ? "anthropic" : null;
  const catalogs = provider && environmentId
    ? await Promise.all((["openai", "anthropic"] as const).map(each => readPinnedPiChatModels(each, environmentId))) : [];
  const known = new Set(catalogs.flatMap(catalog => [...catalog?.keys() ?? []]));
  // Without a catalog, or with one that knows none of these models, every model is named.
  const listed = [...models].some(id => known.has(id)) ? [...models].filter(id => id === sent || known.has(id)) : [...models];
  // The model sent under another prefix (anthropic/<id>) is named first, so the limit cannot cut it.
  return listed.sort((a, b) => Number(b === sent) - Number(a === sent));
}

/** A hire or create: the catalog check of a model edit, against the connection already chosen for the new agent. That
 * connection may not be installed for the agent yet, so choosing it again would fail and skip the check. The refusal
 * names what the connection serves, in the form a hire must send. */
export async function assertPiGatewayServesNewAgentModel(
  db: Db,
  agent: { adapterType: string; adapterConfig: unknown; defaultEnvironmentId?: string | null },
  selection: ChosenAiConnection,
): Promise<void> {
  const config = parseObject(agent.adapterConfig);
  const model = config.model;
  if (agent.adapterType !== "paperclip_runner" || config.provider !== "pi_rpc" || typeof model !== "string" || !model) return;
  const route = piGatewayRoute(aiConnectionService(db), selection);
  if (!route) return;
  const models = await listGatewayModels(route.url, route.headers, route.connectionId);
  if (!models || models.has(piGatewayModelId(model))) return;
  const served = (await namedGatewayModels(models, route.protocol, agent.defaultEnvironmentId, model.slice(model.indexOf("/") + 1)))
    .slice(0, LISTED_GATEWAY_MODELS);
  const more = models.size - served.length;
  const listed = served.map(id => `paperclip/${id}`).join(", ") || "none";
  throw unprocessable(`${notOfferedByGateway(model)}. Models it offers: ${listed}${more > 0 ? ` and ${more} more` : ""}.`);
}

/** Start a refresh on chat open without holding up the response. */
export async function warmPiGatewayModelCatalog(db: Db, agent: PiSelectionAgent, userId: string, overrides: unknown) {
  const selection = await getPiGatewaySelection(db, agent, userId, normalizePiIssueModelSelection(agent, overrides));
  if (selection) await listGatewayModels(selection.url, selection.headers, selection.connectionId);
}

async function piChatHasRun(db: Db, companyId: string, chatId: string) {
  const [earlier] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    or(eq(heartbeatRuns.issueId, chatId), eq(heartbeatRuns.nativeIssueId, chatId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${chatId}`,
      sql`${heartbeatRuns.contextSnapshot}->>'taskId' = ${chatId}`),
  )).limit(1);
  return !!earlier;
}

export async function validatePiGatewayModelSelection(
  db: Db,
  agent: PiSelectionAgent,
  responsibleUserId: string | null,
  overrides?: unknown,
  managedChat?: PiChatScope,
): Promise<void> {
  const send = managedChat?.send;
  const effectiveOverrides = send ? normalizePiIssueModelSelection(agent, overrides) : overrides;
  const selection = await getPiGatewaySelection(db, agent, responsibleUserId, effectiveOverrides);
  if (!selection) return;
  const { config, model, protocol, url, connectionId, headers } = selection;
  // A settings write keeps the bounded gateway preflight before persistence. An unknown gateway list allows the
  // model; the pinned levels below are local and are checked either way.
  const models = send ? peekGatewayModels(url, connectionId) : await listGatewayModels(url, headers, connectionId);
  const id = piGatewayModelId(model);
  if (models && !models.has(id)) throw unprocessable(notOfferedByGateway(model));
  const provider = protocol === "responses" ? "openai" : protocol === "messages" ? "anthropic" : null;
  if (!provider || !managedChat || !model.startsWith("paperclip/")) return;
  const environmentId = await managedChat.environmentId();
  if (!environmentId) return;
  const catalog = await readPinnedPiChatModels(provider, environmentId);
  if (!catalog) return;
  const levels = catalog.get(id);
  if (!levels) {
    // A chat with runs may keep a model the catalog does not list; only a listed model has levels to check.
    if (await piChatHasRun(db, agent.companyId, managedChat.id)) return;
    throw unprocessable(`Pi cannot use model ${JSON.stringify(model)}: it is not in the chat catalog for this connection.`);
  }
  const level = piRpcThinking(config);
  if (!levels.includes(level)) {
    throw unprocessable(`${id} does not offer ${level} reasoning. Choose ${levels.join(", ")}.`);
  }
}

/** Reject an unqualified Pi model before allocating a runtime. */
export function validatePiRunSelection(
  agent: { adapterType: string; adapterConfig: unknown },
  overrides: unknown,
): void {
  const saved = parseObject(agent.adapterConfig);
  if (agent.adapterType !== "paperclip_runner" || saved.provider !== "pi_rpc") return;
  const config = { ...saved, ...parseObject(parseObject(overrides).adapterConfig) };
  if (typeof config.model !== "string" || !/^[^/\s]+\/\S+$/.test(config.model)) {
    throw unprocessable(
      `Pi cannot use model ${JSON.stringify(config.model)}: pick a provider/model, or clear the chat's model after fixing the agent default.`,
      { code: PI_MODEL_PROVIDER_REQUIRED, model: config.model, retryability: "requires_action" },
    );
  }
}

/** A bare chat selection inherits only this agent's explicitly saved Pi provider. */
export function normalizePiIssueModelSelection<T>(
  agent: { adapterType: string; adapterConfig: unknown },
  overrides: T,
): T {
  const config = parseObject(agent.adapterConfig);
  if (agent.adapterType !== "paperclip_runner" || config.provider !== "pi_rpc") return overrides;
  let normalized = overrides;
  const parsed = parseObject(overrides);
  const overrideConfig = parseObject(parsed.adapterConfig);
  if ("model" in overrideConfig) {
    const model = overrideConfig.model;
    if (!(typeof model === "string" && /^[^/\s]+\/\S+$/.test(model))) {
      const savedModel = config.model;
      if (typeof model === "string" && model.length > 0 && !/[\s/]/.test(model)
        && typeof savedModel === "string" && /^[^/\s]+\/\S+$/.test(savedModel)) {
        normalized = { ...parsed, adapterConfig: { ...overrideConfig, model: `${savedModel.slice(0, savedModel.indexOf("/"))}/${model}` } } as T;
      } else {
        throw unprocessable(
          `Pi cannot use chat model ${JSON.stringify(model)}: pick a provider/model, or clear the chat's model to use the agent default.`,
          { code: PI_MODEL_PROVIDER_REQUIRED, model, retryability: "requires_action" },
        );
      }
    }
  }
  // Validate the normalized projection that runtime admission will actually use.
  validatePiReasoningSelection(agent, normalized);
  return normalized;
}
