import { connectionGrants, environments, issues, toolConnections, toolConnectionInstalls, type Db } from "@paperclipai/db";
import {
  aiConnectionMetadataSchema, aiRoutingBaseUrl, aiRoutingModel, aiRuntimeConnectionBindingSchema,
  type AiConnectionBinding,
} from "@paperclipai/shared";
import { and, eq, or } from "drizzle-orm";
import { isDeepStrictEqual } from "node:util";
import {
  hasPiTaskModelChoice, isNativePiAgent, normalizePiIssueModelSelection, piChatHasRun, piChatProvider, piGatewayHeaders, piModelExcluded,
  validatePiGatewayModelSelection, type PiSelectionAgent,
} from "../adapters/pi-model-selection.js";
import { parseObject } from "../adapters/utils.js";
import { HttpError, unprocessable } from "../errors.js";
import { aiConnectionService } from "./ai-connections.js";
import { listGatewayModels, peekGatewayModels } from "./gateway-models.js";
import { piRpcThinking, projectPaperclipRunnerTaskConfig } from "./native-runtime/provider-profile.js";
import type { PiChatModelLimits } from "./native-runtime/provider-pack-compatibility.js";
import { readPinnedPiChatCatalog } from "./native-runtime/remote-provider-pack.js";

type Binding = Extract<AiConnectionBinding, { mode: "shared" }>;
type Scope = {
  companyId: string;
  agent: PiSelectionAgent;
  responsibleUserId: string | null;
  issueId?: string | null;
  environmentId: string | null | undefined;
};
type PickInput = Scope & {
  aiConnection?: unknown;
  model: unknown;
  level: unknown;
  /** Only a settings write may make the bounded gateway request. */
  refreshGateway?: boolean;
};

export type PiSelectionRow = Partial<PiChatModelLimits> & {
  model: string;
  family: "anthropic" | "openai" | "deepseek" | "gemini" | null;
  aiConnection: Binding | null;
  connectionName: string | null;
  protocol: "responses" | "messages" | "chat" | null;
  harness: "pi_rpc";
  levels: readonly string[];
  level: string | null;
  isAgentDefault: boolean;
  available: boolean;
  unavailableReason: string | null;
};

const refuse = (code: string, message: string) => ({ ok: false as const, code, message });
type Result = { ok: true; row: PiSelectionRow } | ReturnType<typeof refuse>;
const unavailable = refuse("pi_selection_connection_unavailable",
  "This AI connection is not available to this agent and responsible person. Choose an installed connection.");
const lookupFailed = refuse("pi_selection_lookup_failed", "Pi could not verify this selection. Check the connection and environment.");
const noModel = refuse("pi_selection_model_unavailable", "No available connection serves this model. Choose a listed model.");

function family(model: string): PiSelectionRow["family"] {
  if (!/^paperclip\/[^\s/]+$/.test(model)) return null;
  const id = model.slice("paperclip/".length);
  if (piModelExcluded(id)) return null;
  if (id.startsWith("claude-")) return "anthropic";
  if (/^(gpt-|o\d)/.test(id)) return "openai";
  if (id.startsWith("deepseek-")) return "deepseek";
  if (id.startsWith("gemini-")) return "gemini";
  return null;
}

function shared(value: unknown) {
  const binding = aiRuntimeConnectionBindingSchema.safeParse(value).data;
  return binding?.mode === "shared" ? binding : null;
}

async function prepare(db: Db, scope: Scope) {
  const { agent, companyId, environmentId } = scope;
  const saved = parseObject(agent.adapterConfig);
  const configured = parseObject(agent.runtimeConfig).aiConnection;
  const binding = aiRuntimeConnectionBindingSchema.safeParse(configured).data;
  if (!isNativePiAgent(agent) || agent.companyId !== companyId || !scope.responsibleUserId
    || saved.homeMode === "preconfigured" || binding?.mode === "router" || (configured != null && !binding)) return unavailable;
  if (!environmentId) return lookupFailed;
  const [environment] = await db.select({ driver: environments.driver, status: environments.status, config: environments.config })
    .from(environments).where(eq(environments.id, environmentId));
  if (!environment || environment.status !== "active") return lookupFailed;
  if (environment.driver === "ssh" && environment.config.useHostAuth !== false) return unavailable;
  const catalog = await readPinnedPiChatCatalog(environmentId);
  if (!catalog) return refuse("pi_selection_pack_unavailable", "This environment has no verified Pi model catalog.");
  const service = aiConnectionService(db);
  const own = binding?.mode === "shared" ? binding : null;
  const defaultModel = typeof saved.model === "string" ? saved.model : "";
  // One authorization per candidate connection, not per model. The run's selection
  // service owns membership, grant kind, audience, health, billing and installs.
  async function account(aiConnection: Binding, refresh = false) {
    const selection = await service.select({ companyId, userId: scope.responsibleUserId, agentId: agent.id,
      adapterType: agent.adapterType, runnerProvider: "pi_rpc", binding: aiConnection })
      .catch(error => {
        if (error instanceof HttpError && error.status < 500) return null;
        throw error;
      });
    if (!selection) return null;
    const { connection } = selection;
    const route = aiConnectionMetadataSchema.safeParse(connection.config.ai).data?.routing;
    if (route?.kind !== "gateway" || route.protocol === "bedrock") return null;
    const provider = piChatProvider(route.protocol);
    const pack = provider ? catalog?.get(provider) : null;
    const url = aiRoutingBaseUrl(route, "pi_rpc");
    const offered = refresh
      ? await listGatewayModels(url, piGatewayHeaders(route.auth, () => service.runtimeCredential(selection)), connection.id)
      : peekGatewayModels(url, connection.id);
    return { aiConnection, connectionName: connection.name, protocol: route.protocol, pack, offered,
      declared: new Set(route.models.map(item => aiRoutingModel(route, "pi_rpc", item.id))) };
  }

  return { ok: true as const, account, defaultModel, own };
}

type Context = Extract<Awaited<ReturnType<typeof prepare>>, { ok: true }>;
type Account = Awaited<ReturnType<Context["account"]>>;

/** This is the only exception to a known gateway list. Never infer a saved
 * choice from the mere presence of a run, or substitute a different account. */
async function keepingSelection(db: Db, input: PickInput) {
  const { agent, companyId, issueId } = input;
  if (!issueId) return false;
  const [chat] = await db.select({ overrides: issues.assigneeAdapterOverrides }).from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.conversationAgentId, agent.id),
  ));
  if (!chat || !hasPiTaskModelChoice(chat.overrides)) return false;
  const saved = parseObject(chat.overrides);
  if (!isDeepStrictEqual(saved.aiConnection ?? null, input.aiConnection ?? null)) return false;
  const config = projectPaperclipRunnerTaskConfig("pi_rpc", agent.adapterConfig, parseObject(saved.adapterConfig));
  return config.model === input.model && piRpcThinking(config) === input.level && piChatHasRun(db, companyId, issueId);
}

function check(ctx: Context, account: Account, model: string, level: unknown, keeping = false): Result {
  if (!account) return unavailable;
  const { aiConnection, connectionName, protocol, pack } = account;
  const id = model.slice("paperclip/".length);
  const levels = pack?.models?.get(id);
  const group = family(model);
  if (!group || !account.declared.has(model) || !levels) {
    return refuse("pi_selection_model_unavailable", "This connection does not serve this model in the current Pi catalog. Choose a listed model.");
  }
  if (typeof level !== "string" || !levels.includes(level)) {
    return refuse("pi_selection_level_unavailable", `${id} does not offer ${String(level)} reasoning. Choose ${levels.join(", ")}.`);
  }
  if (!keeping && account.offered && !account.offered.has(id)) {
    return refuse("pi_selection_gateway_unavailable", `${id} is not offered by the gateway. Choose a listed model.`);
  }
  return { ok: true, row: {
    model, family: group, aiConnection, connectionName, protocol, harness: "pi_rpc", levels, level,
    isAgentDefault: model === ctx.defaultModel && isDeepStrictEqual(ctx.own, aiConnection),
    available: true, unavailableReason: null, ...pack?.limits?.get(id),
  } };
}

/** Order installations only for display. A saved selection always uses its exact grant. */
async function candidates(db: Db, { companyId, agent }: Scope) {
  const rows = await db.select({
    connectionId: toolConnections.id, grantId: connectionGrants.id, config: toolConnections.config,
  }).from(toolConnections)
    .innerJoin(connectionGrants, and(eq(connectionGrants.companyId, companyId),
      eq(connectionGrants.connectionId, toolConnections.id), eq(connectionGrants.kind, "organization"),
      eq(connectionGrants.status, "active")))
    .innerJoin(toolConnectionInstalls, and(eq(toolConnectionInstalls.companyId, companyId),
      eq(toolConnectionInstalls.connectionId, toolConnections.id), or(
        and(eq(toolConnectionInstalls.targetType, "agent"), eq(toolConnectionInstalls.targetId, agent.id)),
        and(eq(toolConnectionInstalls.targetType, "company"), eq(toolConnectionInstalls.targetId, companyId)))))
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai")))
    // Agent installs sort before company installs; age breaks ties within that group.
    .orderBy(toolConnectionInstalls.targetType, toolConnections.createdAt, toolConnections.id, connectionGrants.id);
  const bindings = new Map<string, Binding>();
  for (const { connectionId, grantId, config } of rows) {
    const ai = aiConnectionMetadataSchema.safeParse(config.ai).data;
    if (ai?.routing?.kind !== "gateway") continue;
    bindings.set(grantId, { connectionId, grantId, mode: "shared", method: ai.method, provider: ai.provider });
  }
  return bindings.values();
}

function defaultRow(scope: Scope, reason: string): PiSelectionRow {
  const saved = parseObject(scope.companyId === scope.agent.companyId ? scope.agent.adapterConfig : null);
  const model = typeof saved.model === "string" && !piModelExcluded(saved.model.replace(/^paperclip\//, "")) ? saved.model : "";
  return { model, family: family(model), aiConnection: null, connectionName: null, protocol: null, harness: "pi_rpc",
    levels: [], level: null, isAgentDefault: true, available: false, unavailableReason: reason };
}

async function rowsFor(db: Db, scope: Scope, ctx: Context) {
  const own = ctx.own && await ctx.account(ctx.own);
  const level = piRpcThinking(parseObject(scope.agent.adapterConfig));
  const result = check(ctx, own, ctx.defaultModel, level);
  const first = result.ok ? result.row : defaultRow(scope, result.message);
  // Candidates are unique by grant, and each account declares a set of models.
  // Only the exact working default is already represented by the first row.
  const rest: PiSelectionRow[] = [];
  function add(account: Account) {
    if (!account) return;
    for (const model of account.declared) {
      if (first.available && account === own && model === first.model) continue;
      const levels = account.pack?.models?.get(model.slice("paperclip/".length));
      const row = check(ctx, account, model, levels?.includes(level) ? level : levels?.[0]);
      // A working level on an otherwise disabled default is an explicit pick, not Reset.
      if (row.ok) rest.push({ ...row.row, isAgentDefault: false });
    }
  }
  add(own);
  for (const binding of await candidates(db, scope)) {
    if (!isDeepStrictEqual(binding, ctx.own)) add(await ctx.account(binding));
  }
  return [first, ...rest.sort((a, b) => a.family!.localeCompare(b.family!) || a.model.localeCompare(b.model))];
}

export async function listPiSelectionRows(db: Db, scope: Scope): Promise<PiSelectionRow[]> {
  try {
    const ctx = await prepare(db, scope);
    if (!ctx.ok) return [defaultRow(scope, ctx.message)];
    return await rowsFor(db, scope, ctx);
  } catch {
    return [defaultRow(scope, lookupFailed.message)];
  }
}

/** An inherited Send still checks the agent's effective model. It is not
 * a new selection: never apply those checks to a settings clear or dispatch. */
export async function validatePiTaskSelection<T>(
  db: Db,
  scope: Omit<Scope, "environmentId"> & {
    environmentId: () => Promise<Scope["environmentId"]>;
    refreshGateway?: boolean;
    send?: true;
  },
  overrides: T,
): Promise<T> {
  const { agent } = scope;
  const { aiConnection } = parseObject(overrides);
  if (aiConnection == null && !isNativePiAgent(agent)) return overrides;
  const normalized = normalizePiIssueModelSelection(agent, overrides);
  const inherited = aiConnection == null && !hasPiTaskModelChoice(normalized);
  if (inherited && !scope.send) return normalized;

  const config = parseObject(parseObject(normalized).adapterConfig);
  const effective = projectPaperclipRunnerTaskConfig("pi_rpc", agent.adapterConfig, config);
  const configured = parseObject(agent.runtimeConfig).aiConnection;
  const binding = aiRuntimeConnectionBindingSchema.safeParse(configured).data;
  if (aiConnection == null) {
    if (typeof effective.model === "string" && piModelExcluded(effective.model.replace(/^[^/]+\//, ""))) {
      throw unprocessable(noModel.message, { code: noModel.code, retryability: "requires_action" });
    }
    if (inherited) {
      await validatePiGatewayModelSelection(db, agent, scope.responsibleUserId, normalized, {
        id: scope.issueId, environmentId: scope.environmentId, send: true,
      });
      return normalized;
    }
    // A direct provider has no gateway catalog. Never treat a malformed binding as a direct provider.
    if (configured == null) return normalized;
    if (!binding || binding.mode === "router") {
      throw unprocessable(unavailable.message, { code: unavailable.code, retryability: "requires_action" });
    }
  }
  const environmentId = await scope.environmentId();
  if (aiConnection == null && (binding?.mode !== "shared" || environmentId === null)) {
    // Ordinary settings on the agent's own account retain the gateway preflight.
    // Only a settings PATCH may refresh it; locked writes, Retry and admission read the cache.
    const saved = parseObject(agent.adapterConfig).model;
    const from = typeof saved === "string" && family(saved);
    const to = typeof effective.model === "string" && family(effective.model);
    if (from && to && from !== to) throw unprocessable(noModel.message, { code: noModel.code, retryability: "requires_action" });
    await validatePiGatewayModelSelection(db, agent, scope.responsibleUserId, normalized, {
      id: scope.issueId, environmentId: async () => environmentId, send: scope.refreshGateway ? undefined : true,
      requireConnection: true,
    });
    return normalized;
  }
  const result = await evaluatePiSelection(db, {
    ...scope, environmentId, aiConnection,
    model: aiConnection != null ? config.model : effective.model, level: piRpcThinking(effective),
  });
  if (!result.ok) throw unprocessable(result.message, { code: result.code, retryability: "requires_action" });
  return normalized;
}

export async function evaluatePiSelection(db: Db, input: PickInput): Promise<Result> {
  try {
    const { model, level, aiConnection } = input;
    if (aiConnection != null && (typeof model !== "string" || !model.trim())) {
      return refuse("pi_selection_model_required", "Choose a model when you choose an AI connection.");
    }
    if (typeof model !== "string" || !family(model)) return noModel;
    const ctx = await prepare(db, input);
    if (!ctx.ok) return ctx;
    if (aiConnection == null && family(model) !== family(ctx.defaultModel)) {
      const row = (await rowsFor(db, input, ctx)).find(item => item.available && item.model === model);
      return row ? refuse("pi_selection_connection_required",
        `Choose ${model} on ${row.connectionName}. A different model family needs its own AI connection.`) : noModel;
    }
    const binding = aiConnection == null ? ctx.own : shared(aiConnection);
    if (!binding) return unavailable;
    const account = await ctx.account(binding, input.refreshGateway);
    const result = check(ctx, account, model, level);
    if (!result.ok && result.code === "pi_selection_gateway_unavailable" && await keepingSelection(db, input)) {
      return check(ctx, account, model, level, true);
    }
    return result;
  } catch {
    return lookupFailed;
  }
}
