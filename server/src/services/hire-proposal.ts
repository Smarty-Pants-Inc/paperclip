import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { agents, type Db } from "@paperclipai/db";
import { createAgentHireSchema, supportedEnvironmentDriversForAdapter } from "@paperclipai/shared";
import { and, eq } from "drizzle-orm";
import { findServerAdapter } from "../adapters/index.js";
import { normalizePiHireConfig, piHireChoiceError } from "../adapters/pi-model-selection.js";
import { unprocessable } from "../errors.js";
import { isPlainRecord, type AgentHireRecord } from "../lib/agent-records.js";
import { resolveNewAgentRunnerForCompany, assertRunnerTaskEnvironmentSupportsHarness, resolveNativePiRunnerConfig } from "./agent-runner-selection.js";
import { adapterSettingsService } from "./adapter-settings.js";
import { assertEnvironmentSelectionForCompany } from "./environment-selection.js";
import { environmentService } from "./environments.js";
import { piRpcThinking } from "./native-runtime/provider-profile.js";
import { installedNativePiDriverAvailable } from "./native-runtime/remote-provider-pack.js";
import { checkAgentProtectedEnvironmentKeys } from "./protected-environment-keys.js";
import { secretService } from "./secrets.js";

type Payload = Record<string, unknown>;
type Target = Pick<AgentHireRecord, "adapterType" | "adapterConfig" | "defaultEnvironmentId" | "status">;
const unavailableTarget = () => unprocessable("The proposed hire no longer has a pending agent in this company.");

/**
 * What a proposal hires, the one classification every hire decision uses: its adapter type (for a linked hire without
 * one, the pending agent's) and provider (likewise). Native is Paperclip Runner with the pi_rpc provider. A card is an
 * Auto or Paperclip Pi choice not yet resolved to an adapter: Pi naming that runner, unless its agent is already
 * Legacy Pi. Pi without a runner is Legacy Pi as submitted, as on the parent.
 */
function classify(payload: Payload, target?: Target) {
  const adapterType = typeof payload.adapterType === "string" ? payload.adapterType : target?.adapterType;
  if (adapterType === "pi_local") {
    return (payload.runner === "auto" || payload.runner === "paperclip") && target?.adapterType !== "pi_local" ? "card" : "other";
  }
  const own = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : undefined;
  const row = target && isPlainRecord(target.adapterConfig) ? target.adapterConfig : undefined;
  return adapterType === "paperclip_runner" && (own?.provider ?? row?.provider) === "pi_rpc" ? "native" : "other";
}

/**
 * Every problem a fresh Pi request would meet before it is decided, in one answer, so a request that fixes all it lists
 * passes the first time: what to add (the adapter fields a revision misses, the model, a valid level) and, for a request
 * the native Pi projector will see, the settings it cannot honor, each by its own field.
 */
function assertPiRequest(config: Payload, adapter: string[] = [], projected = true) {
  const add: string[] = [], change: string[] = [];
  const model = typeof config.model === "string" ? config.model.trim() : "";
  if (!/^[^/\s]+\/\S+$/.test(model)) add.push("model");
  let level = false;
  for (const key of ["piRpcThinkingLevel", "piThinkingLevel", "thinking", "modelReasoningEffort", "reasoningEffort", "effort"]) {
    const value = config[key];
    if (value == null || (typeof value === "string" && (!value.trim() || value === "auto"))) continue;
    try { piRpcThinking({ [key.startsWith("pi") || key === "thinking" ? "piRpcThinkingLevel" : key]: value }); level = true; }
    catch { change.push(key); }
  }
  if (!level) add.push("piRpcThinkingLevel");
  if (projected) {
    for (const key of ["extraArgs", "args"]) {
      if (config[key] !== undefined && config[key] !== "" && !(Array.isArray(config[key]) && !config[key].length)) change.push(key);
    }
    if (config.command && config.command !== "pi") change.push("command");
    if (config.stdoutLogMode !== undefined && config.stdoutLogMode !== "compact") change.push("stdoutLogMode");
    if (config.homeMode !== undefined && config.homeMode !== "isolated") change.push("homeMode");
    change.push(...["promptTemplate", "bootstrapPromptTemplate"].filter(key => Object.hasOwn(config, key)));
  }
  if (!adapter.length && !add.length && !change.length) return;
  const settings = change.length ? `Paperclip Runner cannot honor these settings: ${change.join(", ")}` : "";
  if (!adapter.length && !add.length) {
    throw unprocessable(`${settings}. Remove or change them before retrying.`,
      { code: "agent_runner_config_incompatible", fields: [], remove: change });
  }
  const error = piHireChoiceError([...adapter, ...add], (adapter.length ? " A revision of a Pi hire must name, in one request,"
    + " its adapter (adapterType, and adapterConfig.provider for Paperclip Runner) and, for native Pi (adapterType"
    + " paperclip_runner, provider pi_rpc), adapterConfig.model and adapterConfig.piRpcThinkingLevel." : "")
    + ` Missing: ${adapter.length ? `${adapter.join(", ")}${add.length ? `; for native Pi also ${add.join(", ")}` : ""}` : add.join(", ")}.`
    + (settings ? ` ${settings}; remove or change them.` : ""));
  Object.assign(error.details as object, { remove: change });
  throw error;
}

/**
 * What a hire decision checks, as activation applies it: the proposal's own adapter type and config, and for a linked
 * hire the pending agent's current ones where the proposal has none. A request or revision with a body is not a replay:
 * it must state its own choices.
 */
function toActivate(payload: Payload, target: Target | undefined, fresh: boolean) {
  const adapterType = typeof payload.adapterType === "string" ? payload.adapterType : target?.adapterType ?? "process";
  const row = target && isPlainRecord(target.adapterConfig) ? target.adapterConfig : undefined;
  const own = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : undefined;
  return { adapterType, config: { ...(own ?? (!fresh && adapterType === target?.adapterType ? row : undefined)) } };
}

/**
 * Validates the configuration a hire decision will activate. A native Pi or Pi card configuration needs an explicit
 * model and reasoning level (#346). Only an unlinked Pi card is resolved to an adapter, once; a linked hire is never
 * given another configuration than the one it states.
 */
export async function resolveApprovedHireRunner(db: Db, companyId: string, payload: Payload, target?: Target | null, fresh = false) {
  // A linked proposal whose agent is gone cannot be decided, whatever its adapter. The decision also refuses any
  // approval that does not activate its pending agent.
  if (target === null) throw unavailableTarget();
  const kind = classify(payload, target);
  if (kind === "other") return;
  const { adapterType, config } = toActivate(payload, target, fresh);
  // The choices come first, so an incomplete request always gets the guidance; what passed this check is what goes on.
  // A request or revision gets every problem in one answer; Approve keeps its own check.
  if (fresh) assertPiRequest(config, [], kind === "native" || !target);
  const chosen: Record<string, unknown> = normalizePiHireConfig(config);
  if (kind === "card" && target) return;
  // As on the parent, an unlinked hire is placed where its creation places it (the instance default), whatever the
  // proposal names; a linked one where its activation puts it.
  const placement = createAgentHireSchema.shape.defaultEnvironmentId.safeParse(!target ? undefined
    : Object.hasOwn(payload, "defaultEnvironmentId") ? payload.defaultEnvironmentId : target.defaultEnvironmentId);
  if (!placement.success) throw unprocessable("Choose a valid environment for this hire.");
  const defaultEnvironmentId = placement.data;
  let selected = { adapterType, adapterConfig: kind === "native" ? { ...chosen, provider: "pi_rpc" } : chosen };
  if (kind === "card") {
    selected = await resolveNewAgentRunnerForCompany(db, companyId,
      { ...selected, defaultEnvironmentId, runner: payload.runner as "auto" | "paperclip" });
  }
  if (selected.adapterType === "paperclip_runner" && selected.adapterConfig.provider === "pi_rpc") {
    selected.adapterConfig = normalizePiHireConfig(selected.adapterConfig, config);
    // Validate the native profile using the direct hire's projector, without adopting its defaults.
    resolveNativePiRunnerConfig(selected.adapterConfig);
    if (!await installedNativePiDriverAvailable().catch(() => false)) throw unprocessable(
      "The native Pi driver is unavailable. Restore the installed provider pack and retry.", { code: "pi_rpc_driver_unavailable" });
    if (!findServerAdapter(selected.adapterType) || (await adapterSettingsService(db).getDisabledTypes()).includes(selected.adapterType)) {
      throw unprocessable("Paperclip Runner is not available on this instance. Enable it or choose another adapter.");
    }
    if (Object.hasOwn(config, "promptTemplate") || Object.hasOwn(config, "bootstrapPromptTemplate")) {
      throw unprocessable("New agents must use instructionsBundle/AGENTS.md instead of a legacy prompt template.");
    }
    await assertEnvironmentSelectionForCompany(environmentService(db), companyId, defaultEnvironmentId, {
      allowedDrivers: supportedEnvironmentDriversForAdapter(selected.adapterType),
    });
    await assertRunnerTaskEnvironmentSupportsHarness(db, companyId, { ...selected, defaultEnvironmentId });
    await checkAgentProtectedEnvironmentKeys(db, selected.adapterConfig, defaultEnvironmentId);
    selected.adapterConfig = normalizePaperclipRunnerAdapterConfig(selected.adapterType, selected.adapterConfig);
  }
  return selected;
}

/**
 * Prepares a hire proposal for the approval: a new request (no stored proposal), a revision (replacement), or a resubmit
 * without a body. As on the parent, a revision replaces the stored proposal and no body keeps it; nothing from a stored
 * proposal is copied into a revision. Every linked proposal needs its agent present, in this company and pending.
 */
export async function prepareHireProposal(db: Db, companyId: string, replacement?: Payload, stored?: Payload) {
  if (stored && replacement && typeof replacement.agentId === "string" && replacement.agentId !== stored.agentId) {
    throw unprocessable("The proposal no longer refers to this agent.");
  }
  const proposal = replacement ?? stored!;
  if (proposal.adapterType != null && typeof proposal.adapterType !== "string") throw unprocessable("Expected an adapter type string");
  // As on the parent, only a string links a pending agent.
  const link = typeof (stored ?? replacement)?.agentId === "string" ? (stored ?? replacement)!.agentId as string : undefined;
  let target: Target | undefined;
  if (link !== undefined) {
    if (!createAgentHireSchema.shape.setupAgentId.safeParse(link).success) throw unprocessable("Expected a valid pending agent ID");
    const [row] = await db.select({ status: agents.status, adapterType: agents.adapterType,
      adapterConfig: agents.adapterConfig, defaultEnvironmentId: agents.defaultEnvironmentId }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, link))).for("no key update");
    // Every linked proposal needs its agent present, in this company and still pending, before anything is written.
    if (row?.status !== "pending_approval") throw unavailableTarget();
    target = row;
  }
  let payload = stored && replacement && link !== undefined ? { ...replacement, agentId: link } : proposal;
  // A revision of a native Pi proposal or Pi card chooses its harness by its own fields only: an adapter type and, for
  // Paperclip Runner (shared by several harnesses), a provider; a native Pi or Pi card choice also states both choices.
  // Nothing is inferred from the stored proposal or the pending agent; their kind only says that this rule applies.
  if (stored && replacement && classify(stored, target) !== "other") {
    const own = isPlainRecord(replacement.adapterConfig) ? replacement.adapterConfig : {};
    const named = (value: unknown) => typeof value === "string" && value.trim() !== "";
    // Paperclip Runner also needs its provider, so a missing type lists it too.
    const adapter = !named(replacement.adapterType) ? ["adapterType", ...(named(own.provider) ? [] : ["provider"])]
      : replacement.adapterType === "paperclip_runner" && !named(own.provider) ? ["provider"] : [];
    // One answer names everything still missing or refused. A card over Legacy Pi is kept as submitted, unprojected.
    const projected = classify(replacement, target) === "native" || (classify(replacement, target) === "card" && !target);
    if (adapter.length || classify(replacement) !== "other") assertPiRequest(own, adapter, adapter.length > 0 || projected);
  }
  // A request or revision with a body states its own choices; the linked agent may only name the type and provider.
  // Without a body the stored proposal is kept exactly, as on the parent, and checked as Approve will activate it.
  const selected = await resolveApprovedHireRunner(db, companyId, payload, target, replacement !== undefined);
  if (!replacement) return payload;
  const submitted = payload.adapterConfig;
  if (selected && !target) {
    // An unlinked Pi card is resolved once, here; the stored proposal names the adapter it resolved to.
    payload = { ...payload, ...selected, ...(selected.adapterType === "pi_local" ? { runner: "legacy" } : {}) };
  } else if (selected && isPlainRecord(submitted)) {
    // As on the parent, a native config is stored with the provider and the choices it is decided with.
    payload = { ...payload, adapterConfig: normalizePiHireConfig({ ...submitted, provider: "pi_rpc" }) };
  }
  return secretService(db).normalizeHireApprovalPayloadForPersistence(companyId, payload, {
    strictMode: process.env.PAPERCLIP_SECRETS_STRICT_MODE === "true",
  });
}
