import { isDeepStrictEqual } from "node:util";
import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { agents, type Db } from "@paperclipai/db";
import { agentHarnessType, createAgentHireSchema, supportedEnvironmentDriversForAdapter } from "@paperclipai/shared";
import { and, eq } from "drizzle-orm";
import { findServerAdapter } from "../adapters/index.js";
import { normalizePiHireConfig } from "../adapters/pi-model-selection.js";
import { HttpError, notFound, unprocessable } from "../errors.js";
import { isPlainRecord, type AgentHireRecord } from "../lib/agent-records.js";
import { redactEventPayload } from "../redaction.js";
import { resolveNewAgentRunnerForCompany, assertRunnerTaskEnvironmentSupportsHarness, resolveNativePiRunnerConfig } from "./agent-runner-selection.js";
import { adapterSettingsService } from "./adapter-settings.js";
import { assertEnvironmentSelectionForCompany } from "./environment-selection.js";
import { environmentService } from "./environments.js";
import { installedNativePiDriverAvailable } from "./native-runtime/remote-provider-pack.js";
import { checkAgentProtectedEnvironmentKeys } from "./protected-environment-keys.js";
import { secretService } from "./secrets.js";

type Payload = Record<string, unknown>;
type Target = Pick<AgentHireRecord, "adapterType" | "adapterConfig" | "defaultEnvironmentId" | "status">;
const unavailableTarget = () => unprocessable("The proposed hire no longer has a pending agent in this company.");

function couldBePi(payload: Payload, missingTarget: boolean) {
  const type = payload.adapterType;
  const config = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : {};
  if (type === "pi_local" || config.provider === "pi_rpc" || config.acpxAgent === "pi"
    || Object.hasOwn(config, "piRpcThinkingLevel") || Object.hasOwn(config, "piThinkingLevel")) return true;
  // An absent row cannot disambiguate an old partial proposal; a present row supplies its own identity.
  return missingTarget && (typeof type !== "string" || !type.trim() || (type === "paperclip_runner"
    && (typeof config.provider !== "string" || !config.provider.trim()
      || (config.provider === "acpx" && (typeof config.acpxAgent !== "string" || !config.acpxAgent.trim())))));
}

function assertTarget(payload: Payload, target?: Target | null) {
  if (target === undefined || target?.status === "pending_approval") return;
  const snapshot = payload.requestedConfigurationSnapshot;
  if (couldBePi(payload, target === null) || (isPlainRecord(snapshot) && couldBePi(snapshot, target === null))
    || (target && couldBePi(target, false))) throw unavailableTarget();
}

/** An explicit Auto or Paperclip Pi card naming another adapter than its linked row is raw, stored or submitted. */
const explicitCard = (payload: Payload, target: Target) => payload.adapterType === "pi_local"
  && typeof payload.runner === "string" && payload.runner !== "legacy" && target.adapterType !== "pi_local";

/** A linked hire already has an execution adapter. Only an unlinked or explicit Pi card needs initial selection. */
export async function resolveApprovedHireRunner(db: Db, companyId: string, payload: Payload, target?: Target | null,
  source: "stored" | "submitted" = "stored", select = target === undefined || (target !== null && explicitCard(payload, target))) {
  assertTarget(payload, target);
  const adapterType = typeof payload.adapterType === "string" ? payload.adapterType : target?.adapterType ?? "process";
  const linked = target && adapterType === target.adapterType ? target.adapterConfig : undefined;
  const supplied = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : undefined;
  // New choices must be on the proposal itself. Only stored replay may use the original execution settings.
  const requested = source === "stored" && linked && (!supplied || isDeepStrictEqual(supplied, redactEventPayload(linked)))
    ? linked : supplied ?? {};
  const config = { ...requested };
  // Runner identity is decided once, when the proposal is written (see rowHarness). The row supplies it here only to a
  // stored payload the merge never saw: one without an adapter type, or a Paperclip Runner config that names no provider.
  const inherited = typeof payload.adapterType !== "string" || (source === "stored" && adapterType === "paperclip_runner")
    ? linked : undefined;
  if (inherited?.provider != null && config.provider === undefined) config.provider = inherited.provider;
  if (config.provider === "acpx" && inherited?.provider === "acpx" && config.acpxAgent === undefined) config.acpxAgent = inherited.acpxAgent;
  const rawCard = select && adapterType === "pi_local" && payload.runner !== "legacy";
  if (!rawCard && !(adapterType === "paperclip_runner" && config.provider === "pi_rpc")) {
    // Another adapter than the row's, without a config of its own, starts empty: it never takes the row's config.
    if (target && typeof payload.adapterType === "string" && adapterType !== target.adapterType && !supplied) {
      return { adapterType, adapterConfig: {} };
    }
    // Preserve linked Pi identity on partial edits, without applying runner defaults.
    if (target && supplied && agentHarnessType(adapterType, config) === "pi_local") return { adapterType, adapterConfig: config };
    return;
  }
  const placement = createAgentHireSchema.shape.defaultEnvironmentId.safeParse(
    Object.hasOwn(payload, "defaultEnvironmentId") ? payload.defaultEnvironmentId : target?.defaultEnvironmentId);
  if (!placement.success) throw unprocessable("Choose a valid environment for this hire.");
  const defaultEnvironmentId = placement.data;
  let selected = { adapterType, adapterConfig: config };
  if (rawCard) {
    const intent = createAgentHireSchema.shape.runner.safeParse(payload.runner);
    if (!intent.success) throw unprocessable("Expected auto, paperclip or legacy for runner");
    try { selected = await resolveNewAgentRunnerForCompany(db, companyId, { ...selected, defaultEnvironmentId, runner: intent.data }); }
    catch (error) {
      // The card selector may reject a missing model before the shared choice check can give guidance.
      if (error instanceof HttpError && isPlainRecord(error.details) && (error.details.code === "pi_thinking_level_invalid"
        || (error.details.code === "agent_runner_config_incompatible" && Array.isArray(error.details.fields)
          && error.details.fields.includes("model")))) normalizePiHireConfig(config);
      throw error;
    }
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
  return { ...selected, defaultEnvironmentId };
}

type Identity = { adapterType: string; adapterConfig: Record<string, unknown> };

/** An adapter type and its config travel together: the locked proposal's type and config, else the linked row's. */
function identitySource(stored?: Payload, target?: Target | null): Identity | undefined {
  if (typeof stored?.adapterType === "string") {
    return { adapterType: stored.adapterType, adapterConfig: isPlainRecord(stored.adapterConfig) ? stored.adapterConfig : {} };
  }
  return target ?? undefined;
}

/** A return to the linked row's own adapter without a usable config keeps the row's config, as activation applies it. */
const restoresRow = (replacement: Payload, source: Identity, target?: Target | null) => target != null
  && replacement.adapterType === target.adapterType && replacement.adapterType !== source.adapterType
  && !isPlainRecord(replacement.adapterConfig)
  && !(replacement.adapterType === "pi_local" && Object.hasOwn(replacement, "runner") && replacement.runner !== "legacy");

/**
 * A proposal for the source's adapter keeps the source's identity (adapter type, provider, ACPX harness) and takes model
 * and reasoning only from its own configuration; without one, a revision keeps its settings. A different adapter, or an
 * explicit Pi card, carries nothing over: its configuration is what was submitted, or the linked row's own.
 */
function reviseHireProposal(replacement: Payload, source: Identity, stored: Payload = {}, target?: Target | null): Payload {
  const submitted = isPlainRecord(replacement.adapterConfig) ? replacement.adapterConfig : undefined;
  if (restoresRow(replacement, source, target)) {
    const { runner: _runner, adapterConfig: _config, ...fields } = stored;
    return { ...fields, ...replacement };
  }
  if (submitsCard(replacement, source.adapterType)
    || (Object.hasOwn(replacement, "adapterType") && replacement.adapterType !== source.adapterType)) {
    const { runner: _runner, adapterConfig: _config, ...fields } = stored;
    return { ...fields, ...replacement, adapterConfig: submitted ?? {} };
  }
  if (!submitted) return { ...stored, ...replacement };
  const config = { ...submitted };
  if (config.provider === undefined && source.adapterConfig.provider !== undefined) config.provider = source.adapterConfig.provider;
  if (config.acpxAgent === undefined && config.provider === source.adapterConfig.provider
    && source.adapterConfig.acpxAgent !== undefined) config.acpxAgent = source.adapterConfig.acpxAgent;
  return { ...stored, ...replacement, adapterType: source.adapterType, adapterConfig: config };
}

/** A linked Paperclip Runner config that names no provider keeps the row's harness when the row is a Paperclip Runner too. */
function rowHarness(payload: Payload, target: Target): Payload {
  const config = payload.adapterConfig, row = target.adapterConfig;
  if (payload.adapterType !== "paperclip_runner" || target.adapterType !== "paperclip_runner" || !isPlainRecord(config)
    || config.provider !== undefined || row.provider == null) return payload;
  const adapterConfig: Payload = { ...config, provider: row.provider };
  if (row.provider === "acpx" && adapterConfig.acpxAgent === undefined && row.acpxAgent !== undefined) adapterConfig.acpxAgent = row.acpxAgent;
  return { ...payload, adapterConfig };
}

/** A submitted Pi card is raw even when linked: a new adapter type, or an explicit runner other than Legacy. */
function submitsCard(replacement: Payload, lockedType: unknown) {
  const type = Object.hasOwn(replacement, "adapterType") ? replacement.adapterType : lockedType;
  return type === "pi_local" && replacement.runner !== "legacy" && (type !== lockedType || Object.hasOwn(replacement, "runner"));
}

export async function prepareHireProposal(db: Db, companyId: string, replacement?: Payload, stored?: Payload) {
  if (stored && replacement && Object.hasOwn(replacement, "agentId") && replacement.agentId !== stored.agentId) {
    throw unprocessable("The proposal no longer refers to this agent.");
  }
  const link = (stored ?? replacement)?.agentId;
  let target: Target | null | undefined;
  if (link !== undefined) {
    if (typeof link !== "string" || !createAgentHireSchema.shape.setupAgentId.safeParse(link).success) throw unprocessable("Expected a valid pending agent ID");
    const [row] = await db.select({ status: agents.status, adapterType: agents.adapterType,
      adapterConfig: agents.adapterConfig, defaultEnvironmentId: agents.defaultEnvironmentId }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, link))).for("no key update");
    target = row ?? null;
    if (stored) assertTarget(stored, target);
  }
  // Like activation, a revision treats null, arrays and scalar values as no configuration edit, and a null type as none.
  if (replacement && Object.hasOwn(replacement, "adapterConfig") && !isPlainRecord(replacement.adapterConfig)) {
    const { adapterConfig: _ignored, ...fields } = replacement;
    replacement = fields;
  }
  if (replacement?.adapterType === null) {
    const { adapterType: _ignored, ...fields } = replacement;
    replacement = fields;
  }
  let payload = replacement ?? stored!;
  const source = identitySource(stored, target);
  const pi = (value?: Payload | Target | null) => typeof value?.adapterType === "string" && agentHarnessType(value.adapterType,
    isPlainRecord(value.adapterConfig) ? value.adapterConfig : {}) === "pi_local";
  if (replacement && source && (pi(target) || pi(stored))) payload = reviseHireProposal(replacement, source, stored, target);
  if (replacement && stored && link !== undefined) payload = { ...payload, agentId: link };
  if (replacement && target) payload = rowHarness(payload, target);
  if (replacement && payload.adapterType != null && typeof payload.adapterType !== "string") throw unprocessable("Expected an adapter type string");
  const card = Boolean(target && ((replacement && source && !restoresRow(replacement, source, target)
    && submitsCard(replacement, source.adapterType)) || explicitCard(payload, target)));
  const selected = await resolveApprovedHireRunner(db, companyId, payload, target, replacement ? "submitted" : "stored",
    target === undefined || card);
  if (replacement && link !== undefined && target?.status !== "pending_approval") throw notFound("Pending agent not found");
  if (selected) {
    if (target) {
      // The stored approval may contain the redacted view of the agent. Never copy its private settings into a proposal.
      if (!replacement || (stored && !Object.hasOwn(replacement, "adapterConfig"))) return payload;
      if (isPlainRecord(payload.adapterConfig)) {
        const adapterConfig = !card && isDeepStrictEqual(payload.adapterConfig, redactEventPayload(target.adapterConfig))
          ? payload.adapterConfig : selected.adapterConfig;
        payload = { ...payload, adapterType: selected.adapterType, adapterConfig,
          ...(card && selected.adapterType === "pi_local" ? { runner: "legacy" } : {}) };
      } else payload = { ...payload, adapterType: selected.adapterType };
    } else {
      payload = { ...payload, ...selected, ...(selected.adapterType === "pi_local" ? { runner: "legacy" } : {}) };
    }
  }
  if (!replacement && !selected) return payload;
  return secretService(db).normalizeHireApprovalPayloadForPersistence(companyId, payload, {
    strictMode: process.env.PAPERCLIP_SECRETS_STRICT_MODE === "true",
  });
}
