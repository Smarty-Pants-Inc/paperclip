import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { agents, type Db } from "@paperclipai/db";
import { agentHarnessType, createAgentHireSchema, supportedEnvironmentDriversForAdapter } from "@paperclipai/shared";
import { and, eq } from "drizzle-orm";
import { findServerAdapter } from "../adapters/index.js";
import { normalizePiHireConfig } from "../adapters/pi-model-selection.js";
import { HttpError, unprocessable } from "../errors.js";
import { isPlainRecord, type AgentHireRecord } from "../lib/agent-records.js";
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

const text = (value: unknown) => typeof value === "string" ? value : undefined;

/**
 * Absent means undefined, null or not a string, for every field that decides the runner and harness. `provider` and
 * `acpxAgent` are Paperclip Runner fields only; another adapter's config keeps its own fields as they are.
 */
function withoutAbsentIdentity(payload: Payload, fallbackType?: string): Payload {
  const next: Payload = { ...payload };
  for (const key of ["adapterType", "runner"]) if (Object.hasOwn(next, key) && typeof next[key] !== "string") delete next[key];
  if (isPlainRecord(next.adapterConfig) && (text(next.adapterType) ?? fallbackType) === "paperclip_runner") {
    const config = { ...next.adapterConfig };
    for (const key of ["provider", "acpxAgent"]) if (Object.hasOwn(config, key) && typeof config[key] !== "string") delete config[key];
    next.adapterConfig = config;
  }
  return next;
}

/** A Pi proposal's identity and choices: its harness, model and reasoning level (or, with keep false, everything else). */
const PI_CHOICES = ["provider", "acpxAgent", "model", "piRpcThinkingLevel", "piThinkingLevel", "thinking",
  "modelReasoningEffort", "reasoningEffort", "effort"];
const piChoices = (config: Record<string, unknown>, keep: boolean) =>
  Object.fromEntries(Object.entries(config).filter(([key]) => PI_CHOICES.includes(key) === keep));

/**
 * A proposal whose config is still the hire's own redacted record of the pending agent, written with
 * `requestedConfigurationSnapshot` when the hire was requested. A submitted config drops that record.
 */
const isHireRecord = (payload: Payload) => isPlainRecord(payload.requestedConfigurationSnapshot);

/**
 * A linked Pi title-only revision keeps only the proposal's choices: it is recorded like the hire's own record, so at
 * Approve the agent's current configuration (for the same harness) gives every other setting, never a stored copy.
 */
function keepsChoicesOnly(payload: Payload, adapterType: unknown): Payload {
  const config = payload.adapterConfig;
  if (isHireRecord(payload) || typeof adapterType !== "string" || !isPlainRecord(config)
    || agentHarnessType(adapterType, config) !== "pi_local") return payload;
  return { ...payload, requestedConfigurationSnapshot: { adapterType, adapterConfig: piChoices(config, true) } };
}

/** The same harness: the same adapter type and, for a Paperclip Runner, the same provider and ACPX harness. */
const sameHarness = (adapterType: string, row: Record<string, unknown>, proposal: Record<string, unknown>) =>
  adapterType !== "paperclip_runner" || (text(row.provider) === text(proposal.provider) && text(row.acpxAgent) === text(proposal.acpxAgent));

/** An explicit Auto or Paperclip Pi card naming another adapter than its linked row is raw, stored or submitted. */
const explicitCard = (payload: Payload, target: Target) => payload.adapterType === "pi_local"
  && typeof payload.runner === "string" && payload.runner !== "legacy" && target.adapterType !== "pi_local";

/** A linked hire already has an execution adapter. Only an unlinked or explicit Pi card needs initial selection. */
export async function resolveApprovedHireRunner(db: Db, companyId: string, payload: Payload, target?: Target | null,
  source: "stored" | "submitted" = "stored", select = target === undefined || (target !== null && explicitCard(payload, target))) {
  payload = withoutAbsentIdentity(payload, target?.adapterType);
  // A linked proposal whose agent is gone cannot be decided, whatever its adapter. The decision also refuses any
  // approval that does not activate its pending agent.
  if (target === null) throw unavailableTarget();
  const adapterType = typeof payload.adapterType === "string" ? payload.adapterType : target?.adapterType ?? "process";
  const linked = target && adapterType === target.adapterType && isPlainRecord(target.adapterConfig) ? target.adapterConfig : undefined;
  const supplied = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : undefined;
  // New choices must be on the proposal itself. A stored proposal without a config replays the pending agent's own, and a
  // submitted config applies exactly as submitted. Only the hire's own record of a Pi agent (redacted, possibly out of
  // date) is not applied as is: it gives its identity and choices, and the agent's current configuration for the same
  // harness gives every other setting.
  const config = source !== "stored" || !linked ? { ...supplied }
    : !supplied ? { ...linked }
    : isHireRecord(payload) && agentHarnessType(adapterType, supplied) === "pi_local" && sameHarness(adapterType, linked, supplied)
      ? { ...piChoices(linked, false), ...piChoices(supplied, true) }
    : { ...supplied };
  // The one place the row supplies runner identity: a Paperclip Runner config that names no provider, on any such row.
  // A config that names a provider is never changed.
  const filled = adapterType === "paperclip_runner" && config.provider === undefined && typeof linked?.provider === "string";
  if (filled) {
    config.provider = linked!.provider;
    if (config.provider === "acpx" && config.acpxAgent === undefined && typeof linked!.acpxAgent === "string") config.acpxAgent = linked!.acpxAgent;
  }
  const rawCard = select && adapterType === "pi_local" && payload.runner !== "legacy";
  if (!rawCard && !(adapterType === "paperclip_runner" && config.provider === "pi_rpc")) {
    // Another adapter than the row's, without a config of its own, starts empty: it never takes the row's config.
    if (target && typeof payload.adapterType === "string" && adapterType !== target.adapterType && !supplied) {
      return { adapterType, adapterConfig: {} };
    }
    if (filled) return { adapterType, adapterConfig: config };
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

type Identity = { adapterType: string; provider?: string; acpxAgent?: string };

/**
 * The locked identity: the proposal's own adapter type, else the linked row's; for a Paperclip Runner, with the
 * proposal's own provider and ACPX harness, else the row's for that same type. An adapter type and its harness travel
 * together. Other adapters own a field named provider; it is never carried.
 */
function lockedIdentity(stored?: Payload, target?: Target | null): Identity | undefined {
  const adapterType = text(stored?.adapterType) ?? target?.adapterType;
  if (adapterType === undefined) return undefined;
  if (adapterType !== "paperclip_runner") return { adapterType };
  const ownConfig = stored?.adapterConfig;
  const own = isPlainRecord(ownConfig) ? ownConfig : {};
  const row = target?.adapterType === adapterType && isPlainRecord(target.adapterConfig) ? target.adapterConfig : {};
  const harness = text(own.provider) !== undefined ? own : row;
  return { adapterType, provider: text(harness.provider), acpxAgent: text(harness.acpxAgent) };
}

/** A return to the linked row's own adapter without a usable config keeps the row's config, as activation applies it. */
const restoresRow = (replacement: Payload, source: Identity, target?: Target | null) => target != null
  && replacement.adapterType === target.adapterType && replacement.adapterType !== source.adapterType
  && !isPlainRecord(replacement.adapterConfig)
  && !(replacement.adapterType === "pi_local" && Object.hasOwn(replacement, "runner") && replacement.runner !== "legacy");

/**
 * A proposal for the source's adapter keeps the source's adapter type (and, for a Paperclip Runner, its provider and ACPX
 * harness) and takes every other choice only from its own configuration; without one, a revision keeps its settings. A
 * different adapter, or an explicit Pi card, carries nothing over: its configuration is what was submitted, or the linked
 * row's own. As before, metadata and runtime settings come only from the revision itself: a stored hire approval may
 * hold their redacted view, never values to apply.
 */
function reviseHireProposal(replacement: Payload, source: Identity, stored: Payload = {}, target?: Target | null): Payload {
  const submitted = isPlainRecord(replacement.adapterConfig) ? replacement.adapterConfig : undefined;
  const { metadata: _metadata, runtimeConfig: _runtimeConfig, ...kept } = stored;
  if (restoresRow(replacement, source, target)) {
    const { runner: _runner, adapterConfig: _config, ...fields } = kept;
    return { ...fields, ...replacement };
  }
  if (submitsCard(replacement, source.adapterType)
    || (Object.hasOwn(replacement, "adapterType") && replacement.adapterType !== source.adapterType)) {
    const { runner: _runner, adapterConfig: _config, ...fields } = kept;
    return { ...fields, ...replacement, adapterConfig: submitted ?? {} };
  }
  if (!submitted) return target ? keepsChoicesOnly({ ...kept, ...replacement }, source.adapterType) : { ...kept, ...replacement };
  // A Runner config that names a provider is used as submitted; one that names none takes the source's harness.
  const config = { ...submitted };
  if (config.provider === undefined && source.provider !== undefined) {
    config.provider = source.provider;
    if (config.acpxAgent === undefined && source.acpxAgent !== undefined) config.acpxAgent = source.acpxAgent;
  }
  return { ...kept, ...replacement, adapterType: source.adapterType, adapterConfig: config };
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
    // Every linked proposal needs its agent present, in this company and still pending, before anything is written.
    if (target?.status !== "pending_approval") throw unavailableTarget();
  }
  const locked = stored && withoutAbsentIdentity(stored, target?.adapterType);
  const source = lockedIdentity(locked, target);
  // Like activation, a revision treats null, arrays and scalar values as no configuration edit; absent identity is absent.
  if (replacement) {
    replacement = withoutAbsentIdentity(replacement, source?.adapterType ?? target?.adapterType);
    if (Object.hasOwn(replacement, "adapterConfig") && !isPlainRecord(replacement.adapterConfig)) {
      const { adapterConfig: _ignored, ...fields } = replacement;
      replacement = fields;
    }
  }
  let payload = replacement ?? stored!;
  const pi = (type: string | undefined, config: Record<string, unknown>) => type !== undefined && agentHarnessType(type, config) === "pi_local";
  // A revision with its own config that keeps the proposal's adapter (type omitted or the same) takes the locked type,
  // whatever the adapter; only a Paperclip Runner also takes the locked provider and ACPX harness. The other revision
  // rules (metadata-only, adapter change, return to the row, explicit card) apply where a Pi identity is involved.
  const sameType = Boolean(replacement && source && isPlainRecord(replacement.adapterConfig) && !submitsCard(replacement, source.adapterType)
    && !(Object.hasOwn(replacement, "adapterType") && replacement.adapterType !== source.adapterType));
  const merged = Boolean(replacement && source && (sameType || pi(target?.adapterType, isPlainRecord(target?.adapterConfig) ? target.adapterConfig : {})
    || pi(source.adapterType, { provider: source.provider, acpxAgent: source.acpxAgent })));
  if (merged) payload = reviseHireProposal(replacement!, source!, locked, target);
  if (replacement && stored && link !== undefined) payload = { ...payload, agentId: link };
  // A submitted config is the hirer's own, no longer the hire's record of the agent (as when a revision replaced it).
  if (replacement && Object.hasOwn(replacement, "adapterConfig")) {
    const { requestedConfigurationSnapshot: _record, ...submitted } = payload;
    payload = submitted;
  }
  // Only a return to the row's own adapter after a proposal of another type reads the row's config; fresh input never does.
  const restored = merged && restoresRow(replacement!, source!, target);
  const card = Boolean(target && ((replacement && source && !restored && submitsCard(replacement, source.adapterType))
    || explicitCard(payload, target)));
  // Only a submitted config is new input; a revision without one reuses the stored proposal.
  const selected = await resolveApprovedHireRunner(db, companyId, payload, target,
    replacement && !restored && Object.hasOwn(replacement, "adapterConfig") ? "submitted" : "stored", target === undefined || card);
  if (selected) {
    if (target) {
      // The stored approval may contain the redacted view of the agent. Never copy its private settings into a proposal.
      if (!replacement || (stored && !Object.hasOwn(replacement, "adapterConfig"))) return payload;
      if (isPlainRecord(payload.adapterConfig)) {
        payload = { ...payload, adapterType: selected.adapterType, adapterConfig: selected.adapterConfig,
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
