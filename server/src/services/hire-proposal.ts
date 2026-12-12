import { agents, type Db } from "@paperclipai/db";
import { createAgentHireSchema } from "@paperclipai/shared";
import { and, eq } from "drizzle-orm";
import { assertAdapterHireModelPolicy } from "../adapters/adapter-hire-model-selection.js";
import { assertPiHireModelPolicy, isNativePiAgent, normalizePiHireConfig, piHireChoiceError } from "../adapters/pi-model-selection.js";
import { unprocessable } from "../errors.js";
import { isPlainRecord, jsonEqual, type AgentHireRecord } from "../lib/agent-records.js";
import { isModelPolicyConfigured } from "./model-policy.js";
import { secretService } from "./secrets.js";

type Payload = Record<string, unknown>;
type Target = Pick<AgentHireRecord, "adapterType" | "adapterConfig" | "status">;
const unavailableTarget = () => unprocessable("The proposed hire no longer has a pending agent in this company.");

/**
 * What a proposal hires: its adapter type (for a linked hire without one, the pending agent's) and provider (likewise).
 * Native is Paperclip Runner with the pi_rpc provider. Everything else, a Pi card included, is activated as submitted,
 * as on the parent: the approval flow selects no runner.
 */
function classify(payload: Payload, target?: Target) {
  const adapterType = typeof payload.adapterType === "string" ? payload.adapterType : target?.adapterType;
  const own = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : undefined;
  const row = target && isPlainRecord(target.adapterConfig) ? target.adapterConfig : undefined;
  return adapterType === "paperclip_runner" && (own?.provider ?? row?.provider) === "pi_rpc" ? "native" : "other";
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
 * Returns the payload the decision can activate after checking its choices. An unlinked native Pi hire uses the
 * validated role and config for creation; other decisions keep their payload, including linked patch semantics.
 */
export async function resolveApprovedHireRunner(db: Db, companyId: string, payload: Payload, target?: Target | null, fresh = false) {
  // A linked proposal whose agent is gone cannot be decided, whatever its adapter. The decision also refuses any
  // approval that does not activate its pending agent.
  if (target === null) throw unavailableTarget();
  const { adapterType, config } = toActivate(payload, target, fresh);
  // Only internal provisioners issue this marker. Replaying their exact pending config is not a new pick.
  if (!fresh && payload.systemModelDefaults === true && target?.status === "pending_approval"
    && target.adapterType === adapterType && jsonEqual(payload.adapterConfig, target.adapterConfig)) return payload;
  const nativePi = classify(payload, target) === "native";
  const policyConfigured = isModelPolicyConfigured();
  if (!nativePi && !policyConfigured) return payload;
  const normalized = nativePi ? normalizePiHireConfig(config) : config;
  // Approval checks the role activation uses: the proposal's, else the pending agent's saved role.
  let role = typeof payload.role === "string" && (!nativePi || payload.role.trim()) ? payload.role : null;
  const targetId: unknown = target ? (target as Record<string, unknown>).id : undefined;
  const pendingId = typeof targetId === "string" ? targetId : typeof payload.agentId === "string" ? payload.agentId : null;
  if (role === null && pendingId) {
    role = (await db.select({ role: agents.role }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, pendingId))))[0]?.role ?? null;
  }
  // A new agent saved with no role gets the schema's default role. The pending agent's id is passed, so a row
  // that names it in v2_agents applies.
  const activationRole = role ?? "general";
  if (nativePi) assertPiHireModelPolicy(activationRole, normalized, pendingId);
  if (policyConfigured && !(fresh && nativePi)) {
    // Activation uses the replacement config whole, or retains the pending agent's config if absent, even
    // when changing the adapter type. Check that actual pick, not a provider inferred from a replaced config.
    const effective = !fresh && !isPlainRecord(payload.adapterConfig) && isPlainRecord(target?.adapterConfig)
      ? target.adapterConfig : config;
    if (!nativePi || !isNativePiAgent({ adapterType, adapterConfig: effective })) {
      assertAdapterHireModelPolicy(activationRole, adapterType, effective, pendingId);
    }
  }
  // A new agent must be written with the same values validated here, including for older approvals that saved aliases.
  return nativePi && pendingId === null ? { ...payload, role: activationRole, adapterConfig: normalized } : payload;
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
    const [row] = await db.select({ status: agents.status, adapterType: agents.adapterType, adapterConfig: agents.adapterConfig })
      .from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, link))).for("no key update");
    // Every linked proposal needs its agent present, in this company and still pending, before anything is written.
    if (row?.status !== "pending_approval") throw unavailableTarget();
    target = row;
  }
  let payload = stored && replacement && link !== undefined ? { ...replacement, agentId: link } : proposal;
  if (replacement && Object.hasOwn(payload, "systemModelDefaults")) {
    payload = { ...payload };
    delete payload.systemModelDefaults;
  }
  // A revision of a native Pi proposal chooses its harness by its own fields only: an adapter type and, for Paperclip
  // Runner (shared by several harnesses), a provider; a native Pi choice also states both choices.
  // Nothing is inferred from the stored proposal or the pending agent; their kind only says that this rule applies.
  if (stored && replacement && classify(stored, target) !== "other") {
    const own = isPlainRecord(replacement.adapterConfig) ? replacement.adapterConfig : {};
    const named = (value: unknown) => typeof value === "string" && value.trim() !== "";
    // Paperclip Runner also needs its provider, so a missing type lists it too.
    const adapter = !named(replacement.adapterType) ? ["adapterType", ...(named(own.provider) ? [] : ["provider"])]
      : replacement.adapterType === "paperclip_runner" && !named(own.provider) ? ["provider"] : [];
    // Until the adapter is named nothing decides this request, so the answer only lists what to add: the adapter, and
    // the choices the #346 check itself finds missing, which only native Pi needs.
    let choices: string[] = [];
    try { if (adapter.length || classify(replacement) !== "other") normalizePiHireConfig(own); }
    catch (error) { if (!adapter.length) throw error; choices = (error as { details?: { fields?: string[] } }).details?.fields ?? []; }
    if (adapter.length) throw piHireChoiceError([...adapter, ...choices], " A revision of a Pi hire names its own adapter: adapterType, and"
      + " adapterConfig.provider for paperclip_runner. Native Pi (paperclip_runner, provider pi_rpc) also names"
      + " adapterConfig.model and adapterConfig.piRpcThinkingLevel."
      + ` Missing: ${adapter.join(", ")}${choices.length ? `; for native Pi also ${choices.join(", ")}` : ""}.`);
  }
  // A request or revision with a body states its own choices; the linked agent may only name the type and provider.
  // Without a body the stored proposal is kept exactly, as on the parent, and checked as Approve will activate it.
  await resolveApprovedHireRunner(db, companyId, payload, target, replacement !== undefined);
  if (!replacement) return payload;
  const submitted = payload.adapterConfig;
  if (classify(payload, target) === "native" && isPlainRecord(submitted)) {
    // As on the parent, a native config is stored with the provider and the choices it is decided with.
    payload = { ...payload, adapterConfig: normalizePiHireConfig({ ...submitted, provider: "pi_rpc" }) };
  }
  return secretService(db).normalizeHireApprovalPayloadForPersistence(companyId, payload, {
    strictMode: process.env.PAPERCLIP_SECRETS_STRICT_MODE === "true",
  });
}
