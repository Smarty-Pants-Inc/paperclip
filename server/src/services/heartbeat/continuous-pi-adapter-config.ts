import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { managedAiSessionFingerprintConfig } from "../ai-connection-runtime.js";
import { canonicalizeEffectiveRunConfigCategory, createEffectiveRunConfigSubcategoryFingerprints } from "../effective-run-config-fingerprints.js";
import { and, desc, eq } from "drizzle-orm";
import { agentConfigRevisions, heartbeatRuns, type agents, type Db } from "@paperclipai/db";
import { resolveManagedInstructionsRoot } from "../agent-instructions.js";
import {
  buildEffectiveRunSessionConfigMetadata, readConfigFingerprintFromSessionParams,
  SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY, type EffectiveRunSessionConfigMetadata,
} from "./workspaces.js";

type MetadataInput = Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0];
const BINDING_KEYS = ["instructionsBundleMode", "instructionsRootPath", "instructionsEntryFile", "instructionsFilePath"] as const;
// Current fingerprints already exclude these. Only model_inputs compatibility
// needs to reconstruct them; do not create a second model-change policy here.
const OLD_MODEL_KEYS = ["model", "piRpcThinkingLevel"] as const;

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}
function without(config: Record<string, unknown>, keys: readonly string[]) {
  const result = { ...config };
  for (const key of keys) delete result[key];
  return result;
}
function differingKeys(before: Record<string, unknown>, after: Record<string, unknown>) {
  return [...new Set([...Object.keys(before), ...Object.keys(after)])].filter(key =>
    Object.hasOwn(before, key) !== Object.hasOwn(after, key) || !isDeepStrictEqual(before[key], after[key])).sort();
}

/** Per-key proof for our continuous-Pi seam, using the unmodified category builder.
 * A revision is evidence of a prior input, not permission to resume that input.
 * Only an exact stored hash match followed by a carryable-only diff can keep it.
 */
export async function continuousPiAdapterConfigCompatibility(db: Db, input: {
  agent: typeof agents.$inferSelect;
  metadataInput: MetadataInput;
  currentMetadata: EffectiveRunSessionConfigMetadata;
  storedParams: Record<string, unknown> | null | undefined;
  previousRunId: string | null | undefined;
  allowKeep: boolean;
  compositions: readonly Partial<MetadataInput>[];
}) {
  const current = input.metadataInput.effectiveAdapterConfig;
  const stripped = await buildEffectiveRunSessionConfigMetadata({ ...input.metadataInput,
    effectiveAdapterConfig: without(current, [...BINDING_KEYS, ...OLD_MODEL_KEYS]) });
  // Observational only: retain key names and hashes, never configuration
  // values. Use the existing canonicalizer (including credential redaction and
  // secret-manifest identity), at its original adapterConfig path. This map
  // authorizes no extra keep; a future rule needs its own driver-road proof.
  const effective = normalizePaperclipRunnerAdapterConfig(input.agent.adapterType,
    managedAiSessionFingerprintConfig(current, input.metadataInput.managedAiHome));
  const canonical = record(canonicalizeEffectiveRunConfigCategory({ category: "session", value: { adapterConfig: effective },
    secretManifest: input.metadataInput.secretManifest }));
  const keyFingerprints = createEffectiveRunConfigSubcategoryFingerprints({ category: "session",
    value: record(canonical.adapterConfig), subcategories: Object.keys(effective).sort() });
  const receipt = { version: 1 as const, fingerprintVersion: stripped.version, fingerprint: stripped.categoryFingerprints.adapterConfig, keyFingerprints };
  const stored = readConfigFingerprintFromSessionParams(input.storedParams);
  const storedHash = stored?.categoryFingerprints?.adapterConfig;
  const result = { receipt, compatibleMetadata: [] as EffectiveRunSessionConfigMetadata[], resetReason: null as string | null };
  if (!storedHash || stored?.version !== input.currentMetadata.version || storedHash === input.currentMetadata.categoryFingerprints.adapterConfig) return result;

  const previousReceipt = record(input.storedParams?.[SESSION_CONTINUOUS_PI_ADAPTER_CONFIG_KEY]);
  if (input.allowKeep && previousReceipt.version === receipt.version && previousReceipt.fingerprintVersion === receipt.fingerprintVersion &&
      previousReceipt.fingerprint === receipt.fingerprint) {
    // The saved fingerprint without carryable keys proves all retained inputs
    // equal, without consulting historical rows on every subsequent turn.
    result.compatibleMetadata.push({ ...input.currentMetadata,
      categoryFingerprints: { ...input.currentMetadata.categoryFingerprints, adapterConfig: storedHash } });
    return result;
  }

  const revisions = await db.select({ before: agentConfigRevisions.beforeConfig, after: agentConfigRevisions.afterConfig })
    .from(agentConfigRevisions).where(and(eq(agentConfigRevisions.companyId, input.agent.companyId), eq(agentConfigRevisions.agentId, input.agent.id)))
    .orderBy(desc(agentConfigRevisions.createdAt), desc(agentConfigRevisions.id));
  const rawSnapshots = revisions.flatMap(revision => [revision.before, revision.after])
    .filter(snapshot => snapshot.adapterType === undefined || snapshot.adapterType === input.agent.adapterType)
    .map(snapshot => normalizePaperclipRunnerAdapterConfig(input.agent.adapterType, record(snapshot.adapterConfig)));
  // Revisions store agent settings, while the fingerprint sees the effective
  // run config. Preserve runtime-only fields when replaying a settings change;
  // an independently changed runtime input must still fail the stored hash.
  const agentConfig = normalizePaperclipRunnerAdapterConfig(input.agent.adapterType, record(input.agent.adapterConfig));
  const snapshots = rawSnapshots.flatMap(snapshot => {
    const effective = { ...current };
    for (const key of new Set([...Object.keys(agentConfig), ...Object.keys(snapshot)])) {
      if (Object.hasOwn(snapshot, key)) effective[key] = snapshot[key]; else delete effective[key];
    }
    return [snapshot, effective];
  });
  const [priorRun] = input.previousRunId ? await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.previousRunId), eq(heartbeatRuns.companyId, input.agent.companyId), eq(heartbeatRuns.agentId, input.agent.id))) : [];
  const priorContext = record(record(record(priorRun?.profile).nativeExecutionInput).runtimeContext);
  const workingCopy = record(record(priorContext.instructions).workingCopy);
  const bindings: Record<string, unknown>[] = [current, record(input.agent.adapterConfig), ...snapshots];
  const roots = new Set<string>([resolveManagedInstructionsRoot(input.agent)]);
  for (const config of bindings) if (typeof config.instructionsRootPath === "string") roots.add(config.instructionsRootPath);
  const entries = new Set<string>(["AGENTS.md"]);
  for (const config of bindings) if (typeof config.instructionsEntryFile === "string") entries.add(config.instructionsEntryFile);
  // Agent-directory copies have root=.../live, entry=instructions/AGENTS.md;
  // only instructionsFilePath changes. The binding root remains canonical.
  const copyFiles = typeof workingCopy.rootPath === "string" && typeof workingCopy.entryPath === "string"
    ? [path.join(workingCopy.rootPath, workingCopy.entryPath)] : [];
  for (const root of roots) for (const entry of entries) {
    bindings.push({ instructionsBundleMode: "managed", instructionsRootPath: root,
      instructionsEntryFile: entry, instructionsFilePath: path.join(root, entry) });
    for (const file of copyFiles) bindings.push({ instructionsBundleMode: "managed", instructionsRootPath: root,
      instructionsEntryFile: entry, instructionsFilePath: file });
  }

  // Presence is independent for each binding key: bindEntry can fill a
  // partially bound pre-upgrade config as well as a completely unbound one.
  const bases = new Map<string, Record<string, unknown>>();
  for (const source of [current, ...snapshots]) {
    const base = without(source, [...BINDING_KEYS, ...OLD_MODEL_KEYS]);
    bases.set(JSON.stringify(Object.fromEntries(Object.keys(base).sort().map(key => [key, base[key]]))), base);
  }
  const bindingVariants = new Map<string, Record<string, unknown>>();
  for (const binding of bindings) for (let mask = 0; mask < 1 << BINDING_KEYS.length; mask++) {
    const variant: Record<string, unknown> = {};
    BINDING_KEYS.forEach((key, bit) => { if ((mask & (1 << bit)) && Object.hasOwn(binding, key)) variant[key] = binding[key]; });
    bindingVariants.set(JSON.stringify(variant), variant);
  }
  const candidates = [...bases.values()].flatMap(base => [...bindingVariants.values()].map(binding => ({ ...base, ...binding })));
  const savedKeys = record(previousReceipt.keyFingerprints);
  // Observation can name a reset even when no revision exists. It must never
  // authorize a keep: that requires a category-hash proof above or below.
  let unsafeKeys: string[] | null = previousReceipt.version === receipt.version &&
    previousReceipt.fingerprintVersion === receipt.fingerprintVersion && Object.keys(savedKeys).length > 0 &&
    Object.values(savedKeys).every(value => typeof value === "string" && /^v\d+:sha256:[a-f0-9]{64}$/.test(value))
    ? differingKeys(savedKeys, keyFingerprints).filter(key => !([...BINDING_KEYS, ...OLD_MODEL_KEYS] as readonly string[]).includes(key)) : null;
  for (const composition of input.compositions) {
    const oldModels = composition.continuousPiFingerprintComposition === "model_inputs";
    const carryable: readonly string[] = oldModels ? [...BINDING_KEYS, ...OLD_MODEL_KEYS] : BINDING_KEYS;
    const modelInputs = oldModels ? [null, current, ...snapshots] : [null];
    const seen = new Set<string>();
    for (const candidate of candidates) for (const modelInput of modelInputs) {
      const prior = { ...candidate };
      // For current compositions these keys have no hash representation at all.
      // Keep the current values when using a revision for binding evidence.
      for (const key of OLD_MODEL_KEYS) {
        const source = oldModels ? modelInput ?? candidate : current;
        if (Object.hasOwn(source, key)) prior[key] = source[key]; else delete prior[key];
      }
      const identity = JSON.stringify(prior);
      if (seen.has(identity)) continue;
      seen.add(identity);
      const metadata = await buildEffectiveRunSessionConfigMetadata({ ...input.metadataInput, ...composition, effectiveAdapterConfig: prior });
      if (metadata.categoryFingerprints.adapterConfig !== storedHash) continue;
      const changed = differingKeys(prior, current);
      const unsafe = changed.filter(key => !carryable.includes(key));
      if (input.allowKeep && unsafe.length === 0) {
        result.compatibleMetadata.push(metadata);
        return result;
      }
      if (!unsafeKeys?.length && unsafe.length) unsafeKeys = unsafe;
    }
  }
  // Values (including unknown credential-like keys) never enter the notice.
  result.resetReason = `continuous_pi_adapter_config_changed:${unsafeKeys?.map(key => key.replace(/[\r\n]/g, char => char === "\r" ? "\\r" : "\\n")).join(",") || "unproven_prior_config"}`;
  return result;
}
