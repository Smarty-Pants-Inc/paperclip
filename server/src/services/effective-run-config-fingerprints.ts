import { GENERATED_RUNTIME_ENVIRONMENT_KEYS } from "../vendor/paperclip-runner/index.js";
import { createHash } from "node:crypto";
import type { RuntimeSecretManifestEntry } from "./secrets.js";

export const EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION = 1;
export const EFFECTIVE_RUN_CONFIG_FINGERPRINT_ALGORITHM = "sha256";
export const EFFECTIVE_RUN_CONFIG_FINGERPRINT_CATEGORIES = ["session", "workspace", "lease"] as const;

export type EffectiveRunConfigFingerprintCategory =
  (typeof EFFECTIVE_RUN_CONFIG_FINGERPRINT_CATEGORIES)[number];

export type EffectiveRunConfigChangedCategory = EffectiveRunConfigFingerprintCategory;

export type EffectiveRunConfigCanonicalValue =
  | null
  | boolean
  | number
  | string
  | EffectiveRunConfigCanonicalValue[]
  | { [key: string]: EffectiveRunConfigCanonicalValue };

export interface EffectiveRunConfigSecretVersionMetadata {
  configPath: string;
  envKey: string | null;
  secretId: string;
  bindingId?: string | null;
  version: number | string;
  provider?: string | null;
  providerVersionRef?: string | null;
  outcome?: "success" | "failure" | null;
}

export type EffectiveRunConfigSecretManifestEntry =
  | RuntimeSecretManifestEntry
  | EffectiveRunConfigSecretVersionMetadata;

export interface EffectiveRunConfigFingerprintInput {
  session?: unknown;
  workspace?: unknown;
  lease?: unknown;
  secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[];
  // Fork: EL-76 (a rotated or added env secret keeps a kept Pi conversation). Off by default, so the primary fingerprint
  // is byte-identical to upstream's for the same inputs; only the second, saved-beside fingerprint sets it.
  // Fork: EL-76: the second, Pi-only value keeps each secret binding's identity and drops only its resolved version.
  /** Also produce the secret-version-independent value. */
  secretIndependent?: boolean;
  /** The saved binding identities. When set, a secret-backed environment key that none of them names is an addition and is left out; every other binding counts. */
  secretIndependentAllowedBindings?: readonly string[];
}

export interface EffectiveRunConfigFingerprint {
  version: typeof EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION;
  category: EffectiveRunConfigFingerprintCategory;
  algorithm: typeof EFFECTIVE_RUN_CONFIG_FINGERPRINT_ALGORITHM;
  fingerprint: string;
  canonicalJson: string;
}

export interface EffectiveRunConfigFingerprints {
  version: typeof EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION;
  categories: readonly EffectiveRunConfigFingerprintCategory[];
  sessionFingerprint: EffectiveRunConfigFingerprint;
  workspaceFingerprint: EffectiveRunConfigFingerprint;
  leaseFingerprint: EffectiveRunConfigFingerprint;
}

export interface EffectiveRunConfigFingerprintDiff {
  version: typeof EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION;
  hasChanges: boolean;
  changedCategories: EffectiveRunConfigChangedCategory[];
  changed: Record<EffectiveRunConfigChangedCategory, boolean>;
}

const OMIT = Symbol("omit-from-effective-run-config-fingerprint");
const REDACTED_VALUE: EffectiveRunConfigCanonicalValue = { type: "redacted", present: true };

const SENSITIVE_CONFIG_KEY_RE =
  /(?:api[_-]?key|access[_-]?token|auth(?:orization)?|bearer|cookie|credential|jwt|password|passwd|private[_-]?key|secret|token)$/i;
const VOLATILE_CONFIG_KEYS = new Set([
  "checkoutRunId",
  "executionRunId",
  "externalRunId",
  "heartbeatRunId",
  "invocationId",
  "leaseId",
  "providerLeaseId",
  "requestId",
  "runId",
  "sessionDisplayId",
  "sessionId",
  "spanId",
  "traceId",
]);
const HOST_NOISE_KEYS = new Set([
  "agentHome",
  "homeDir",
  "hostCwd",
  "localHome",
  "tempDir",
  "tmpDir",
  "userHome",
]);
const SESSION_HOST_PATH_KEYS = new Set([
  "cwd",
  "localPath",
  "remoteCwd",
  "workspaceCwd",
  "workspacePath",
  "workspaceRemoteDir",
  "worktreePath",
]);

type SecretBindingTarget = {
  kind?: string;
  targetType?: string;
  targetId?: string;
  configPath?: string;
  fingerprint?: string;
};

type NormalizedSecretVersionMetadata = EffectiveRunConfigSecretVersionMetadata & {
  binding?: SecretBindingTarget;
  versionSelector?: number | string;
};

type SecretManifestIndex = {
  byConfigPath: Map<string, NormalizedSecretVersionMetadata>;
  byEnvKey: Map<string, NormalizedSecretVersionMetadata>;
};

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return Boolean(value)
    && typeof value === "object"
    && !Array.isArray(value)
    && !(value instanceof Date);
}

function readString(value: unknown) {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function readVersion(value: unknown) {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  return readString(value);
}

function normalizeSecretManifestEntry(
  entry: EffectiveRunConfigSecretManifestEntry,
): NormalizedSecretVersionMetadata | null {
  const record = entry as Record<string, unknown>;
  const secretId = readString(record.secretId);
  const version = readVersion(record.version);
  if (!secretId || version === null) return null;

  const normalized: NormalizedSecretVersionMetadata = {
    configPath: readString(record.configPath) ?? "",
    envKey: readString(record.envKey),
    secretId,
    version,
  };
  const bindingId = readString(record.bindingId);
  const provider = readString(record.provider);
  const providerVersionRef = readString(record.providerVersionRef);
  const outcome = record.outcome === "success" || record.outcome === "failure"
    ? record.outcome
    : null;
  if (bindingId !== null) normalized.bindingId = bindingId;
  if (provider !== null) normalized.provider = provider;
  if (providerVersionRef !== null) normalized.providerVersionRef = providerVersionRef;
  if (outcome !== null) normalized.outcome = outcome;
  const dispatchRevision = isPlainObject(record.dispatchRevision) ? record.dispatchRevision : null;
  const rawBinding = dispatchRevision && isPlainObject(dispatchRevision.binding) ? dispatchRevision.binding : null;
  if (rawBinding) {
    const binding: SecretBindingTarget = {};
    const kind = readString(rawBinding.kind); if (kind !== null) binding.kind = kind;
    const targetType = readString(rawBinding.targetType); if (targetType !== null) binding.targetType = targetType;
    const targetId = readString(rawBinding.targetId); if (targetId !== null) binding.targetId = targetId;
    const configPath = readString(rawBinding.configPath); if (configPath !== null) binding.configPath = configPath;
    // Fork: EL-76: the semantic binding fingerprint is part of the identity, so any edit of the binding itself counts.
    const fingerprint = readString(rawBinding.fingerprint); if (fingerprint !== null) binding.fingerprint = fingerprint;
    if (Object.keys(binding).length > 0) normalized.binding = binding;
  }
  // Fork: EL-76: "latest" and an explicit pin are different bindings, even of one secret.
  const versionSelector = dispatchRevision ? readVersion(dispatchRevision.versionSelector) : null;
  if (versionSelector !== null) normalized.versionSelector = versionSelector;
  return normalized;
}

function buildSecretManifestIndex(
  manifest: readonly EffectiveRunConfigSecretManifestEntry[] | undefined,
): SecretManifestIndex {
  const byConfigPath = new Map<string, NormalizedSecretVersionMetadata>();
  const byEnvKey = new Map<string, NormalizedSecretVersionMetadata>();
  for (const entry of manifest ?? []) {
    const normalized = normalizeSecretManifestEntry(entry);
    if (!normalized) continue;
    if (normalized.configPath) byConfigPath.set(normalized.configPath, normalized);
    if (normalized.envKey) byEnvKey.set(normalized.envKey, normalized);
  }
  return { byConfigPath, byEnvKey };
}

function canonicalSecretMetadata(
  metadata: EffectiveRunConfigSecretVersionMetadata,
): EffectiveRunConfigCanonicalValue {
  return omitNullish({
    type: "secret_ref",
    configPath: metadata.configPath || undefined,
    envKey: metadata.envKey ?? undefined,
    secretId: metadata.secretId,
    bindingId: metadata.bindingId ?? undefined,
    version: metadata.version,
    provider: metadata.provider ?? undefined,
    providerVersionRef: metadata.providerVersionRef ?? undefined,
    outcome: metadata.outcome ?? undefined,
  });
}

// Fork: EL-76: the second (Pi-only) fingerprint keeps each secret binding's
// identity and drops only its resolved version, so a rotation under "latest" or a new
// environment key keeps the conversation while a removed, rebound or repinned binding
// still resets it. An entry that does not say how its version was selected keeps the version.
function canonicalSecretIdentityMetadata(
  metadata: NormalizedSecretVersionMetadata,
): EffectiveRunConfigCanonicalValue {
  if (metadata.versionSelector === undefined) return canonicalSecretMetadata(metadata);
  return omitNullish({
    type: "secret_ref",
    configPath: metadata.configPath || undefined,
    envKey: metadata.envKey ?? undefined,
    secretId: metadata.secretId,
    versionSelector: metadata.versionSelector,
    binding: metadata.binding ? omitNullish({ ...metadata.binding }) : undefined,
    provider: metadata.provider ?? undefined,
    outcome: metadata.outcome ?? undefined,
  });
}

function canonicalSecretRefIdentity(
  value: Record<string, unknown>,
  configPath: string,
): EffectiveRunConfigCanonicalValue {
  return omitNullish({
    type: "secret_ref",
    configPath,
    secretId: readString(value.secretId),
    versionSelector: readVersion(value.version) ?? "latest",
  });
}

function secretIdentityToken(identity: EffectiveRunConfigCanonicalValue) {
  return `sha256:${createHash("sha256").update(stableStringify(identity)).digest("hex")}`;
}

// Fork: EL-76: one identity for each manifest entry. The two maps of SecretManifestIndex hold one entry per key, so a key
// that the agent and its project both bind would lose one of them.
type ScopedSecretIdentity = { envKey: string | null; token: string };

type SecondFingerprintContext = {
  identities: readonly ScopedSecretIdentity[];
  /** Environment keys that no saved identity names in any scope; empty unless a saved session's identities are replayed. */
  addedEnvironmentKeys: ReadonlySet<string>;
};

function scopedSecretIdentities(
  manifest: readonly EffectiveRunConfigSecretManifestEntry[] | undefined,
): ScopedSecretIdentity[] {
  return (manifest ?? []).flatMap((entry) => {
    const metadata = normalizeSecretManifestEntry(entry);
    if (!metadata) return [];
    const envKey = metadata.envKey ?? (metadata.configPath.startsWith("env.") ? metadata.configPath.slice("env.".length) : null);
    return [{ envKey, token: secretIdentityToken(canonicalSecretIdentityMetadata(metadata)) }];
  });
}

function createSecondFingerprintContext(input: {
  secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[];
  secretIndependentAllowedBindings?: readonly string[];
}): SecondFingerprintContext {
  const identities = scopedSecretIdentities(input.secretManifest);
  if (!input.secretIndependentAllowedBindings) return { identities, addedEnvironmentKeys: new Set() };
  const saved = new Set(input.secretIndependentAllowedBindings);
  const savedKeys = new Set(identities.filter(({ token }) => saved.has(token)).map(({ envKey }) => envKey));
  return { identities, addedEnvironmentKeys: new Set(identities.flatMap(({ envKey }) =>
    envKey !== null && !savedKeys.has(envKey) ? [envKey] : [])) };
}

function sortedIdentityTokens(identities: readonly ScopedSecretIdentity[]): string[] {
  return [...new Set(identities.map(({ token }) => token))].sort();
}

// Fork: EL-76: the records of a session that become the Runner's process environment. The first is merged and resolved: it
// holds secret values, which are never hashed. The others hold each scope's own configuration.
const RESOLVED_ENVIRONMENT_PATH = "adapterConfig.env";
const RUNNER_ENVIRONMENT_PATHS = [
  RESOLVED_ENVIRONMENT_PATH,
  "issueOverrides.adapterConfig.env",
  "envBindings.environment.env",
  "envBindings.project.env",
  "envBindings.routine.env",
];

// Fork: EL-76: a new Runner reads its environment at its start, so a key added there keeps the saved conversation. Only that
// is left out: a key some scope already bound, and a secret reference anywhere else, always count.
function canonicalizeSecondEnvBinding(
  key: string,
  rawBinding: unknown,
  path: string,
  second: SecondFingerprintContext,
): EffectiveRunConfigCanonicalValue | typeof OMIT {
  const identities = path === RESOLVED_ENVIRONMENT_PATH
    ? sortedIdentityTokens(second.identities.filter(({ envKey }) => envKey === key)) : [];
  const reference = isSecretRefBinding(rawBinding) || (isPlainObject(rawBinding) && rawBinding.type === "user_secret_ref");
  if ((identities.length > 0 || reference) && second.addedEnvironmentKeys.has(key) && RUNNER_ENVIRONMENT_PATHS.includes(path)) return OMIT;
  if (identities.length > 0) return { type: "secret_env", identities };
  if (isSecretRefBinding(rawBinding)) return canonicalSecretRefIdentity(rawBinding, `${path}.${key}`);
  return omitNullish({
    type: "plain_env",
    present: rawBinding !== undefined && rawBinding !== null,
    valueHash: hashPlainEnvValue(rawBinding),
  });
}

function isSecretRefBinding(value: unknown): value is Record<string, unknown> {
  return isPlainObject(value)
    && value.type === "secret_ref"
    && typeof value.secretId === "string"
    && value.secretId.trim().length > 0;
}

function canonicalSecretRefBinding(
  value: Record<string, unknown>,
  configPath: string,
): EffectiveRunConfigCanonicalValue {
  return omitNullish({
    type: "secret_ref",
    configPath,
    secretId: readString(value.secretId),
    versionSelector: readVersion(value.version) ?? "latest",
    unresolved: true,
  });
}

function omitNullish(record: Record<string, unknown>): EffectiveRunConfigCanonicalValue {
  return Object.fromEntries(
    Object.entries(record).filter(([, value]) => value !== undefined && value !== null),
  ) as EffectiveRunConfigCanonicalValue;
}

function isTimestampNoiseKey(key: string) {
  return /(created|updated|started|finished|completed|cancelled|resolved|used|heartbeat)At$/i.test(key)
    && !/(revision|version)/i.test(key);
}

function shouldOmitObjectKey(
  category: EffectiveRunConfigFingerprintCategory,
  key: string,
) {
  if (VOLATILE_CONFIG_KEYS.has(key)) return true;
  if (HOST_NOISE_KEYS.has(key)) return true;
  if (isTimestampNoiseKey(key)) return true;
  if (category === "session" && SESSION_HOST_PATH_KEYS.has(key)) return true;
  if (category === "lease" && (key === "remoteCwd" || key === "workspaceRemoteDir")) return true;
  return false;
}

function stableStringify(value: EffectiveRunConfigCanonicalValue): string {
  if (Array.isArray(value)) {
    return `[${value.map((entry) => stableStringify(entry)).join(",")}]`;
  }
  if (value && typeof value === "object") {
    const record = value as Record<string, EffectiveRunConfigCanonicalValue>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${stableStringify(record[key] ?? null)}`)
      .join(",")}}`;
  }
  return JSON.stringify(value);
}

function canonicalizePlainEnvValueForHash(value: unknown): EffectiveRunConfigCanonicalValue {
  if (value === undefined || value === null) return null;
  if (Array.isArray(value)) {
    return value.map((entry) => canonicalizePlainEnvValueForHash(entry));
  }
  if (isPlainObject(value)) {
    const out: Record<string, EffectiveRunConfigCanonicalValue> = {};
    for (const key of Object.keys(value).sort()) {
      const next = canonicalizePlainEnvValueForHash(value[key]);
      if (next !== null) out[key] = next;
    }
    return out;
  }
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : null;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  return String(value);
}

function hashPlainEnvValue(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  const canonicalJson = stableStringify(canonicalizePlainEnvValueForHash(value));
  return `sha256:${createHash("sha256").update(canonicalJson).digest("hex")}`;
}

function canonicalizeEnvRecord(
  envValue: unknown,
  context: CanonicalizeContext,
): EffectiveRunConfigCanonicalValue | typeof OMIT {
  if (!isPlainObject(envValue)) return {};
  const canonicalEnv: Record<string, EffectiveRunConfigCanonicalValue> = {};
  for (const key of Object.keys(envValue).sort()) {
    if (GENERATED_RUNTIME_ENVIRONMENT_KEYS.has(key)) continue;
    // Fork: EL-76: the second fingerprint reads each scope's own binding; the primary one below is unchanged.
    if (context.second) {
      const binding = canonicalizeSecondEnvBinding(key, envValue[key], context.path.join("."), context.second);
      if (binding !== OMIT) canonicalEnv[key] = binding;
      continue;
    }
    const manifestEntry = context.secrets.byConfigPath.get(`env.${key}`) ?? context.secrets.byEnvKey.get(key);
    if (manifestEntry) {
      canonicalEnv[key] = canonicalSecretMetadata(manifestEntry);
      continue;
    }
    const rawBinding = envValue[key];
    if (isSecretRefBinding(rawBinding)) {
      canonicalEnv[key] = canonicalSecretRefBinding(rawBinding, `env.${key}`);
      continue;
    }
    canonicalEnv[key] = omitNullish({
      type: "plain_env",
      present: rawBinding !== undefined && rawBinding !== null,
      valueHash: hashPlainEnvValue(rawBinding),
    });
  }
  return Object.keys(canonicalEnv).length > 0 ? canonicalEnv : OMIT;
}

type CanonicalizeContext = {
  category: EffectiveRunConfigFingerprintCategory;
  path: string[];
  secrets: SecretManifestIndex;
  // Fork: EL-76: present only while the second (Pi-only) fingerprint is computed.
  second?: SecondFingerprintContext;
};

function canonicalizeValue(
  value: unknown,
  context: CanonicalizeContext,
): EffectiveRunConfigCanonicalValue | typeof OMIT {
  if (value === undefined || value instanceof Date) return OMIT;
  if (value === null) return null;
  if (Array.isArray(value)) {
    return value.map((entry, index) => {
      const next = canonicalizeValue(entry, { ...context, path: [...context.path, String(index)] });
      return next === OMIT ? null : next;
    });
  }
  if (isSecretRefBinding(value)) {
    // Fork: EL-76: a reference outside the environment, such as an API-only access grant, is never left out as an addition.
    if (context.second) return canonicalSecretRefIdentity(value, context.path.join("."));
    return canonicalSecretRefBinding(value, context.path.join("."));
  }
  if (isPlainObject(value)) {
    const canonicalObject: Record<string, EffectiveRunConfigCanonicalValue> = {};
    for (const key of Object.keys(value).sort()) {
      // Fork: EL-76: this category holds resolved versions; the second fingerprint compares the set of scoped identities instead.
      if (context.second && key === "secrets" && context.path.length === 0) {
        const { identities, addedEnvironmentKeys } = context.second;
        canonicalObject[key] = sortedIdentityTokens(identities.filter(({ envKey }) => envKey === null || !addedEnvironmentKeys.has(envKey)));
        continue;
      }
      if (key === "env") {
        const env = canonicalizeEnvRecord(value[key], { ...context, path: [...context.path, key] });
        if (env !== OMIT) canonicalObject[key] = env;
        continue;
      }
      if (shouldOmitObjectKey(context.category, key)) continue;
      // Fork: EL-76: a reference holds no secret, so the second fingerprint compares it even under a sensitive name (access.REPORTING_TOKEN).
      if (SENSITIVE_CONFIG_KEY_RE.test(key) && !(context.second && isSecretRefBinding(value[key]))) {
        canonicalObject[key] = REDACTED_VALUE;
        continue;
      }
      const next = canonicalizeValue(value[key], { ...context, path: [...context.path, key] });
      if (next !== OMIT) canonicalObject[key] = next;
    }
    return Object.keys(canonicalObject).length > 0 ? canonicalObject : {};
  }
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : null;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  return null;
}

export function canonicalizeEffectiveRunConfigCategory(input: {
  category: EffectiveRunConfigFingerprintCategory;
  value: unknown;
  secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[];
  secretIndependent?: boolean;
  secretIndependentAllowedBindings?: readonly string[];
}): EffectiveRunConfigCanonicalValue {
  const canonical = canonicalizeValue(input.value ?? {}, {
    category: input.category,
    path: [],
    secrets: buildSecretManifestIndex(input.secretManifest),
    // Fork: EL-76: only the second fingerprint sets this.
    second: input.secretIndependent ? createSecondFingerprintContext(input) : undefined,
  });
  return canonical === OMIT ? {} : canonical;
}

// Fork: EL-76: the identities a session saves beside its second fingerprint, every scope's included.
export function collectSecretBindingIdentityTokens(
  secretManifest: readonly EffectiveRunConfigSecretManifestEntry[] | undefined,
): string[] {
  return sortedIdentityTokens(scopedSecretIdentities(secretManifest));
}

function createCategoryFingerprint(input: {
  category: EffectiveRunConfigFingerprintCategory;
  value: unknown;
  secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[];
  secretIndependent?: boolean;
  secretIndependentAllowedBindings?: readonly string[];
}): EffectiveRunConfigFingerprint {
  const canonicalValue = canonicalizeEffectiveRunConfigCategory(input);
  const canonicalJson = stableStringify({
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION,
    category: input.category,
    value: canonicalValue,
  });
  const digest = createHash("sha256").update(canonicalJson).digest("hex");
  return {
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION,
    category: input.category,
    algorithm: EFFECTIVE_RUN_CONFIG_FINGERPRINT_ALGORITHM,
    fingerprint: `v${EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION}:sha256:${digest}`,
    canonicalJson,
  };
}

function createCategoryFingerprintFromCanonicalValue(input: {
  category: EffectiveRunConfigFingerprintCategory;
  value: EffectiveRunConfigCanonicalValue;
}): EffectiveRunConfigFingerprint {
  const canonicalJson = stableStringify({
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION,
    category: input.category,
    value: input.value,
  });
  const digest = createHash("sha256").update(canonicalJson).digest("hex");
  return {
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION,
    category: input.category,
    algorithm: EFFECTIVE_RUN_CONFIG_FINGERPRINT_ALGORITHM,
    fingerprint: `v${EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION}:sha256:${digest}`,
    canonicalJson,
  };
}

function canonicalRecord(value: EffectiveRunConfigCanonicalValue) {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, EffectiveRunConfigCanonicalValue>
    : {};
}

export function createEffectiveRunConfigSubcategoryFingerprints<T extends string>(input: {
  category: EffectiveRunConfigFingerprintCategory;
  value: Record<T, unknown>;
  subcategories: readonly T[];
  secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[];
  secretIndependent?: boolean;
}): Record<T, string> {
  const canonicalValue = canonicalizeEffectiveRunConfigCategory({
    category: input.category,
    value: input.value,
    secretManifest: input.secretManifest,
    secretIndependent: input.secretIndependent,
  });
  const record = canonicalRecord(canonicalValue);
  return Object.fromEntries(
    input.subcategories.map((subcategory) => {
      const value = Object.prototype.hasOwnProperty.call(record, subcategory)
        ? { [subcategory]: record[subcategory] ?? null }
        : {};
      return [
        subcategory,
        createCategoryFingerprintFromCanonicalValue({
          category: input.category,
          value,
        }).fingerprint,
      ];
    }),
  ) as Record<T, string>;
}

export function createEffectiveRunConfigFingerprints(
  input: EffectiveRunConfigFingerprintInput,
): EffectiveRunConfigFingerprints {
  return {
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION,
    categories: EFFECTIVE_RUN_CONFIG_FINGERPRINT_CATEGORIES,
    sessionFingerprint: createCategoryFingerprint({
      category: "session",
      value: input.session,
      secretManifest: input.secretManifest,
      secretIndependent: input.secretIndependent,
      secretIndependentAllowedBindings: input.secretIndependentAllowedBindings,
    }),
    workspaceFingerprint: createCategoryFingerprint({
      category: "workspace",
      value: input.workspace,
      secretManifest: input.secretManifest,
      secretIndependent: input.secretIndependent,
      secretIndependentAllowedBindings: input.secretIndependentAllowedBindings,
    }),
    leaseFingerprint: createCategoryFingerprint({
      category: "lease",
      value: input.lease,
      secretManifest: input.secretManifest,
      secretIndependent: input.secretIndependent,
      secretIndependentAllowedBindings: input.secretIndependentAllowedBindings,
    }),
  };
}

function fingerprintForCategory(
  fingerprints: EffectiveRunConfigFingerprints,
  category: EffectiveRunConfigFingerprintCategory,
) {
  switch (category) {
    case "session":
      return fingerprints.sessionFingerprint.fingerprint;
    case "workspace":
      return fingerprints.workspaceFingerprint.fingerprint;
    case "lease":
      return fingerprints.leaseFingerprint.fingerprint;
  }
}

export function diffEffectiveRunConfigFingerprints(
  previous: EffectiveRunConfigFingerprints,
  next: EffectiveRunConfigFingerprints,
): EffectiveRunConfigFingerprintDiff {
  const changed = Object.fromEntries(
    EFFECTIVE_RUN_CONFIG_FINGERPRINT_CATEGORIES.map((category) => [
      category,
      fingerprintForCategory(previous, category) !== fingerprintForCategory(next, category),
    ]),
  ) as Record<EffectiveRunConfigChangedCategory, boolean>;
  const changedCategories = EFFECTIVE_RUN_CONFIG_FINGERPRINT_CATEGORIES.filter((category) => changed[category]);
  return {
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION,
    hasChanges: changedCategories.length > 0,
    changedCategories,
    changed,
  };
}
