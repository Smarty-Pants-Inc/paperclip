import { createHash } from "node:crypto";

export function canonicalProviderPackJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalProviderPackJson).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.entries(value).sort(([a], [b]) => a.localeCompare(b))
    .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalProviderPackJson(entry)}`).join(",")}}`;
  return JSON.stringify(value) ?? "null";
}

export type ProviderPackIdentity = {
  schema: string;
  digest: string;
  payload: {
    compatibility?: { opencode: number; acpx: number; pi_rpc?: number };
    pi_rpc?: {
      version: string;
      runtime: { path: string; sha256: string };
      resources: { path: string; sha256: string };
      chatModels?: Partial<Record<"openai" | "anthropic", Record<string, readonly string[]>>>;
    };
    contractDigest?: string;
    acpxProfileDigests?: Record<string, string>;
    providers?: Record<string, unknown>;
    candidateProviders?: Record<string, unknown>;
    pins: { opencode: string; [key: string]: string | null };
    target: { platform: string; architecture: string };
    runnerSourceRevision: string;
    runnerInputsDigest?: string;
    artifacts: { nodeCommand: { path: string; sha256: string }; opencodeCommand: { path: string; sha256: string }; [key: string]: { path: string; sha256: string } };
  };
};

const PROVIDER_PACK_DIGEST = /^sha256:[a-f0-9]{64}$/;
const PROVIDER_PACK_ARTIFACTS = [
  "grokLauncher", "nodeCommand", "productionLock", "opencodeCommand",
  "opencodeExecutable", "opencodeProxy", "piProxy", "piExecutable", "acpxSidecar",
] as const;
const PROVIDER_PACK_PACKAGES = [
  "acpx", "@agentclientprotocol/claude-agent-acp", "@agentclientprotocol/codex-acp", "opencode-ai",
] as const;
const KNOWN_PROVIDER_PACK_CHECKS = new Set<string>([
  "installation_unprotected", "installation_root", "manifest_missing", "schema",
  "manifest_digest", "target", "exact_identity", "expected_compatibility_missing",
  "compatibility_revision", "expected_contract_digest_missing", "contract_digest_missing",
  "contract_digest", "opencode_pin_missing", "opencode_proxy", "acpx_profile",
  "opencode_version", "installed_manifest_invalid",
  "pack_verifier_failed", "pack_verifier_unavailable",
  "opencode_verifier_failed", "opencode_verifier_unavailable",
  "manifest_unreadable", "manifest_invalid", "manifest_mismatch:runnerSourceRevision",
  "dist_digest", "candidate_digest", "node_version", "link_failed", "verification_failed",
  ...PROVIDER_PACK_ARTIFACTS.map(name => `artifact:${name}`),
  ...PROVIDER_PACK_ARTIFACTS.filter(name => name !== "piProxy" && name !== "piExecutable")
    .map(name => `artifact_digest:${name}`),
  ...PROVIDER_PACK_PACKAGES.map(name => `package_version:${name}`),
]);

/** Only fixed, known check names enter diagnostics; all others are reported as unknown. */
export function normalizeProviderPackCheck(value: unknown): string {
  return typeof value === "string" && KNOWN_PROVIDER_PACK_CHECKS.has(value) ? value : "unknown";
}

export type ProviderPackFailure = {
  check: string;
  installedDigest: string | null;
  expectedDigest: string | null;
};

function packDigest(value: unknown): string | null {
  return typeof value === "string" && PROVIDER_PACK_DIGEST.test(value) ? value : null;
}

export function readProviderPackFailure(error: unknown): ProviderPackFailure | null {
  const value = (error as { providerPackFailure?: unknown } | null)?.providerPackFailure;
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  return {
    check: normalizeProviderPackCheck(record.check),
    installedDigest: packDigest(record.installedDigest),
    expectedDigest: packDigest(record.expectedDigest),
  };
}

export function providerPackIncompatible(
  check: string,
  detail: string,
  identity?: { installedDigest?: unknown; expectedDigest?: unknown },
): Error & { failureCheck: string; providerPackFailure: ProviderPackFailure } {
  const normalizedCheck = normalizeProviderPackCheck(check);
  const providerPackFailure: ProviderPackFailure = {
    check: normalizedCheck,
    installedDigest: packDigest(identity?.installedDigest),
    expectedDigest: packDigest(identity?.expectedDigest),
  };
  const digests = providerPackFailure.installedDigest !== null || providerPackFailure.expectedDigest !== null
    ? `, installedDigest=${providerPackFailure.installedDigest ?? "unavailable"}, expectedDigest=${providerPackFailure.expectedDigest ?? "unavailable"}`
    : "";
  return Object.assign(
    new Error(`runner_remote_provider_artifact_incompatible: ${detail} (check=${normalizedCheck}${digests})`),
    { failureCheck: normalizedCheck, providerPackFailure },
  );
}

export type ProviderPackInstallation = { root: string; manifest: unknown; immutable: boolean };
export type PackProvider = { kind: "opencode" | "pi_rpc" } | { kind: "acpx"; agent: string };
export type ProviderPackProxy = { opencodeProxySha256: string } | { piProxySha256: string };
export type AdmittedProviderPackReceipt = ProviderPackProxy & {
  providerPackDigest: string;
  sourceRevision: string;
};

/** A declared OpenCode artifact is never optional, even on a pack that also serves Pi. */
export function providerPackProxy(payload: ProviderPackIdentity["payload"]): ProviderPackProxy | null {
  const artifacts = payload.artifacts;
  if (!artifacts) return null;
  const piOnly = !Object.hasOwn(artifacts, "opencodeProxy") && payload.pi_rpc && piRpcOnlyPackPayload(payload);
  const hash = (piOnly ? artifacts.piProxy : artifacts.opencodeProxy)?.sha256;
  if (typeof hash !== "string" || !/^sha256:[a-f0-9]{64}$/.test(hash)) return null;
  return piOnly ? { piProxySha256: hash } : { opencodeProxySha256: hash };
}

const KNOWN_NATIVE_ASSET_PROVIDERS = ["cursor", "copilot", "pi", "kimi", "antigravity"] as const;
const BUILTIN_NON_ASSET_ACPX_PROVIDERS = ["claude", "codex", "grok"] as const;
const SAFE_PROVIDER_ASSET_NAME = /^[a-z0-9-]+$/;

/** Narrows a native execution provider to a PackProvider when applicable. */
export function toPackProvider(
  provider: { kind: string; agent?: string } | undefined,
): PackProvider | undefined {
  if (!provider) return undefined;
  if (provider.kind === "opencode") return { kind: "opencode" };
  if (provider.kind === "pi_rpc") return { kind: "pi_rpc" };
  if (provider.kind === "acpx" && typeof provider.agent === "string" && provider.agent.length > 0) {
    return { kind: "acpx", agent: provider.agent };
  }
  return undefined;
}

/**
 * Returns the provider-asset subdirectory names needed for `provider`, or `null`
 * when no safe filter applies (stage/verify every declared asset tree).
 */
export function requiredProviderAssetNames(
  provider?: PackProvider,
  manifest?: Pick<ProviderPackIdentity, "payload">,
): string[] | null {
  if (!provider) return null;
  // Smarty seam (pi_rpc pack): no per-provider asset filter is defined for our Pi pack, so every declared tree is staged.
  if (provider.kind !== "acpx") return provider.kind === "pi_rpc" ? null : [];
  const agent = provider.agent;
  if (!SAFE_PROVIDER_ASSET_NAME.test(agent)) return null;
  if (manifest) {
    const declared = Object.hasOwn(manifest.payload.providers ?? {}, agent)
      || Object.hasOwn(manifest.payload.candidateProviders ?? {}, agent);
    return declared ? [agent] : [];
  }
  if ((KNOWN_NATIVE_ASSET_PROVIDERS as readonly string[]).includes(agent)) return [agent];
  if ((BUILTIN_NON_ASSET_ACPX_PROVIDERS as readonly string[]).includes(agent)) return [];
  return null;
}

/** True when a pack-relative path belongs to the staged subset for `required`. */
export function isProviderAssetPathIncluded(
  relativePath: string,
  required: readonly string[] | null,
  options?: { assetsOnly?: boolean },
): boolean {
  const isAssetTree = relativePath === "provider-assets" || relativePath.startsWith("provider-assets/");
  if (options?.assetsOnly && !isAssetTree) return false;
  if (required === null) return true;
  if (relativePath === "provider-assets") return required.length > 0;
  if (!relativePath.startsWith("provider-assets/")) return true;
  if (required.length === 0) return false;
  const segment = relativePath.slice("provider-assets/".length).split("/")[0] ?? "";
  return required.includes(segment);
}

/** GNU tar `--exclude` arguments that omit unused `provider-assets/*` trees. */
export function providerAssetExcludeArgs(input: {
  provider?: PackProvider;
  manifest?: Pick<ProviderPackIdentity, "payload">;
  filePaths?: readonly string[];
}): string[] {
  const required = requiredProviderAssetNames(input.provider, input.manifest);
  if (required === null) return [];
  if (required.length === 0) return ["--exclude=./provider-assets", "--exclude=provider-assets"];
  const known = new Set<string>(KNOWN_NATIVE_ASSET_PROVIDERS);
  for (const key of Object.keys(input.manifest?.payload.providers ?? {})) known.add(key);
  for (const key of Object.keys(input.manifest?.payload.candidateProviders ?? {})) known.add(key);
  for (const relativePath of input.filePaths ?? []) {
    if (!relativePath.startsWith("provider-assets/")) continue;
    const segment = relativePath.slice("provider-assets/".length).split("/")[0] ?? "";
    if (segment) known.add(segment);
  }
  return [...known]
    .filter(name => SAFE_PROVIDER_ASSET_NAME.test(name) && !required.includes(name))
    .sort()
    .flatMap(name => [`--exclude=./provider-assets/${name}`, `--exclude=provider-assets/${name}`]);
}

export function compatibleProviderPackInstallation<T extends ProviderPackIdentity>(
  installation: ProviderPackInstallation, expected: T, packRoot: string,
  provider: PackProvider, requireExactIdentity: boolean, requireCurrentOpenCodeProxy: boolean,
  admittedReceipt?: AdmittedProviderPackReceipt,
): T {
  const actual = installation.manifest as T | null;
  const payload = actual?.payload;
  const contract = expected.payload.compatibility?.[provider.kind];
  const pinnedReceipt = requireExactIdentity ? admittedReceipt : undefined;
  const proxy = pinnedReceipt && payload && providerPackProxy(payload);
  const matchesPinnedReceipt = pinnedReceipt !== undefined && proxy
    && actual?.digest === pinnedReceipt.providerPackDigest
    && ("piProxySha256" in proxy
      ? provider.kind === "pi_rpc" && !("opencodeProxySha256" in pinnedReceipt) && proxy.piProxySha256 === pinnedReceipt.piProxySha256
      : !("piProxySha256" in pinnedReceipt) && proxy.opencodeProxySha256 === pinnedReceipt.opencodeProxySha256)
    && payload?.runnerSourceRevision === pinnedReceipt.sourceRevision;
  const failed = !installation.immutable ? "installation_unprotected"
    : installation.root !== packRoot ? "installation_root"
    : !payload ? "manifest_missing"
    : actual.schema !== expected.schema ? "schema"
    : actual.digest !== `sha256:${createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex")}` ? "manifest_digest"
    : canonicalProviderPackJson(payload.target) !== canonicalProviderPackJson(expected.payload.target) ? "target"
    : pinnedReceipt ? (!matchesPinnedReceipt ? "exact_identity" : null)
    : requireExactIdentity ? (actual.digest !== expected.digest ? "exact_identity" : null)
    : !Number.isSafeInteger(contract) || contract! < 1 ? "expected_compatibility_missing"
    : payload.compatibility?.[provider.kind] !== contract ? "compatibility_revision"
    : !/^sha256:[a-f0-9]{64}$/.test(expected.payload.contractDigest ?? "") ? "expected_contract_digest_missing"
    : payload.contractDigest === undefined ? "contract_digest_missing"
    : payload.contractDigest !== expected.payload.contractDigest ? "contract_digest"
    : null;
  const identity = {
    installedDigest: actual?.digest,
    expectedDigest: pinnedReceipt?.providerPackDigest ?? expected.digest,
  };
  const incompatible = (check: string, detail: string) =>
    providerPackIncompatible(check, detail, identity);
  if (failed || !actual || !payload || !piRpcOnlyPackPayload(payload) && typeof payload.pins?.opencode !== "string") {
    throw incompatible(failed ?? "opencode_pin_missing", "installed provider pack interface or installation is incompatible");
  }
  for (const [name, expectedArtifact] of Object.entries(expected.payload.artifacts)) {
    const artifact = payload.artifacts?.[name];
    if (artifact?.path !== expectedArtifact.path || !/^sha256:[a-f0-9]{64}$/.test(artifact.sha256)) {
      throw incompatible(`artifact:${name}`, "installed provider pack artifact identity is invalid");
    }
  }
  if (provider.kind === "opencode" && requireCurrentOpenCodeProxy
    && payload.artifacts.opencodeProxy?.sha256 !== expected.payload.artifacts.opencodeProxy?.sha256) {
    throw incompatible("opencode_proxy", "installed proxy does not match the requested OpenCode diagnostics");
  }
  if (provider.kind === "acpx") {
    const agent = provider.agent;
    const currentProfile = expected.payload.acpxProfileDigests?.[agent];
    const selected = expected.payload.providers?.[agent] ?? expected.payload.candidateProviders?.[agent];
    const installed = payload.providers?.[agent] ?? payload.candidateProviders?.[agent];
    if (pinnedReceipt) {
      const installedProfile = payload.acpxProfileDigests?.[agent];
      if (!/^sha256:[a-f0-9]{64}$/.test(installedProfile ?? "") && !installed) {
        throw incompatible("acpx_profile", "selected ACPX provider profile is incompatible");
      }
    } else if (currentProfile ? payload.acpxProfileDigests?.[agent] !== currentProfile
      : !selected || !installed || ["version", "profileDigest", "closureDigest", "qualification", "path"].some(key =>
          (installed as Record<string, unknown>)[key] !== (selected as Record<string, unknown>)[key])) {
      throw incompatible("acpx_profile", "selected ACPX provider profile is incompatible");
    }
  }
  return structuredClone(actual);
}

/** Smarty seam (pack-declared providers, 11-28): a pack whose compatibility declares only pi_rpc. */
export function piRpcOnlyPackPayload(payload: unknown): boolean {
  const compatibility = payload && typeof payload === "object" ? (payload as { compatibility?: Record<string, unknown> }).compatibility : undefined;
  return !!compatibility && compatibility.pi_rpc !== undefined
    && canonicalProviderPackJson(compatibility) === canonicalProviderPackJson({ pi_rpc: compatibility.pi_rpc });
}
