import { constants } from "node:fs";
import { access, stat } from "node:fs/promises";
import { isAbsolute, join, relative, resolve } from "node:path";
import { redactSensitiveText } from "../../redaction.js";
import type { AdmittedProviderPackReceipt } from "./provider-pack-compatibility.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { nativeRunFailureCheck, type NativeRunTrace } from "./native-run-trace.js";
import { ANTIGRAVITY_DISTRIBUTION_PINS, COPILOT_CLOSURE_SHA256, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

/** Absence keeps stock Pi. An advertised but damaged native installation must fail closed. */
export async function installedNativePiDriverAvailable(): Promise<boolean> {
  const packRoot = process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH?.trim();
  if (!packRoot) return false;
  // Reuse execution's manifest reader: this checks selection identity, not the
  // multi-gigabyte pack contents. Execution still owns full artifact admission.
  const { resolveRemoteProviderPackSource } = await import("./native-session-executor.js");
  const { manifest } = resolveRemoteProviderPackSource(packRoot, "pi_rpc");
  const pi = manifest.payload.pi_rpc;
  if (pi === undefined) return false;
  if (!pi || typeof pi.version !== "string" || !pi.version.trim()) {
    throw new Error("The native Pi driver manifest is invalid.");
  }
  const root = resolve(packRoot);
  for (const artifact of [pi.runtime, pi.resources]) {
    if (!artifact || typeof artifact.path !== "string" || !artifact.path
      || isAbsolute(artifact.path) || !/^sha256:[a-f0-9]{64}$/.test(artifact.sha256)) {
      throw new Error("The native Pi driver artifact identity is invalid.");
    }
    const path = resolve(root, artifact.path);
    const within = relative(root, path);
    if (!within || within.startsWith("..") || isAbsolute(within)) {
      throw new Error("The native Pi driver artifact is outside its provider pack.");
    }
    const info = await stat(path);
    if (!info.isFile() && !info.isDirectory()) throw new Error("The native Pi driver artifact is unavailable.");
  }
  await access(join(root, "dist/cli/pi-rpc-command.sh"), constants.R_OK | constants.X_OK);
  return true;
}

export async function readPinnedPiChatModels(provider: "openai" | "anthropic", environmentId: string) {
  if (!environmentId) return null;
  try {
    const root = providerPackPathForEnvironment(environmentId);
    if (!root || !isAbsolute(root) || root === "/opt/paperclip-runner/provider-pack") return null;
    const { resolveRemoteProviderPackSource } = await import("./native-session-executor.js");
    const models = resolveRemoteProviderPackSource(root, "pi_rpc").manifest.payload.pi_rpc?.chatModels?.[provider];
    if (!models || typeof models !== "object" || Array.isArray(models)) return null;
    const rows = Object.entries(models);
    if (!rows.length || rows.some(([id, levels]) => !id || !Array.isArray(levels) || !levels.length
      || levels.some(level => typeof level !== "string" || !["off", "minimal", "low", "medium", "high", "xhigh", "max"].includes(level)))) return null;
    return new Map(rows);
  } catch { return null; }
}

/** Qualified ACPX releases carry their Linux image manifest and daemon. */
export function shouldUseBundledAcpxImageAssets(input: {
  requiresRemoteProviderPack: boolean;
  configuredProviderPackRoot: string | null;
  provider: NativeExecutionInput["provider"];
}): boolean {
  return input.requiresRemoteProviderPack && !input.configuredProviderPackRoot &&
    input.provider.kind === "acpx" &&
    ["cursor", "copilot", "kimi", "antigravity"].includes(input.provider.agent);
}

/**
 * The patched Antigravity closure (never the vendor closure) this server
 * release admits per platform. It is read from the Runner's generated pins, so
 * re-pinning the closure in antigravity-distributions.json can never leave a
 * stale server copy; a test keeps it equal to the `verified-closure` platforms.
 */
export const ANTIGRAVITY_PATCHED_CLOSURE_SHA256: Readonly<Record<string, string>> = Object.freeze(
  Object.fromEntries(Object.entries(ANTIGRAVITY_DISTRIBUTION_PINS).map(([target, pin]) => [target, pin.closureSha256])),
);

export type ProviderPackEntry = { version: string; profileDigest: string; closureDigest: string };

/**
 * The image pack contract for Antigravity. While the profile is pending the
 * entry lives only under `candidateProviders`; after the flip only under
 * `providers`. It targets Linux x64 and pins this release's profile and the
 * patched closure. Returns null when admitted, else a refusal reason.
 */
export function antigravityProviderPackEntryRefusal(input: {
  inventory: "providers" | "candidateProviders";
  target: { platform: string; architecture: string };
  inBoth: boolean;
  entry: ProviderPackEntry;
  releasePending: boolean;
  profile: { agentServerVersion: string; commandDigest: string };
  patchedClosures?: Readonly<Record<string, string>>;
}): string | null {
  const expectedInventory = input.releasePending ? "candidateProviders" : "providers";
  if (input.inventory !== expectedInventory || input.inBoth) return "Antigravity is listed under the wrong pack inventory";
  if (input.target.platform !== "linux" || input.target.architecture !== "x64") return "Antigravity pack target must be linux-x64";
  const closure = (input.patchedClosures ?? ANTIGRAVITY_PATCHED_CLOSURE_SHA256)["linux-x64"];
  if (!closure || input.entry.closureDigest !== `sha256:${closure}`) return "Antigravity closure is not this release's patched closure";
  if (input.entry.version !== input.profile.agentServerVersion || input.entry.profileDigest !== input.profile.commandDigest) {
    return "Antigravity profile does not match this release";
  }
  return null;
}

type ProviderPackProfile = { agentServerVersion: string; commandDigest: string };

/** The provider identities one server release admits in a remote pack. */
export type RemoteProviderPackRelease = {
  profiles: {
    cursor: ProviderPackProfile;
    copilot: ProviderPackProfile;
    kimi: ProviderPackProfile & { qualificationStatus?: string };
    antigravity: ProviderPackProfile;
  };
  cursorClosures: Readonly<Record<string, { closureSha256: string }>>;
  kimiLinuxX64Closure: string;
  antigravityReleasePending: boolean;
  antigravityPatchedClosures?: Readonly<Record<string, string>>;
};

/** Copilot's pinned closure per platform: the Runner's canonical pins. */
export const COPILOT_PROVIDER_PACK_CLOSURES: Readonly<Record<string, string>> = COPILOT_CLOSURE_SHA256;

/**
 * The complete expectation for one provider entry of a remote pack: which
 * inventory may list it, its qualification, asset path, digests, and the
 * release's profile and closure for the pack target. Returns null when the
 * entry is admitted, else the refusal reason.
 */
export function remoteProviderPackEntryRefusal(input: {
  provider: string;
  inventory: "providers" | "candidateProviders";
  allowedProviders: readonly string[];
  target: { platform: string; architecture: string };
  entry: unknown;
  /** Whether the provider is listed in each inventory of the same pack. */
  listed: { providers: boolean; candidateProviders: boolean };
  release: RemoteProviderPackRelease;
}): string | null {
  const { provider, inventory, target, release } = input;
  const entry = input.entry as Record<string, unknown> | null | undefined;
  const kimiPending = release.profiles.kimi.qualificationStatus === "pending";
  const qualified = ["pi", "cursor"].includes(provider) || inventory === "providers" && (provider === "copilot" || provider === "kimi" && !kimiPending
    || provider === "antigravity" && !release.antigravityReleasePending);
  if (!input.allowedProviders.includes(provider) || !entry || typeof entry !== "object"
    || Object.keys(entry).some(key => !["version", "profileDigest", "closureDigest", "qualification", "path", "sha256"].includes(key))
    || entry.qualification !== (qualified ? "qualified" : "pending") || entry.path !== `provider-assets/${provider}/${target.platform}-${target.architecture}`
    || typeof entry.version !== "string" || !entry.version || entry.version.length > 120
    || !/^sha256:[a-f0-9]{64}$/.test(String(entry.profileDigest))
    || !/^sha256:[a-f0-9]{64}$/.test(String(entry.closureDigest))
    || !/^sha256:[a-f0-9]{64}$/.test(String(entry.sha256))) {
    return "invalid candidate identity";
  }
  const identity = entry as ProviderPackEntry;
  const platform = `${target.platform}-${target.architecture}`;
  const matches = (profile: ProviderPackProfile, closure: string | undefined) => closure !== undefined
    && identity.version === profile.agentServerVersion && identity.profileDigest === profile.commandDigest && identity.closureDigest === `sha256:${closure}`;
  if (provider === "cursor") {
    const closure = Object.hasOwn(release.cursorClosures, platform) ? release.cursorClosures[platform]!.closureSha256 : undefined;
    if (!matches(release.profiles.cursor, closure)) return "Cursor profile or closure does not match this release";
  }
  if (provider === "copilot") {
    const closure = Object.hasOwn(COPILOT_PROVIDER_PACK_CLOSURES, platform) ? COPILOT_PROVIDER_PACK_CLOSURES[platform] : undefined;
    if ((input.listed.providers && input.listed.candidateProviders) || !matches(release.profiles.copilot, closure)) {
      return "Copilot profile or closure does not match this release";
    }
  }
  if (provider === "kimi") {
    if (inventory !== (kimiPending ? "candidateProviders" : "providers") || input.listed[kimiPending ? "providers" : "candidateProviders"]
      || platform !== "linux-x64" || !matches(release.profiles.kimi, release.kimiLinuxX64Closure)) {
      return "Kimi profile or closure does not match this release";
    }
  }
  if (provider === "antigravity") {
    return antigravityProviderPackEntryRefusal({ inventory, target, entry: identity,
      inBoth: input.listed.providers && input.listed.candidateProviders,
      releasePending: release.antigravityReleasePending, profile: release.profiles.antigravity,
      patchedClosures: release.antigravityPatchedClosures });
  }
  return null;
}

/** A run may adopt a same-content pack from another build only when no saved or operator-selected identity binds it. */
export function providerPackProvenanceReuseAllowed(input: {
  retainProviderPack: boolean;
  explicitProviderPackSelection: boolean;
  authoritySelectable: boolean;
}): boolean {
  return !input.retainProviderPack && !input.explicitProviderPackSelection && input.authoritySelectable;
}

type VerificationCommandResult = {
  exitCode: number | null;
  timedOut: boolean;
  signal?: string | null;
  stdout: string;
  stderr: string;
};

export const BOAT_COMMAND_UNCONFIRMED = /^Boat command result_unconfirmed, evidence=(ran|not_recorded|unknown) \(possibly ran\)\.(?: Boat box archived\.)?$/;

/** The Boat add-on's evidence when it could not confirm a command's result
 * (its closed "possibly ran" message), or null for any other failure. The plug-in RPC
 * carries only the message of an environmentExecute error (worker-rpc-host.ts
 * sends no error data for it), so the add-on's closed message is read here.
 * not_recorded: Boat's own command history after the timeout does not hold
 * the command. An unconfirmed result is never proof that saved state is lost. */
export function boatCommandUnconfirmedEvidence(error: unknown): "ran" | "not_recorded" | "unknown" | null {
  const match = error instanceof Error ? BOAT_COMMAND_UNCONFIRMED.exec(error.message) : null;
  return match ? match[1] as "ran" | "not_recorded" | "unknown" : null;
}

/** A read-only provider pack command (verify, discover) whose Boat result the
 * add-on could not confirm. It says nothing about the pack, so pack selection
 * never falls through to linking or uploading (both write) on it. Its message
 * keeps the verification-unavailable code: before the provider starts on a
 * fresh bootstrap it is a same-run bootstrap retry that keeps the conversation
 * (nativeProviderRecoveryEvidence), not an unclassified interruption. */
export class RemoteProviderCommandUnconfirmedError extends Error {
  constructor(label: string, readonly evidence: "ran" | "not_recorded" | "unknown", cause: unknown) {
    super(`runner_remote_provider_verification_unavailable: ${label} unconfirmed (${
      redactSensitiveText(cause instanceof Error ? cause.message : String(cause)).slice(-1_024)})`, { cause });
    this.name = "RemoteProviderCommandUnconfirmedError";
  }
}

export function isRemoteProviderCommandUnconfirmed(error: unknown): error is RemoteProviderCommandUnconfirmedError {
  return error instanceof RemoteProviderCommandUnconfirmedError;
}

/** Runs one read-only provider pack command. The command changes nothing, so
 * a Boat result the add-on could not confirm (any evidence: ran, not_recorded
 * or unknown) runs it once more; a second unconfirmed result is thrown as
 * {@link RemoteProviderCommandUnconfirmedError}. Other failures pass unchanged. */
export async function runRemoteProviderRead<T>(execute: () => Promise<T>, label: string): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await execute();
    } catch (error) {
      const evidence = boatCommandUnconfirmedEvidence(error);
      if (evidence === null) throw error;
      if (attempt >= 2) throw new RemoteProviderCommandUnconfirmedError(label, evidence, error);
    }
  }
}

/** The check of a pack ended itself before its command's time was over, still reading a slow disk. */
export class ProviderPackReadUnfinishedError extends Error {
  constructor(seconds: number) {
    super(`the pack was still being read after ${seconds} s`);
    this.name = "ProviderPackReadUnfinishedError";
  }
}

/** The first Stop that is still to come. A signal that is over already, such as that of the run before, would hide it. */
export function stopToCome(signals: readonly AbortSignal[]): AbortSignal | undefined {
  const live = signals.filter(signal => !signal.aborted);
  return live.length ? AbortSignal.any(live) : undefined;
}

/** The answer, or the reason of a Stop as soon as there is one: a slow read must not hold a Stop. */
export async function untilStopped<T>(answer: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return answer;
  answer.catch(() => undefined);
  signal.throwIfAborted();
  let stop = () => {};
  try {
    return await Promise.race([answer, new Promise<never>((_resolve, reject) => {
      stop = () => reject(signal.reason);
      signal.addEventListener("abort", stop, { once: true });
    })]);
  } finally {
    signal.removeEventListener("abort", stop);
  }
}

/** Retry only these read-only probes, never provider work or artifact mutations.
 * Each transport call enforces its own timeout; two attempts is the hard cap.
 * A completed, failing verifier is incompatible. An interrupted probe proves no
 * incompatibility. Exhaustion holds the original run: reattachment does not
 * spend a new provider attempt, so scheduling another attach could loop.
 * A Boat result the add-on could not confirm uses the same second attempt,
 * whatever its evidence: the probe is read-only. Still unconfirmed, it is
 * {@link RemoteProviderCommandUnconfirmedError}.
 */
export async function runRemoteProviderVerification(
  execute: (attempt: number) => Promise<VerificationCommandResult>,
  label: string,
  signal?: AbortSignal,
): Promise<VerificationCommandResult> {
  let diagnostic = "command unavailable";
  for (let attempt = 1; attempt <= 2; attempt += 1) {
    if (attempt > 1) await new Promise<void>(resolve => setTimeout(resolve, 1_000));
    signal?.throwIfAborted();
    let result: VerificationCommandResult;
    try {
      result = await untilStopped(execute(attempt), signal);
    } catch (error) {
      if (signal?.aborted || error instanceof Error && error.name === "AbortError") throw error;
      const evidence = error instanceof ProviderPackReadUnfinishedError ? "ran" : boatCommandUnconfirmedEvidence(error);
      if (evidence !== null && attempt >= 2) {
        throw new RemoteProviderCommandUnconfirmedError(label, evidence, error);
      }
      diagnostic = redactSensitiveText(error instanceof Error ? error.message : String(error)).slice(-1_024);
      continue;
    }
    diagnostic = `exitCode=${result.exitCode}; timedOut=${result.timedOut}; signal=${result.signal ?? "none"}; ${redactSensitiveText([result.stderr, result.stdout].filter(Boolean).join("\n")).trim().slice(-1_024)}`;
    if (result.timedOut || result.exitCode === null || result.signal) continue;
    if (result.exitCode !== 0) {
      throw new Error(`runner_remote_provider_artifact_incompatible: ${label} failed (${diagnostic})`);
    }
    return result;
  }
  throw new Error(`runner_remote_provider_verification_unavailable: ${label} unavailable after 2 verification attempts (${diagnostic.slice(-1_536)})`);
}

/** Reuse only a pack that passes the same full verification as a new upload. */
export async function prepareVerifiedRemoteProviderPack(input: {
  trace?: NativeRunTrace;
  signal?: AbortSignal;
  verifyStaged: () => Promise<void>;
  usePreinstalled: (onRejected: (check: string) => void) => Promise<boolean>;
  stageAndVerify: () => Promise<void>;
}): Promise<"staged" | "preinstalled" | "uploaded"> {
  const scope = input.trace?.start("provider_pack.select");
  let failed = false;
  let preinstalledCheck = "no_preinstalled_pack";
  const select = async () => {
    try {
      await input.verifyStaged();
      return "staged" as const;
    } catch (error) {
      // Unconfirmed is no verdict on the staged pack: fail the run, write nothing.
      // Neither is a Stop: nothing more is searched or written.
      if (isRemoteProviderCommandUnconfirmed(error) || input.signal?.aborted) throw error;
    }
    let rejected = false;
    if (await input.usePreinstalled(check => { if (!rejected) preinstalledCheck = check; rejected = true; })) return "preinstalled" as const;
    input.signal?.throwIfAborted();
    await input.stageAndVerify();
    return "uploaded" as const;
  };
  try {
    const source = scope ? await input.trace!.run(scope, select) : await select();
    if (scope) input.trace!.annotate(scope, { stateSource: source,
      reason: source === "uploaded" ? "cached_packs_unverified" : "verified_pack_reused",
      ...(source === "uploaded" ? { check: preinstalledCheck } : {}) });
    return source;
  } catch (error) {
    failed = true;
    throw error;
  } finally {
    if (scope) await input.trace!.end(scope, { outcome: failed ? "failed" : "ok" });
  }
}

export async function useVerifiedPreinstalledRemoteProviderPack(input: {
  candidates: readonly string[];
  verifyAndLink: (root: string) => Promise<void>;
  signal?: AbortSignal;
  onRejected?: (check: string) => void;
}): Promise<boolean> {
  for (const candidate of input.candidates) {
    try {
      await input.verifyAndLink(candidate);
      return true;
    } catch (error) {
      if (isRemoteProviderCommandUnconfirmed(error) || input.signal?.aborted) throw error;
      input.onRejected?.(nativeRunFailureCheck(error) ?? "verification_failed");
    }
  }
  return false;
}

const ADMISSION_DIGEST_RE = /^sha256:[a-f0-9]{64}$/;
const ADMISSION_REVISION_RE = /^[a-f0-9]{40}$/;
const ADMISSION_EPOCH_RE = /^[a-f0-9-]{36}$/;
export const PI_PACK_ADMISSION_SCHEMA = "paperclip.native-pi-provider-pack-admission.v1";
export const STOCK_PACK_ADMISSION_SCHEMA = "paperclip.native-provider-pack-admission.v1";
const ADMISSION_RECEIPT_KEYS = new Set([
  "schema", "stage", "authority", "companyId", "agentId", "runId", "sessionId", "runnerInstanceId",
  "runnerEnvironmentLeaseId", "providerPackDigest", "sourceRevision", "inheritedFromRunId",
]);

/**
 * Validates a DB-persisted provider-pack admission receipt and its verified
 * state against the exact execution identity so ephemeral controllers can
 * re-pin an immutable image pack after losing local authority files.
 */
export function verifiedProviderPackAdmissionReceipt(input: {
  receipt: unknown;
  state: unknown;
  companyId: string;
  agentId: string;
  runId: string;
  sessionId: string;
  runnerInstanceId: string;
  environmentLeaseId: string;
}): AdmittedProviderPackReceipt | null {
  if (!input.state || typeof input.state !== "object" || Array.isArray(input.state)) return null;
  const state = input.state as Record<string, unknown>;
  if (Object.keys(state).sort().join(",") !== "admissionEpoch,schema,state"
    || state.schema !== "paperclip.native-provider-pack-admission-state.v1"
    || state.state !== "verified"
    || typeof state.admissionEpoch !== "string" || !ADMISSION_EPOCH_RE.test(state.admissionEpoch)) {
    return null;
  }
  if (!input.receipt || typeof input.receipt !== "object" || Array.isArray(input.receipt)) return null;
  const receipt = input.receipt as Record<string, unknown>;
  const isPi = receipt.schema === PI_PACK_ADMISSION_SCHEMA;
  const proxyKey = isPi ? "piProxySha256" : "opencodeProxySha256";
  const proxy = receipt[proxyKey];
  if (Object.keys(receipt).some(key => key !== proxyKey && !ADMISSION_RECEIPT_KEYS.has(key))
    || (!isPi && receipt.schema !== STOCK_PACK_ADMISSION_SCHEMA)
    || receipt.stage !== "session_admitted"
    || receipt.authority !== "core_verified_selection"
    || receipt.companyId !== input.companyId
    || receipt.agentId !== input.agentId
    || receipt.runId !== input.runId
    || receipt.sessionId !== input.sessionId
    || receipt.runnerInstanceId !== input.runnerInstanceId
    || receipt.runnerEnvironmentLeaseId !== input.environmentLeaseId
    || typeof receipt.providerPackDigest !== "string" || !ADMISSION_DIGEST_RE.test(receipt.providerPackDigest)
    || typeof proxy !== "string" || !ADMISSION_DIGEST_RE.test(proxy)
    || typeof receipt.sourceRevision !== "string" || !ADMISSION_REVISION_RE.test(receipt.sourceRevision)
    || (receipt.inheritedFromRunId !== undefined && (typeof receipt.inheritedFromRunId !== "string" || !receipt.inheritedFromRunId))) {
    return null;
  }
  return {
    providerPackDigest: receipt.providerPackDigest,
    ...(isPi ? { piProxySha256: proxy } : { opencodeProxySha256: proxy }),
    sourceRevision: receipt.sourceRevision,
  };
}

/** True only when pack verification failed because the staged pack's node executable was absent (exitCode=127). */
export function isMissingProviderPackBinaryError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  return error.message.startsWith("runner_remote_provider_artifact_incompatible:")
    && nativeRunFailureCheck(error) === "pack_verifier_failed"
    && error.message.includes("exitCode=127;");
}
