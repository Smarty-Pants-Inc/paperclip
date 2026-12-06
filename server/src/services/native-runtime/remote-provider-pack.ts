import { constants } from "node:fs";
import { access, stat } from "node:fs/promises";
import { isAbsolute, join, relative, resolve } from "node:path";
import { redactSensitiveText } from "../../redaction.js";
import { nativeRunFailureCheck, type NativeRunTrace } from "./native-run-trace.js";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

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

/** Qualified ACPX releases carry their Linux image manifest and daemon. */
export function shouldUseBundledAcpxImageAssets(input: {
  requiresRemoteProviderPack: boolean;
  configuredProviderPackRoot: string | null;
  provider: NativeExecutionInput["provider"];
}): boolean {
  return input.requiresRemoteProviderPack && !input.configuredProviderPackRoot &&
    input.provider.kind === "acpx" &&
    ["cursor", "copilot", "kimi"].includes(input.provider.agent);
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
 * (paperclip-integration packages/boat/src/command-outcome.ts
 * commandPossiblyRanError), or null for any other failure. The plug-in RPC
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

/** Runs one read-only provider pack command. A Boat result unconfirmed with
 * evidence not_recorded (Boat's own history does not hold it) runs it once
 * more; ran or unknown, or a second unconfirmed result, is thrown as
 * {@link RemoteProviderCommandUnconfirmedError}. Other failures pass unchanged. */
export async function runRemoteProviderRead<T>(execute: () => Promise<T>, label: string): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await execute();
    } catch (error) {
      const evidence = boatCommandUnconfirmedEvidence(error);
      if (evidence === null) throw error;
      if (evidence !== "not_recorded" || attempt >= 2) throw new RemoteProviderCommandUnconfirmedError(label, evidence, error);
    }
  }
}

/** Retry only these read-only probes, never provider work or artifact mutations.
 * Each transport call enforces its own 30s timeout; two attempts is the hard cap.
 * A completed, failing verifier is incompatible. An interrupted probe proves no
 * incompatibility. Exhaustion holds the original run: reattachment does not
 * spend a new provider attempt, so scheduling another attach could loop.
 * A Boat result unconfirmed with evidence not_recorded uses the same second
 * attempt; ran or unknown is not re-sent. Either way, still unconfirmed, it is
 * {@link RemoteProviderCommandUnconfirmedError}.
 */
export async function runRemoteProviderVerification(
  execute: () => Promise<VerificationCommandResult>,
  label: string,
): Promise<VerificationCommandResult> {
  let diagnostic = "command unavailable";
  for (let attempt = 1; attempt <= 2; attempt += 1) {
    if (attempt > 1) await new Promise<void>(resolve => setTimeout(resolve, 1_000));
    let result: VerificationCommandResult;
    try {
      result = await execute();
    } catch (error) {
      if (error instanceof Error && error.name === "AbortError") throw error;
      const evidence = boatCommandUnconfirmedEvidence(error);
      if (evidence !== null && (evidence !== "not_recorded" || attempt >= 2)) {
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
      if (isRemoteProviderCommandUnconfirmed(error)) throw error;
    }
    let rejected = false;
    if (await input.usePreinstalled(check => { if (!rejected) preinstalledCheck = check; rejected = true; })) return "preinstalled" as const;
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
  onRejected?: (check: string) => void;
}): Promise<boolean> {
  for (const candidate of input.candidates) {
    try {
      await input.verifyAndLink(candidate);
      return true;
    } catch (error) {
      if (isRemoteProviderCommandUnconfirmed(error)) throw error;
      input.onRejected?.(nativeRunFailureCheck(error) ?? "verification_failed");
    }
  }
  return false;
}
