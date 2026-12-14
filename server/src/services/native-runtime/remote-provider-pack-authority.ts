import { createHash, randomUUID } from "node:crypto";
import { closeSync, constants, fstatSync, fsyncSync, lstatSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { redactSensitiveText } from "../../redaction.js";
import { canonicalProviderPackJson, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";

import { crashPoint } from "@paperclipai/shared/crash-points";

export type ProviderPackBinding = {
  companyId: string;
  agentId: string;
  workspaceId: string;
  sessionId: string;
  runnerInstanceId: string;
  environmentLeaseId: string;
  remoteCwd: string;
  providerDigest: string;
};
export type RunnerArtifactIdentity = { version: string; digest: string };

const schema = "paperclip.remote-provider-pack-authority.v1";
const filename = "provider-pack-authority.json";
const maximumBytes = 512 * 1024;

function assertManifest(manifest: ProviderPackIdentity): void {
  if (manifest?.schema !== "paperclip-runner/remote-provider-pack/v1" || !manifest.payload
    || manifest.digest !== `sha256:${createHash("sha256").update(canonicalProviderPackJson(manifest.payload)).digest("hex")}`) {
    throw new Error("runner_remote_provider_artifact_incompatible: saved provider pack authority is invalid");
  }
}

function serializeAuthority(binding: ProviderPackBinding, manifest: ProviderPackIdentity, runnerArtifact: RunnerArtifactIdentity) {
  const receipt = JSON.stringify({ schema, binding, manifest, runnerArtifact });
  if (Buffer.byteLength(receipt) > maximumBytes) throw new Error("runner_remote_provider_artifact_incompatible: provider pack authority exceeds its size limit");
  return receipt;
}

export function resolveRemoteProviderPackAuthority<T extends ProviderPackIdentity>(input: {
  stateDirectory: string;
  binding: ProviderPackBinding;
  /** Read-only fallback for a saved provider digest; every other binding field still matches exactly. */
  matchesSavedProviderDigest?: (digest: string) => boolean;
  reattach: boolean;
  retainProviderPack?: boolean;
  current: () => T;
  runnerArtifact: () => RunnerArtifactIdentity;
}): { manifest: T; runnerArtifact: RunnerArtifactIdentity; select: (manifest: T) => void; verified: () => void } {
  const root = lstatSync(input.stateDirectory);
  if (!root.isDirectory() || root.isSymbolicLink()) {
    throw new Error("runner_remote_provider_artifact_incompatible: provider pack authority directory is unsafe");
  }
  const path = join(input.stateDirectory, filename);
  let manifest: T | undefined;
  let runnerArtifact: RunnerArtifactIdentity | undefined;
  if (input.reattach || input.retainProviderPack) {
    let fd: number | undefined;
    try {
      fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
      const stat = fstatSync(fd);
      if (!stat.isFile() || stat.size > maximumBytes) throw new Error("invalid authority file");
      const saved = JSON.parse(readFileSync(fd, "utf8"));
      if (saved.schema !== schema) throw new Error("authority binding mismatch");
      const savedBinding = canonicalProviderPackJson(saved.binding);
      if (savedBinding !== canonicalProviderPackJson(input.binding)) {
        const providerDigest = saved.binding?.providerDigest;
        if (!input.matchesSavedProviderDigest || typeof providerDigest !== "string" ||
          savedBinding !== canonicalProviderPackJson({ ...input.binding, providerDigest }) ||
          !input.matchesSavedProviderDigest(providerDigest)) {
          throw new Error("authority binding mismatch");
        }
      }
      assertManifest(saved.manifest);
      if (typeof saved.runnerArtifact?.version !== "string" || !saved.runnerArtifact.version
        || !/^sha256:[a-f0-9]{64}$/.test(saved.runnerArtifact.digest)) throw new Error("invalid runner artifact identity");
      manifest = saved.manifest as T;
      if (input.reattach) runnerArtifact = saved.runnerArtifact;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
        throw new Error("runner_remote_provider_artifact_incompatible: saved provider pack authority is invalid or does not match this execution", { cause: error });
      }
    } finally {
      if (fd !== undefined) closeSync(fd);
    }
  }
  manifest ??= input.current();
  assertManifest(manifest);
  runnerArtifact ??= input.runnerArtifact();
  const selectedRunner = structuredClone(runnerArtifact);
  let selected = structuredClone(manifest);
  const serialize = (manifest: T) => serializeAuthority(input.binding, manifest, selectedRunner);
  let receipt = serialize(selected);
  return {
    get manifest() { return selected; },
    select: (manifest: T) => {
      if (input.reattach || input.retainProviderPack) throw new Error("runner_remote_provider_artifact_incompatible: cannot replace an attached pack authority");
      assertManifest(manifest);
      const next = structuredClone(manifest);
      receipt = serialize(next);
      selected = next;
    },
    runnerArtifact: selectedRunner,
    verified: () => {
      const temporary = `${path}.${randomUUID()}.tmp`;
      try {
        writeFileSync(temporary, receipt, { flag: "wx", mode: 0o600 });
        renameSync(temporary, path);
      } finally {
        rmSync(temporary, { force: true });
      }
    },
  };
}

export type ProviderPackRelease = { manifest: ProviderPackIdentity; runnerArtifact: RunnerArtifactIdentity };

/** No current-release fallback: a move must first prove the source's saved identity. */
export function readBoundProviderPack(stateDirectory: string, binding: ProviderPackBinding): ProviderPackRelease {
  const unavailable = (): never => { throw new Error("runner_remote_provider_artifact_incompatible: saved pack authority missing"); };
  const { manifest, runnerArtifact } = resolveRemoteProviderPackAuthority({ stateDirectory, binding,
    reattach: true, current: unavailable, runnerArtifact: unavailable });
  return { manifest, runnerArtifact };
}

/** Called only by the fenced owner of a committed, publication-pending move. An
 * ordinary verified() is deliberately not a durable cutover receipt. Replaying
 * after an ambiguous rename must repeat both syncs, even on identical bytes. */
export function publishPendingProviderPack(input: {
  stateDirectory: string; binding: ProviderPackBinding; previous: ProviderPackRelease; target: ProviderPackRelease;
}): void {
  const { stateDirectory, binding, previous, target } = input;
  assertManifest(target.manifest);
  const receipt = serializeAuthority(binding, target.manifest, target.runnerArtifact);
  const same = (a: ProviderPackRelease, b: ProviderPackRelease) => canonicalProviderPackJson(a) === canonicalProviderPackJson(b);
  // Only a missing file can be reconstructed from the committed target. A
  // binding mismatch or an unrelated release is not permission to replace it.
  const saved = resolveRemoteProviderPackAuthority({ stateDirectory, binding, reattach: true,
    current: () => target.manifest, runnerArtifact: () => target.runnerArtifact });
  const found = { manifest: saved.manifest, runnerArtifact: saved.runnerArtifact };
  if (!same(found, previous) && !same(found, target)) {
    throw new Error("runner_remote_provider_artifact_incompatible: move authority changed");
  }
  const path = join(stateDirectory, filename);
  const temporary = `${path}.${randomUUID()}.tmp`;
  const fd = openSync(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
  try {
    try {
      writeFileSync(fd, receipt);
      crashPoint("native.replacement.before_file_sync");
      fsyncSync(fd);
    } finally { closeSync(fd); }
    renameSync(temporary, path);
    crashPoint("native.replacement.after_rename_before_directory_sync");
  } catch (error) {
    rmSync(temporary, { force: true });
    throw error;
  }
  const parent = openSync(stateDirectory, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try { fsyncSync(parent); } finally { closeSync(parent); }
  if (!same(readBoundProviderPack(stateDirectory, binding), target)) {
    throw new Error("runner_remote_provider_artifact_incompatible: move publication readback mismatch");
  }
}

export function providerPackWorkspaceId(workspaceId: string, runId: string, environmentLeaseId: string): string {
  return workspaceId === runId ? environmentLeaseId : workspaceId;
}

export async function recordAdmittedRemoteProviderPack(
  authority: { verified: () => void },
  onWarning: (message: string) => void | Promise<void>,
): Promise<boolean> {
  try {
    authority.verified();
    return true;
  } catch (error) {
    const reason = redactSensitiveText(error instanceof Error ? error.message : String(error)).slice(-1_024);
    try {
      await onWarning(`[paperclip-runner] could not save remote release authority; recovery still requires a verified receipt or current release artifacts: ${reason}\n`);
    } catch {}
    return false;
  }
}
