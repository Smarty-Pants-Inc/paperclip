import { posix } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { assertHostProcessAllowed } from "@paperclipai/adapter-utils/host-process-policy";
import { createSshCommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/ssh";
import type { Db } from "@paperclipai/db";
import { runAgyAccountCommand } from "../vendor/paperclip-runner/index.js";
import type { AiConnectionMetadata } from "@paperclipai/shared";
import { resolveAgySignIn, type AgySignIn } from "./agy-sign-in.js";
import { parseRemoteExecutableCandidate } from "./native-runtime/codex-model-fallback.js";
import { providerPackPathForEnvironment } from "./native-runtime/provider-pack-path.js";
import { useVerifiedPreinstalledRemoteProviderPack } from "./native-runtime/remote-provider-pack.js";
import { verifyRemoteProviderPack } from "./native-runtime/remote-provider-pack-verification.js";
import { normalizeSha256Hex, SSH_PROVIDER_PACK_CACHE_DISCOVER_SCRIPT } from "./native-runtime/ssh-artifact-cache.js";

/** Only the selected execution host can observe this sign-in. Never fall back
 * to a local account when the assigned SSH environment is unavailable. */
export async function readAgyUsage(db: Db, companyId: string, metadata: AiConnectionMetadata): Promise<string> {
  const seat = resolveAgySignIn(companyId, metadata, metadata.agyAgentId);
  const { agyOsUser, agyHome, agyEnvironmentId, agyPath } = seat;
  if (agyEnvironmentId === null) {
    await assertHostProcessAllowed();
    return runAgyAccountCommand(agyOsUser, agyHome, "usage", AbortSignal.timeout(15_000), agyPath);
  }

  const { runner, command, root } = await prepareAgySsh(db, companyId, seat);
  const result = await runner.execute({
    command,
    args: [posix.join(root, "dist/cli/agy-usage.js"), agyOsUser, agyHome, ...(agyPath ? [agyPath] : [])],
  });
  if (result.exitCode !== 0 || result.timedOut) throw new Error("Remote agy usage failed");
  return result.stdout;
}

export async function agySshEnvironment(db: Db, companyId: string, agyEnvironmentId: string, agyOsUser: string) {
  const { environmentService } = await import("./environments.js");
  const environments = environmentService(db);
  const environment = await environments.getById(agyEnvironmentId);
  const owners = await environments.listBoundCompanyIds(agyEnvironmentId);
  if (!environment || environment.status !== "active" || environment.driver !== "ssh"
    || (owners.length && !owners.includes(companyId)) || environment.config.username !== agyOsUser) return null;
  return environment;
}

export async function prepareAgySsh(db: Db, companyId: string, { agyEnvironmentId, agyOsUser }: AgySignIn) {
  const deadline = Date.now() + 15_000;
  if (!agyEnvironmentId) throw new Error("An SSH assignment is required");
  const environment = await agySshEnvironment(db, companyId, agyEnvironmentId, agyOsUser);
  if (!environment) throw new Error("Unavailable agy environment");
  const { resolveEnvironmentDriverConfigForRuntime } = await import("./environment-config.js");
  const target = await resolveEnvironmentDriverConfigForRuntime(db, companyId, environment);
  if (target.driver !== "ssh" || target.config.username !== agyOsUser) throw new Error("Unexpected agy target");
  const spec = { ...target.config, remoteCwd: "/" };
  const ssh = createSshCommandManagedRuntimeRunner({ spec, maxBufferBytes: 256 * 1024 });
  const runner: CommandManagedRuntimeRunner = {
    async execute(input) {
      const timeoutMs = deadline - Date.now();
      if (timeoutMs <= 0) throw new Error("agy usage deadline exceeded");
      return ssh.execute({ ...input, timeoutMs });
    },
  };

  // Reuse native SSH discovery and verification, but never install, replace or
  // link a pack in a task workspace for an on-demand account read.
  const { resolveRemoteProviderPackSource } = await import("./native-runtime/native-session-executor.js");
  const { manifest } = resolveRemoteProviderPackSource(providerPackPathForEnvironment(agyEnvironmentId));
  const digest = normalizeSha256Hex(manifest.digest);
  if (!digest) throw new Error("Invalid provider pack digest");
  const discovery = await runner.execute({ command: "sh", args: ["-c", SSH_PROVIDER_PACK_CACHE_DISCOVER_SCRIPT, "agy-usage", digest] });
  if (discovery.exitCode !== 0 || discovery.timedOut) throw new Error("Provider pack discovery failed");
  let root: string | undefined;
  await useVerifiedPreinstalledRemoteProviderPack({
    candidates: discovery.stdout.split(/\r?\n/).map(parseRemoteExecutableCandidate).filter((path): path is string => path !== null),
    async verifyAndLink(packRoot) {
      await verifyRemoteProviderPack({ runner, cwd: "/", packRoot, manifest, provider: { kind: "acpx", agent: "antigravity" } });
      root = packRoot;
    },
  });
  if (!root) throw new Error("No matching Antigravity provider pack on SSH target");
  return { runner, spec, root, command: posix.join(root, manifest.payload.artifacts.nodeCommand.path) };
}
