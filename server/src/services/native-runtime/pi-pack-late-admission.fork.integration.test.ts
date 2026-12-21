import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { cp, mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import {
  buildSshEnvLabFixtureConfig, createSshCommandManagedRuntimeRunner, getSshEnvLabSupport,
  startSshEnvLabFixture, stopSshEnvLabFixture,
} from "@paperclipai/adapter-utils/ssh";
import { PROVIDER_PACK_COMPATIBILITY } from "@paperclipai/paperclip-runner";
import * as nativeExecutor from "./native-session-executor.js";
import {
  prepareRemoteProviderPackOnTarget, sha256DirectoryTree,
  stagedPiProviderPackRootForManifest, verifyRemoteProviderPackManifest,
} from "./native-session-executor.js";
import { verifyRemoteProviderPack } from "./remote-provider-pack-verification.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";

const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const sshLab = await getSshEnvLabSupport();

async function writePiPack(root: string): Promise<Awaited<ReturnType<typeof verifyRemoteProviderPackManifest>>> {
  const nodeText = `#!/bin/sh\nexec '${process.execPath.replaceAll("'", "'\\''")}' "$@"\n`;
  const lockText = "lockfileVersion: '9.0'\n";
  await mkdir(join(root, "node_modules/node/bin"), { recursive: true });
  await writeFile(join(root, "node_modules/node/bin/node"), nodeText, { mode: 0o755 });
  await writeFile(join(root, "pnpm-lock.yaml"), lockText);
  await mkdir(join(root, "dist/cli"), { recursive: true });
  const proxyText = "#!/bin/sh\nexit 0\n";
  await writeFile(join(root, "dist/cli/pi-rpc-command.sh"), proxyText, { mode: 0o755 });
  const piExecText = "export const fixture = true;\n";
  await mkdir(join(root, "pi-runtime"), { recursive: true });
  await writeFile(join(root, "pi-runtime/cli.js"), piExecText);
  await mkdir(join(root, "pi-resources"), { recursive: true });
  await writeFile(join(root, "pi-resources/resources.json"), `${Math.random()}\n`);
  const payload = {
    compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pins: { nodeMinimum: "24.11.0" },
    target: { platform: process.platform, architecture: process.arch },
    runnerSourceRevision: "a".repeat(40),
    distDigest: sha256DirectoryTree(join(root, "dist")),
    pi_rpc: {
      version: "fixture",
      runtime: { path: "pi-runtime", sha256: sha256DirectoryTree(join(root, "pi-runtime")) },
      resources: { path: "pi-resources", sha256: sha256DirectoryTree(join(root, "pi-resources")) },
    },
    artifacts: {
      nodeCommand: { path: "node_modules/node/bin/node", sha256: sha(nodeText) },
      productionLock: { path: "pnpm-lock.yaml", sha256: sha(lockText) },
      piProxy: { path: "dist/cli/pi-rpc-command.sh", sha256: sha(proxyText) },
      piExecutable: { path: "pi-runtime/cli.js", sha256: sha(piExecText) },
    },
  };
  const manifest = {
    schema: "paperclip-runner/remote-provider-pack/v1",
    digest: sha(canonicalProviderPackJson(payload)),
    payload,
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify(manifest));
  await verifyRemoteProviderPackManifest(root);
  return manifest as never;
}

it.skipIf(!sshLab.supported)("a late admitted Pi manifest verifies inventory on its final fixed root, not the pre-admission workspace root", async () => {
  const root = await mkdtemp(join(tmpdir(), "pi-pack-late-admission-"));
  let sshd: Awaited<ReturnType<typeof startSshEnvLabFixture>> | null = null;
  let stagedRoot: string | null = null;
  try {
    const source = join(root, "source-pack");
    const manifest = await writePiPack(source);
    sshd = await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") });
    const config = await buildSshEnvLabFixtureConfig(sshd);
    const remoteRuntimeRoot = join(await realpath(sshd.workspaceDir), ".paperclip-runtime", "paperclip-runner");
    const remoteCwd = sshd.workspaceDir;
    const runner = createSshCommandManagedRuntimeRunner({ spec: { ...config, remoteCwd }, fileSync: true });
    const target = { kind: "remote", transport: "ssh", environmentId: "env", leaseId: "lease", remoteCwd,
      spec: { ...config, remoteCwd, useHostAuth: false } } as never;
    const finalStagedRoot = stagedPiProviderPackRootForManifest(manifest);
    stagedRoot = finalStagedRoot;
    await rm(finalStagedRoot, { recursive: true, force: true });
    await cp(source, finalStagedRoot, { recursive: true });
    const staged = await prepareRemoteProviderPackOnTarget({
      target, runner, configuredProviderPackRoot: source, manifest, provider: { kind: "pi_rpc" },
      liveLeaseProviderPackDigests: [],
    } as never);
    expect(staged.root).toBe(finalStagedRoot);
    // Persisted runner artifact: adoption yields expectedProviderPackManifest late.
    const resolveLate = (nativeExecutor as unknown as Record<string, unknown>).resolveLateAdmittedPiProviderPackRoot as
      ((input: { remoteRuntimeRoot: string | null; providerKind: string; manifest: typeof manifest }) => string | null) | undefined;
    expect(typeof resolveLate, "late manifest admission must resolve the final fixed root, not keep the workspace root").toBe("function");
    const finalRoot = resolveLate!({ remoteRuntimeRoot, providerKind: "pi_rpc", manifest });
    expect(finalRoot, "late admission must move the staged root off the workspace provider-pack path").toBe(staged.root);
    const oldRoot = join(remoteRuntimeRoot, "provider-pack");
    expect(finalRoot).not.toBe(oldRoot);
    expect(existsSync(oldRoot)).toBe(false);
    const verified = await verifyRemoteProviderPack({
      runner, cwd: remoteCwd, packRoot: finalRoot!, manifest: manifest as never, provider: { kind: "pi_rpc" },
    });
    expect((verified as unknown as { digest: string }).digest).toBe(manifest.digest);
  } finally {
    if (sshd) await stopSshEnvLabFixture(sshd);
    if (stagedRoot) await rm(stagedRoot, { recursive: true, force: true });
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
