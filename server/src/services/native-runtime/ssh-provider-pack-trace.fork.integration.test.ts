// Fork-only Never-OK guard: SSH provider-pack maintenance never touches a Runner session's trace. A real
// paperclip-runnerd, launched over a real sshd by a real controller, runs a turn in an SSH workspace that already holds
// the provider pack and writes its session trace there. Every way the workspace pack is then removed or
// replaced runs on that same workspace, and the trace must stay byte for byte.
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { lstat, mkdir, readdir, readFile, readlink, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { buildSshEnvLabFixtureConfig, shellQuote, startSshEnvLabFixture, stopSshEnvLabFixture } from "@paperclipai/adapter-utils/ssh";
import { environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart-fixture.js";
import { recoveryPostgresSupport } from "../../__tests__/helpers/recovery-postgres.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { prepareRemoteProviderPackOnTarget, resolveRemoteProviderPackSource, type executePaperclipNativeSession } from "./native-session-executor.js";
import { createNativeSshCommandRunner } from "./native-ssh-command-runner.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { writeSyntheticPack } from "./ssh-provider-pack.test-fixture.js";

const target = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/runner/target");
const binaries = ["release", "debug"].map(mode => join(target, mode)).find(dir =>
  existsSync(join(dir, "paperclip-runnerd")) && existsSync(join(dir, "fake-codex-app-server")));
const sshd = "/usr/sbin/sshd";
const runtimePath = `${dirname(process.execPath)}:/usr/local/bin:/usr/bin:/bin`;
const PACK_BYTES = 1024 * 1024;

async function startHost(root: string) {
  // SSH sets HOME from passwd. Keep the runner cache and the preinstalled pack inside this test.
  const home = join(root, "ssh-home");
  await mkdir(home);
  const settings = shellQuote(`SetEnv=HOME=${home} PATH=${runtimePath}`);
  await writeFile(join(root, "sshd"), `#!/bin/sh\nexec ${sshd} -o PermitUserRC=no -o ${settings} "$@"\n`, { mode: 0o700 });
  const path = process.env.PATH;
  try {
    process.env.PATH = `${root}:${path}`;
    return { state: await startSshEnvLabFixture({ statePath: join(root, "lab", "state.json") }), home };
  } finally { process.env.PATH = path; }
}

async function runInNewController(connectionString: string, home: string,
  options: Omit<Parameters<typeof executePaperclipNativeSession>[0], "db">) {
  const worker = fork(resolve(import.meta.dirname, "../../__tests__/helpers/native-ssh-checkpoint.fork.test-worker.ts"), [], {
    cwd: resolve(import.meta.dirname, "../../.."), execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
    env: { PATH: runtimePath, HOME: home, PAPERCLIP_HOME: home, PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT: process.env.PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT },
    timeout: 120_000,
  });
  const exited = once(worker, "exit");
  let result: unknown;
  worker.once("message", message => { result = message; });
  worker.send({ connectionString, options });
  expect(await exited).toEqual([0, null]);
  return result;
}

/** Every entry under the sessions directory: its mode, and a file's size and digest or a link's target. */
async function traceSnapshot(root: string, relative = "", out: Record<string, string> = {}) {
  const path = relative ? join(root, relative) : root;
  const info = await lstat(path);
  const mode = (info.mode & 0o7777).toString(8);
  if (info.isSymbolicLink()) out[relative] = `link ${await readlink(path)}`;
  else if (info.isDirectory()) {
    out[relative] = `dir ${mode}`;
    for (const name of await readdir(path)) await traceSnapshot(root, relative ? `${relative}/${name}` : name, out);
  } else out[relative] = `file ${mode} ${info.size} ${createHash("sha256").update(await readFile(path)).digest("hex")}`;
  return out;
}

// The native CI lane builds both release binaries before running this file.
describe.skipIf(!recoveryPostgresSupport.supported || process.platform !== "linux" || !existsSync(sshd) || !binaries)("SSH provider-pack maintenance and Runner traces", () => {
  const environment = nativeRestartFixture();
  it("keeps a real run's trace byte for byte while the workspace pack is replaced, reinstalled from the cache and relinked", async () => {
    const { temporary, companyId, agentId, runtimeRoot, paperclipHome } = environment.current;
    const { db, issueId, runId, native, preparedProfile } = await environment.seedRun("SSH-PACK-TRACE");
    // The isolated home fixture reclaims the read-only pack trees after sshd stops.
    const { state: host, home } = await startHost(paperclipHome);
    try {
      const config = await buildSshEnvLabFixtureConfig(host);
      const remoteCwd = host.workspaceDir;
      const packRoot = join(remoteCwd, ".paperclip-runtime/paperclip-runner/provider-pack");
      const sessions = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions");
      const packs = join(paperclipHome, "packs");
      await writeSyntheticPack(join(packs, "old"), "b", PACK_BYTES);
      await writeSyntheticPack(join(packs, "new"), "d", PACK_BYTES);
      const oldPack = resolveRemoteProviderPackSource(join(packs, "old"));
      const newPack = resolveRemoteProviderPackSource(join(packs, "new"));
      const packRunner = createNativeSshCommandRunner({ spec: { ...config, remoteCwd }, defaultCwd: remoteCwd });
      const preparePack = (selected: typeof oldPack) => prepareRemoteProviderPackOnTarget({
        target: { kind: "remote", transport: "ssh", remoteCwd, spec: { ...config, remoteCwd } } as never,
        runner: packRunner, configuredProviderPackRoot: selected.configuredRoot, manifest: selected.manifest,
      });

      // An earlier task left its pack in this workspace and in the host cache.
      expect(await preparePack(oldPack)).toMatchObject({ source: "uploaded", root: packRoot });

      // A real turn: the controller launches paperclip-runnerd over SSH, and the Runner writes the session trace.
      const environmentId = randomUUID();
      const { username, port, remoteWorkspacePath } = config;
      const providerLeaseId = `ssh://${username}@${config.host}:${port}${remoteWorkspacePath}`;
      const binding = { host: config.host, port, username, remoteWorkspacePath, providerLeaseId };
      await db.insert(environments).values({ id: environmentId, name: "SSH pack trace", driver: "ssh" });
      const leaseId = randomUUID();
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
        provider: "ssh", providerLeaseId, leasePolicy: "ephemeral", metadata: { ...binding, driver: "ssh", remoteCwd } });
      const codex = join(runtimeRoot, "fixture-codex");
      await writeFile(codex, `#!/bin/sh
if [ "$1" = --version ]; then echo 'codex-cli 0.999.0'; exit 0; fi
exec ${shellQuote(join(binaries!, "fake-codex-app-server"))} --state-file-in-codex-home --durable-turn-ids "$@"
`, { mode: 0o700 });
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      const issue = { id: issueId, identifier: task!.identifier!, title: task!.title, description: null, workMode: "standard" as const };
      const { row: bound, contract } = await ensureNativeCompletionContract({ db, companyId, issue, actorId: agentId });
      const runtimeContext = nativeRuntimeContextFixture();
      runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Complete the task.\n") }]);
      runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
      const execution = buildNativeExecutionInput({ companyId, agentId, issue, runId, normalizedSessionId: native.normalizedSessionId,
        runtimeContext, taskPrompt: "Complete the turn.", workspace: { id: randomUUID(), cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
        completionContract: { id: bound.id, sha256: bound.canonicalSha256, schemaVersion: bound.schemaVersion, contract } });
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
      expect(await runInNewController(temporary.connectionString, paperclipHome, {
        useRunnerd: true, runnerIngressAuthorized: true, runnerRemoteBinaryPath: join(binaries!, "paperclip-runnerd"),
        runnerRemoteCodexPath: codex, runnerEnvironment: { PATH: runtimePath }, execution, runnerInstanceId: native.runnerInstanceId,
        runnerExecutionTarget: { kind: "remote", transport: "ssh", environmentId, leaseId, sshLeaseBinding: binding,
          remoteCwd, spec: { ...config, remoteCwd, useHostAuth: false } },
      })).toEqual({ exitCode: 0, cleanup: null });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });

      const session = createHash("sha256").update(native.normalizedSessionId).digest("hex");
      const trace = await traceSnapshot(sessions);
      const state = `${session}/filesystem/codex-home/fake-codex-state.json`;
      expect(trace[state]).toMatch(/^file /);
      expect(JSON.parse(await readFile(join(sessions, state), "utf8"))).toMatchObject({ nextTurn: 1 });

      // 1. A newer pack: the stale-pack delete restores directory write permission, then removes the old pack.
      expect(await preparePack(newPack)).toMatchObject({ source: "uploaded", root: packRoot });
      expect(await traceSnapshot(sessions)).toEqual(trace);
      // 2. Back to the cached old pack: the cache install script removes the workspace pack and hard-links the entry.
      expect(await preparePack(oldPack)).toMatchObject({ source: "preinstalled", root: packRoot });
      expect((await lstat(packRoot)).isSymbolicLink()).toBe(false);
      expect(await traceSnapshot(sessions)).toEqual(trace);
      // 3. A matching preinstalled pack: the executor removes the workspace pack and links the preinstalled one.
      const preinstalled = join(home, ".local/share/paperclip-runner/provider-pack");
      await writeSyntheticPack(preinstalled, "e", PACK_BYTES);
      expect(await preparePack(resolveRemoteProviderPackSource(preinstalled))).toMatchObject({ source: "preinstalled", root: packRoot });
      expect((await lstat(packRoot)).isSymbolicLink()).toBe(true);
      expect(await traceSnapshot(sessions)).toEqual(trace);
    } finally { await stopSshEnvLabFixture(host); }
  }, 300_000);
});
