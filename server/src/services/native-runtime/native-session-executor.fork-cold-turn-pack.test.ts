import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { chmod, copyFile, cp, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, posix } from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, type EmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { nativeSha256 } from "./canonical.js";
import { createRunnerdBackend, scopedRunnerdStateRoot, sha256DirectoryTree } from "./native-session-executor.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { canonicalProviderPackJson, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";

// Fork-only. The environment's pack map moved a Pi environment to
// a new pack B, but a CONTINUING Pi conversation in a reused workspace kept running the old pack A's
// proxy from the box's save-mounted /opt pack and never staged B. Nothing in this file is mocked:
// the real executor prepares real Pi packs on disk through a simulated sandbox that runs the real
// commands the executor sends (the build-metadata probe of the fake runnerd binary is the one answer
// the sandbox gives itself: it reports the image's /opt pack A, as runnerd does on a box).
const exec = promisify(execFile);
const sha = (value: string | Buffer) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const IMAGE_PACK_ROOT = "/opt/paperclip-runner/provider-pack";

async function writePiPack(root: string, revision: string) {
  const files: Record<string, string> = {
    "node_modules/node/bin/node": `#!/bin/sh\nexec '${process.execPath}' "$@"\n`,
    "pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
    "dist/cli/pi-rpc-command.sh": `#!/bin/sh\n# pi proxy build ${revision}\n`,
    "pi/runtime/package.json": JSON.stringify({ name: "pi", version: "0.70.2" }),
    "pi/resources/AGENTS.md": "resources\n",
  };
  for (const [path, content] of Object.entries(files)) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), content);
  }
  await chmod(join(root, "node_modules/node/bin/node"), 0o755);
  await chmod(join(root, "dist/cli/pi-rpc-command.sh"), 0o755);
  const artifact = (path: string) => ({ path, sha256: sha(files[path]!) });
  const payload = {
    pins: { nodeMinimum: "24.11.0" },
    target: { platform: process.platform, architecture: process.arch },
    compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc ?? 1 },
    contractDigest: "sha256:" + "e".repeat(64),
    runnerSourceRevision: revision.repeat(40),
    distDigest: sha256DirectoryTree(join(root, "dist")),
    pi_rpc: { version: "0.70.2",
      runtime: { path: "pi/runtime", sha256: sha256DirectoryTree(join(root, "pi/runtime")) },
      resources: { path: "pi/resources", sha256: sha256DirectoryTree(join(root, "pi/resources")) } },
    artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml"),
      piProxy: artifact("dist/cli/pi-rpc-command.sh") },
  };
  const manifest = { schema: "paperclip-runner/remote-provider-pack/v1", digest: sha(canonicalProviderPackJson(payload)), payload };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify(manifest));
  return manifest;
}

/** A sandbox whose remote paths are this host's paths: every command the executor sends really runs. */
function simulatedSandbox(home: string, workspace: string, imagePack: unknown) {
  const commands: string[] = [];
  const uploads: string[] = [];
  const runner: CommandManagedRuntimeRunner = {
    execute: async request => {
      const args = request.args ?? [];
      commands.push([request.command, ...args.map(arg => arg.length > 160 ? `${arg.slice(0, 160)}…` : arg)].join(" "));
      if (args[0] === "--build-metadata") {
        return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stderr: "", stdout: JSON.stringify({
          schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd",
          packageName: "@paperclipai/paperclip-runner", binaryContractVersion: 2,
          durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
          providerPacks: [
            { root: posix.join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack"),
              manifest: existsSync(join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack/provider-pack.json"))
                ? JSON.parse(readFileSync(join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack/provider-pack.json"), "utf8")) : null,
              immutable: false },
            { root: IMAGE_PACK_ROOT, manifest: imagePack, immutable: true },
          ] }) };
      }
      try {
        const result = await exec(request.command, args, { cwd: request.cwd ?? workspace,
          env: { ...process.env, HOME: home }, maxBuffer: 1 << 24, timeout: 30_000 });
        return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stdout: result.stdout, stderr: result.stderr };
      } catch (error) {
        const failed = error as Error & { code?: number; stdout?: string; stderr?: string };
        return { exitCode: typeof failed.code === "number" ? failed.code : 127, signal: null, pid: null, startedAt: null, timedOut: false,
          stdout: failed.stdout ?? "", stderr: failed.stderr ?? String(error) };
      }
    },
    syncIn: async operations => {
      const results = [];
      for (const operation of operations) {
        for (const file of operation.files) {
          if (!file.targetPath.startsWith(`${workspace}/`)) throw new Error(`upload escapes the workspace: ${file.targetPath}`);
          uploads.push(file.targetPath);
          await mkdir(dirname(file.targetPath), { recursive: true });
          if (file.kind === "directory" && file.sourcePath) await cp(file.sourcePath, file.targetPath, { recursive: true });
          else if (file.sourcePath) await copyFile(file.sourcePath, file.targetPath);
          else if ("content" in file && file.content !== undefined) await writeFile(file.targetPath, file.content as never);
          else throw new Error(`unexpected transfer ${JSON.stringify(file)}`);
          if (typeof file.mode === "number") await chmod(file.targetPath, file.mode);
        }
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: 0 });
      }
      return { operations: results };
    },
    syncOut: async () => ({ operations: [] }),
  } as CommandManagedRuntimeRunner;
  return { runner, commands, uploads };
}

function piExecution(workspace: string, sessionId: string) {
  const runId = randomUUID();
  return {
    schema: "paperclip.native-execution-input.v1",
    provider: { kind: "pi_rpc", model: null },
    binding: { companyId: randomUUID(), runId, issueId: randomUUID(), agentId: randomUUID(), executionWorkspaceId: randomUUID() },
    task: { identifier: "PAP-PI", title: "Continue", description: null, prompt: "Continue.", workMode: "standard" },
    workspace: { cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: sessionId, driverKind: "pi_rpc", protocolVersion: 1,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Continue.", criteria: [{ id: "objective", requirement: "Done." }] } },
    interactionResponses: [],
    credentialBindings: [],
  } as unknown as NativeExecutionInputV1;
}

/** Real rows for the turn's company, agent, issue, running heartbeat run and its finalization coordinator. */
async function seedRun(current: NativeExecutionInputV1, runnerInstanceId: string, priorRunId: string | null) {
  const { companyId, agentId, issueId, runId } = current.binding;
  await db.insert(companies).values({ id: companyId, name: "Pi pack map", issuePrefix: `PM${Math.random().toString(36).slice(2, 6).toUpperCase()}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", adapterType: "paperclip_runner", status: "running" });
  await db.insert(issues).values({ id: issueId, companyId, title: "Continue the Pi conversation", status: "in_progress",
    priority: "medium", assigneeAgentId: agentId });
  if (priorRunId) {
    // The conversation's earlier turn finished; its Runner suspended (runner-state.json) in this workspace.
    const prior = { ...current, binding: { ...current.binding, runId: priorRunId } };
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId, runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: current.session.normalizedSessionId, runnerInstanceId, status: "succeeded",
      createdAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 30_000),
      runnerProfileJson: { nativeExecutionInput: prior, sessionCheckpoint: { backendKind: "harness", driverKind: "pi_rpc",
        sessionId: current.session.normalizedSessionId,
        identity: { companyId, agentId, issueId, runId: priorRunId, sessionId: current.session.normalizedSessionId } } } });
  }
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, runtimeMode: "native", nativeIssueId: issueId,
    nativeSessionId: current.session.normalizedSessionId, runnerInstanceId, status: "running",
    runnerProfileJson: { nativeExecutionInput: current } });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
}

let root: string;
let previousHome: string | undefined;
let temporary: EmbeddedPostgresTestDatabase | undefined;
let db: ReturnType<typeof createDb>;
let runtimeApi: Server | undefined;
beforeAll(async () => {
  root = await mkdtemp(join(tmpdir(), "paperclip-pi-cold-turn-pack-"));
  previousHome = process.env.PAPERCLIP_HOME;
  process.env.PAPERCLIP_HOME = join(root, "paperclip-home");
  // The controller's own runtime API listener (Runner callbacks resolve their URL from it).
  runtimeApi = createServer((_request, response) => { response.statusCode = 404; response.end(); });
  await new Promise<void>(resolveListen => runtimeApi!.listen(0, "127.0.0.1", resolveListen));
  registerLocalRuntimeApiServer(runtimeApi);
  temporary = await startEmbeddedPostgresTestDatabase("paperclip-pi-cold-turn-pack-");
  db = createDb(temporary.connectionString, { maxConnections: 4 });
}, 60_000);
afterAll(async () => {
  await db?.$client.end({ timeout: 1 });
  await temporary?.cleanup();
  await new Promise(resolveClose => runtimeApi ? runtimeApi.close(resolveClose) : resolveClose(undefined));
  if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = previousHome;
  await rm(root, { recursive: true, force: true });
});

type Scenario = "continuing conversation" | "new conversation" | "continuing conversation, map unchanged";

async function runTurn(scenario: Scenario) {
  const sandbox = await mkdtemp(join(root, "box-"));
  const home = join(sandbox, "home"), workspace = join(sandbox, "workspace");
  await mkdir(home, { recursive: true });
  await mkdir(workspace, { recursive: true });
  // The box's save-mounted image pack is A (11fe39cc on the boxes); the map row now names B (E6b).
  const packA = await writePiPack(join(sandbox, "pack-a"), "a");
  const packB = await writePiPack(join(sandbox, "pack-b"), "b");
  const mapped = scenario === "continuing conversation, map unchanged" ? packA : packB;
  const mappedRoot = mapped === packA ? join(sandbox, "pack-a") : join(sandbox, "pack-b");
  const daemon = Buffer.alloc(64);
  daemon.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]);
  daemon.writeUInt16LE(process.arch === "arm64" ? 183 : 62, 18);
  const runnerBinary = join(sandbox, "linux-paperclip-runnerd");
  await writeFile(runnerBinary, daemon);
  const current = piExecution(workspace, randomUUID());
  const runnerInstanceId = randomUUID(), environmentLeaseId = randomUUID();
  const priorRunId = scenario === "new conversation" ? null : randomUUID();
  if (priorRunId) {
    // The conversation's earlier turn (before the map change) ran in this workspace and admitted A from /opt.
    const identity = { runId: priorRunId, normalizedSessionId: current.session.normalizedSessionId!,
      runnerInstanceId, environmentLeaseId, turnId: `turn_${randomUUID()}`, itemId: `item_${randomUUID()}` };
    const stateDirectory = scopedRunnerdStateRoot(current);
    await mkdir(join(stateDirectory, "control-plane"), { recursive: true, mode: 0o700 });
    await writeFile(join(stateDirectory, "control-plane", "control-plane-state.json"),
      JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1", identity }));
    await mkdir(join(stateDirectory, "runner"), { recursive: true, mode: 0o700 });
    await writeFile(join(stateDirectory, "runner", "runner-state.json"),
      JSON.stringify({ schema: "paperclip.runner.durable.state.v1", ...identity, lifecycle: "suspended" }));
    resolveRemoteProviderPackAuthority({
      stateDirectory,
      binding: { companyId: current.binding.companyId, agentId: current.binding.agentId,
        workspaceId: current.binding.executionWorkspaceId, sessionId: identity.normalizedSessionId,
        runnerInstanceId, environmentLeaseId, remoteCwd: workspace, providerDigest: nativeSha256(current.provider) },
      reattach: false, current: () => packA as unknown as ProviderPackIdentity, runnerArtifact: () => ({ version: "0.0.0", digest: sha(daemon) }),
    }).verified();
  }
  await seedRun(current, runnerInstanceId, priorRunId);
  const { runner, commands, uploads } = simulatedSandbox(home, workspace, packA);
  const logs: string[] = [];
  await createRunnerdBackend({
    db, execution: current, runnerInstanceId,
    runnerIngressAuthorized: true, runnerRemoteBinaryPath: runnerBinary, runnerRemoteProviderPackPath: mappedRoot,
    onLog: async (_stream, chunk) => { logs.push(chunk); },
    runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: workspace,
      environmentId: "environment", leaseId: environmentLeaseId, providerKey: "daytona",
      effectiveCapabilities: { runnerWebSocketIngress: true }, runner } as never,
  });
  const stagedRoot = posix.join(workspace, ".paperclip-runtime/paperclip-runner/provider-pack");
  const staged = existsSync(join(stagedRoot, "provider-pack.json"))
    ? JSON.parse(readFileSync(join(stagedRoot, "provider-pack.json"), "utf8")).digest as string : null;
  // The pack the executor verified last for this turn: the pi_rpc proxy runs from that root.
  const verified = commands.map(command => command.split(" ")).filter(([command, flag]) => flag === "-e"
    && command!.endsWith("/node_modules/node/bin/node")).map(([command]) => command!.replace(/\/node_modules\/node\/bin\/node$/, ""));
  if (process.env.PACK_TEST_TRACE) await writeFile(`${process.env.PACK_TEST_TRACE}.${scenario.replaceAll(/\W+/g, "-")}.txt`,
    [...commands.map(command => `execute: ${command}`), ...uploads.map(upload => `syncIn: ${upload}`), ...logs.map(log => `log: ${log.trimEnd()}`)].join("\n"));
  return { packA, packB, staged, stagedRoot, uploads, verified, logs, commands };
}

describe("a pack-map change reaching a Pi conversation in a reused workspace", () => {
  it("continuing conversation: the next cold turn stages and runs the newly mapped pack, not the saved /opt pack", async () => {
    const turn = await runTurn("continuing conversation");
    // RED on served e8dceac2 / fix-line 82cab179: nothing staged (the saved /opt pack A was accepted).
    expect({ staged: turn.staged, uploadedPack: turn.uploads.includes(turn.stagedRoot) })
      .toEqual({ staged: turn.packB.digest, uploadedPack: true });
    // The Pi proxy is <active pack root>/dist/cli/pi-rpc-command.sh: the root last verified is the staged B copy.
    expect(turn.verified.at(-1)).toBe(turn.stagedRoot);
    expect(readFileSync(join(turn.stagedRoot, "dist/cli/pi-rpc-command.sh"), "utf8")).toContain("pi proxy build b");
    expect(turn.logs.join("")).toContain("the environment's selected provider pack replaces this conversation's saved pack");
  }, 60_000);

  it("control, new conversation in the same kind of reused workspace: stages the mapped pack (served code already does)", async () => {
    const turn = await runTurn("new conversation");
    expect({ staged: turn.staged, uploadedPack: turn.uploads.includes(turn.stagedRoot) })
      .toEqual({ staged: turn.packB.digest, uploadedPack: true });
    expect(turn.logs.join("")).not.toContain("replaces this conversation's saved pack");
  }, 60_000);

  it("control, continuing conversation with the map unchanged: keeps its saved /opt pack and uploads nothing", async () => {
    const turn = await runTurn("continuing conversation, map unchanged");
    expect({ staged: turn.staged, uploadedPack: turn.uploads.includes(turn.stagedRoot) }).toEqual({ staged: null, uploadedPack: false });
    expect(turn.logs.join("")).not.toContain("replaces this conversation's saved pack");
  }, 60_000);
});
