// Fork suite. A run on a reused sandbox fails because the previous run's warm Runner there could not be retired.
// Workspace recovery then holds that sandbox: it reopens it, proves that the ended run's Runner and everything it
// started are gone (stopping them), saves the files and stops the sandbox again. The ended run's connection to its
// Runner outlives the run. When the proof stops that Runner, the connection must not launch it again: a Runner
// launched after the proof outlives the stop, alive in a sandbox the system has released.
// Real processes: the real Runner (runnerd) launched by the real launch script into a sandbox directory, its real
// connection held by the warm session, real PostgreSQL, and the proof workspace recovery runs. Only the provider
// behind the Runner is a fixture.
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync, readdirSync } from "node:fs";
import { chmod, cp, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import https from "node:https";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { setTimeout as sleep } from "node:timers/promises";
import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { createRunnerTestTlsTunnel } from "../../__tests__/helpers/docker-command-runner.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary,
  PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { prepareSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "./off-loop-file-work.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { sandboxRunnerLineageEnded } from "./sandbox-runner-port-holders.js";

const hash = (value: string) => createHash("sha256").update(value).digest("hex");
/** The provider pack manifest's schema version, as the Runner reads it. */
const PROVIDER_PACK_SCHEMA_VERSION = 1;

// The Runner speaks the app-server protocol to the Pi facade. Only that external process is a fixture.
async function installProvider(pack: string, workspace: string, history: string) {
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml";
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"),
    `#!/bin/sh\nset -eu\nmkdir -p '${dirname(history)}'\nprintf '%s\\n' '{"turn":1}' > '${history}'\n` +
    `exec '${fakeCodexAppServer}' --state-file '${workspace}/provider.json' --terminal-result-file '${workspace}/result.json' --durable-turn-ids\n`, { mode: 0o755 });
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const distDigest = await sha256DirectoryTreeStreamed(join(pack, "dist"), path => new Error(path));
  const dist = { path: "dist", sha256: distDigest };
  const payload = { target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { runtime: dist, resources: dist }, distDigest,
    artifacts: { nodeCommand: await artifact(nodePath), productionLock: await artifact(lock) } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: `paperclip-runner/remote-provider-pack/v${PROVIDER_PACK_SCHEMA_VERSION}`,
    payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` }));
}

async function ingress(root: string) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const probe = createServer();
  await new Promise<void>((resolve, reject) => probe.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = probe.address();
  if (!address || typeof address === "string") throw new Error("No runner port");
  const tunnel = await createRunnerTestTlsTunnel({ key, cert, port: address.port });
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const previous = getCACertificates("default"), agent = https.globalAgent;
  const ca = [...previous, await readFile(cert, "utf8")];
  setDefaultCACertificates(ca);
  https.globalAgent = new https.Agent({ ca });
  return { runnerPort: address.port, url: `wss://127.0.0.1:${tunnel.port}`, async close() {
    https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(previous);
    await tunnel.close();
  } };
}

const statOf = (pid: number) => {
  try {
    const text = readFileSync(`/proc/${pid}/stat`, "utf8");
    const fields = text.slice(text.lastIndexOf(") ") + 2).split(" ");
    return { state: fields[0]!, ppid: Number(fields[1]) };
  } catch { return null; }
};
const alive = (pid: number) => { const stat = statOf(pid); return stat !== null && stat.state !== "Z" && stat.state !== "X"; };
/** Every live process whose command line carries this Runner instance id, as runnerd's does. */
function runnersOf(runnerInstanceId: string) {
  const found: number[] = [];
  for (const name of readdirSync("/proc")) {
    if (!/^[1-9][0-9]*$/.test(name)) continue;
    let argv: string[];
    try { argv = readFileSync(`/proc/${name}/cmdline`, "utf8").split("\0"); } catch { continue; }
    if ((argv[0] ?? "").split("/").pop() === "paperclip-runnerd" && argv.includes("--runner-id") && argv.includes(runnerInstanceId)
      && alive(Number(name))) found.push(Number(name));
  }
  return found;
}

/**
 * The sandbox's command runner: each command runs in the sandbox directory, on this machine. The launch script's
 * listen port is moved to a free loopback port, as each sandbox has its own. Each launch is recorded with its time.
 */
function sandbox(runnerPort: number, launches: number[]): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      for (const file of files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.mode) await chmod(file.targetPath, file.mode);
      }
      results.push({ operationId, filesTransferred: files.length, bytesTransferred: 0 });
    }
    return { operations: results };
  };
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    const startedAt = new Date().toISOString();
    if (args[2] === "paperclip-runner-launch") {
      launches.push(Date.now());
      args = args.map((value, i) => args[i - 1] === "--listen-port" ? String(runnerPort) : value);
    }
    const child = spawn(command, args, { cwd, env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs ?? 30_000);
    try {
      return await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null }));
      });
    } finally { clearTimeout(timer); }
  } };
}

describeEmbeddedPostgres("an ended run's connection while workspace recovery holds its sandbox (fork)", () => {
  const environment = nativeRestartFixture();
  realProcessIt("does not launch again the Runner that recovery's proof stopped, so none is alive when the sandbox is stopped", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    const pack = join(runtime, "provider-pack");
    const remoteState = join(runtime, "sessions", hash(native.normalizedSessionId), "runner");
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    await installProvider(pack, workspace, join(remoteState, "pi-sessions", hash(native.normalizedSessionId), "session.jsonl"));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.insert(environments).values({ id: environmentId, name: `Box ${runId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "test-container", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
    const tunnel = await ingress(workspace);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const launches: number[] = [];
    const logs: string[] = [];
    const runner = sandbox(tunnel.runnerPort, launches);
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container",
      environmentId, leaseId, remoteCwd, runner, effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
        nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false, independentControlCommands: true,
        incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    try {
      // The run ends, and its warm session keeps its Runner and its connection to it.
      expect(await executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId: native.runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onLog: async (_stream, line) => { logs.push(line); } })).toMatchObject({ exitCode: 0, timedOut: false });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const [runnerPid] = runnersOf(native.runnerInstanceId);
      expect(runnerPid, "the warm Runner is alive in the sandbox").toBeTypeOf("number");
      expect(launches).toHaveLength(1);

      // Workspace recovery holds the sandbox, as it does from its stop intent through its own stop: the lease's
      // stop-only claim, in flight under recovery's attempt.
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
      const stopping = await prepareSandboxStopAndRetain(db, lease!);
      expect(stopping).not.toBeNull();
      const attemptId = randomUUID();
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
        pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000,
      })}::jsonb` }).where(eq(environmentLeases.id, leaseId));

      // The proof recovery runs on the reopened sandbox: the ended run's Runner is stopped by its exact identity
      // and its recorded lineage reaped.
      expect(await sandboxRunnerLineageEnded({ db, companyId, runner: reaping(runner), runtimeRoot: runtime })).toBe(true);
      const provenAt = Date.now();
      expect(alive(runnerPid!), "the proof stopped the Runner").toBe(false);

      // The connection sees its Runner gone. It either launches it again or is refused; wait for one of the two.
      await waitForCondition("the connection's answer to its gone Runner",
        () => launches.some(at => at >= provenAt) || logs.some(line => line.includes("The Runner was not relaunched")), 30_000);
      // Then recovery saves the files and stops the sandbox. Nothing may be running in it.
      expect(launches.filter(at => at >= provenAt), "no Runner launched after the proof").toEqual([]);
      expect(runnersOf(native.runnerInstanceId), "no Runner alive in the sandbox recovery stops").toEqual([]);
      expect(logs.filter(line => line.includes("The Runner was not relaunched"))[0]).toContain("sandbox_held_for_cleanup");
    } finally {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      for (const pid of runnersOf(native.runnerInstanceId)) {
        try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
      }
      await tunnel.close();
      vi.unstubAllEnvs();
      // Unseal the fixture's own runtime-context directories for the fixture cleanup.
      for (const item of await readdir(workspace, { recursive: true, withFileTypes: true })) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
      }
    }
  }, 120_000);
});

/**
 * The sandbox here is a directory on the machine running the suites, so runnerd's reap reads the machine's whole
 * process table. The launch detaches the Runner's stderr trimmer (a double fork) as an orphan that exits within
 * 15 s of its Runner; until then the reap refuses it as an orphan it cannot attribute (`unattributed_orphan`), as it
 * must. A real sandbox's init adopts it instead. So a reap refused only for orphans that are not Runners waits up to
 * 20 s for them to exit and runs again, at most four times. A refusal naming a Runner is returned as it is.
 */
function reaping(runner: CommandManagedRuntimeRunner): CommandManagedRuntimeRunner {
  return { ...runner, execute: async input => {
    for (let attempt = 1; ; attempt++) {
      const result = await runner.execute(input);
      if (input.args?.[2] !== "paperclip-runner-lineage-reap" || attempt === 4) return result;
      let report: { reason?: unknown; remaining?: unknown };
      try { report = JSON.parse(result.stdout.trim().split("\n").pop() ?? ""); } catch { return result; }
      const remaining = Array.isArray(report.remaining) ? report.remaining.filter((pid): pid is number => typeof pid === "number") : [];
      const isRunner = (pid: number) => {
        try { return (readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0")[0] ?? "").endsWith("paperclip-runnerd"); } catch { return false; }
      };
      if (report.reason !== "unattributed_orphan" || !remaining.length || remaining.some(isRunner)) return result;
      for (const until = Date.now() + 20_000; remaining.some(alive) && Date.now() < until;) await sleep(100);
    }
  } };
}
