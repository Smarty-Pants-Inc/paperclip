import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmod, cp, mkdir, readFile, readdir, stat, writeFile } from "node:fs/promises";
import https from "node:https";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { createRunnerTestTlsTunnel } from "../../__tests__/helpers/docker-command-runner.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { canonicalNativeRuntimeContextDigest, configuredEnvironmentProjection, defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, oldCheckpointCopies, warmRetirementSaveWait } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "./off-loop-file-work.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Fork: every step of the save of a finished Pi turn, refused by its transport: once, and until the wait ends. And a changed
// setting: a new program with today's values, on the same thread. The real Runner, save and retirement run here. Only the box's transport, the object store and the model are stand-ins.
const store = vi.hoisted(() => ({ storage: null as unknown }));
vi.mock("./native-harness-backup-storage.js", async original => ({
  ...await original<typeof import("./native-harness-backup-storage.js")>(), durableNativeHarnessStorage: () => store.storage,
}));

const hash = (value: string) => createHash("sha256").update(value).digest("hex");

// The Runner speaks the app-server protocol to the Pi facade. Only that external process is a fixture.
async function installProvider(pack: string, workspace: string, history: string) {
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml";
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"),
    `#!/bin/sh\nset -eu\nmkdir -p '${dirname(history)}'\nprintf '%s\\n' '{"turn":1}' >> '${history}'\nchmod 600 '${history}'\n` +
    `printf '%s|%s\\n' "\${DEPLOY_TOKEN-none}" "\${MAIL_TOKEN-none}" >> '${workspace}/started-with'\n` +
    `exec '${fakeCodexAppServer}' --state-file '${workspace}/provider.json' --terminal-result-file '${workspace}/result.json' --durable-turn-ids\n`, { mode: 0o755 });
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const distDigest = await sha256DirectoryTreeStreamed(join(pack, "dist"), path => new Error(path));
  const dist = { path: "dist", sha256: distDigest };
  const payload = { target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { runtime: dist, resources: dist }, distDigest,
    artifacts: { nodeCommand: await artifact(nodePath), productionLock: await artifact(lock) } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` }));
}

async function ingress(root: string, port: number) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const probe = createServer();
  await new Promise<void>((resolve, reject) => probe.once("error", reject).listen(port, "127.0.0.1", resolve));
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

type Step = "the runner's state" | "the runner's state, no answer in time" | "the provider's state" | "the archive" | "the upload";
type Refusal = { step: Step | null; left: number; refused: number };
/** As a sandbox plug-in reports it: an RPC error without a status, in words that say nothing on purpose. */
const pluginRefusal = () => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat signed download failed: the transfer was refused" });

function box(runnerPort: number, refuse: (step: Step) => boolean): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      if (operationId.startsWith("runner-provider-state-") && refuse("the provider's state")) throw pluginRefusal();
      if (operationId.startsWith("runner-checkpoint-dir-") && refuse("the archive")) throw pluginRefusal();
      let bytesTransferred = 0;
      for (const file of files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.mode) await chmod(file.targetPath, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
      }
      results.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: results };
  };
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    const startedAt = new Date().toISOString();
    if (args[1]?.includes("base64 <") && args[1].includes("runner-state.json")) {
      if (refuse("the runner's state")) throw pluginRefusal();
      if (refuse("the runner's state, no answer in time")) return { exitCode: null, signal: null, stdout: "", stderr: "", timedOut: true, startedAt, pid: null };
    }
    // Each sandbox has its own ingress port. Give this local one an unused loopback port.
    if (args[2] === "paperclip-runner-launch") args = args.map((value, i) => args[i - 1] === "--listen-port" ? String(runnerPort) : value);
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

describeEmbeddedPostgres("a kept Pi conversation with the real Runner: a refused save, a changed setting", () => {
  const environment = nativeRestartFixture();
  async function scene() {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
    const { normalizedSessionId } = native;
    const remoteState = join(runtime, "sessions", hash(normalizedSessionId), "runner");
    const environmentId = randomUUID(), providerLeaseId = randomUUID();
    await installProvider(pack, workspace, join(remoteState, "pi-sessions", hash(normalizedSessionId), "session.jsonl"));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: environmentId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.insert(environments).values({ id: environmentId, name: `Box ${runId}`, driver: "sandbox" });
    const fingerprint = nativeToolContractFingerprintForTarget("remote", "pi_rpc");
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: fingerprint } }).where(eq(heartbeatRuns.id, runId));
    const tunnel = await ingress(workspace, 0);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const refusal: Refusal = { step: null, left: 0, refused: 0 };
    const refuse = (at: Step) => at === refusal.step && refusal.left > 0 && (refusal.left--, refusal.refused++, true);
    const objects = { ...createStorageService(createLocalDiskStorageProvider(join(workspace, "objects"))), provider: "s3" as const };
    store.storage = { ...objects, putFile: async (input: Parameters<typeof objects.putFile>[0]) => {
      if (refuse("the upload")) throw Object.assign(new Error("Please reduce your request rate."), { name: "SlowDown", $metadata: { httpStatusCode: 503 } });
      return objects.putFile(input);
    } };
    const runner = box(tunnel.runnerPort, refuse);
    const delays = warmRetirementSaveWait.delaysMs;
    warmRetirementSaveWait.delaysMs = [5, 5, 5];
    const failures: string[] = [];
    type Setting = { digest: string; env?: Record<string, string>; context?: typeof runtimeContext };
    const run = async (turn: typeof execution, runnerInstanceId: string, setting: Setting) => {
      const leaseId = randomUUID();
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: turn.binding.runId, issueId,
        provider: "test-container", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container", environmentId, leaseId, remoteCwd, runner, reusableLeaseConfigured: true,
        effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
          independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
        sandboxLeaseAcquisition: { outcome: turn.binding.runId === runId ? "created" : "resumed", providerLeaseId },
        async getRunnerIngressEndpoint({ path }) {
          const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
            generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
          return endpoint;
        } };
      return executePaperclipNativeSession({ db, execution: turn, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack, runnerEnvironment: { PATH: process.env.PATH!, ...configuredEnvironmentProjection(setting.env ?? {}) },
        otherConfiguredEnvironmentDigest: setting.digest, allowPiSettingsChange: true, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onLog: async (_stream, line) => { failures.push(line.trim()); } });
    };
    const followUp = async (setting: Setting) => {
      const id = randomUUID();
      const [row] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, nativeSessionId: normalizedSessionId }).returning();
      await db.update(issues).set({ executionRunId: id, status: "in_progress" }).where(eq(issues.id, issueId));
      const prepared = await prepareNativeHeartbeatRun({ db, run: row!, issue: { id: issueId, title: issue!.title, description: null, reviewPolicy: null },
        environmentLeaseId: native.environmentLeaseId });
      await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "observed" });
      const previousRun = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId, currentRunId: id, beforeCreatedAt: row!.createdAt });
      const continuation = buildNativeExecutionWithCheckpoint({ normalizedSessionId, previousRun, executionTargetKind: "remote", assignedRemoteRoot: remoteCwd,
        allowPiSettingsChange: true, buildExecution: selected => ({ ...execution, ...(setting.context ? { runtimeContext: setting.context } : {}), binding: { ...execution.binding, runId: id },
          session: { ...execution.session, normalizedSessionId: selected.normalizedSessionId }, task: { ...execution.task, prompt: "Go on." } }) });
      expect(continuation.checkpoint, "the saved conversation is offered").not.toBeNull();
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: continuation.execution,
        nativeToolContractFingerprint: fingerprint, sessionCheckpoint: continuation.checkpoint } }).where(eq(heartbeatRuns.id, id));
      return { id, result: run(continuation.execution as typeof execution, prepared.runnerInstanceId, setting) };
    };
    const states = async (id: string) => (await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, id),
      eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(heartbeatRunEvents.seq)).map(event => event.payload?.state);
    const thread = async () => JSON.parse(await readFile(join(workspace, "provider.json"), "utf8")) as { threadId: string; nextTurn: number };
    const startedWith = async () => (await readFile(join(workspace, "started-with"), "utf8")).trim().split("\n");
    const first = async (setting: Setting) => {
      expect(await run(execution, native.runnerInstanceId, setting)).toMatchObject({ exitCode: 0, timedOut: false });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const saved = await thread();
      expect(saved.nextTurn).toBe(1);
      return saved;
    };
    const end = async () => {
      warmRetirementSaveWait.delaysMs = delays;
      refusal.left = 0;
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" }).catch(() => undefined);
      await tunnel.close();
      store.storage = null;
      vi.unstubAllEnvs();
      // Unseal the fixture's own runtime-context directories for the fixture cleanup.
      for (const item of await readdir(workspace, { recursive: true, withFileTypes: true })) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
      }
    };
    return { db, refusal, failures, sessionFolder: dirname(remoteState), piHome: join("pi-sessions", hash(normalizedSessionId), "pi-home"), runtimeContext, first, followUp, states, thread, startedWith, end };
  }

  const steps: Step[] = ["the runner's state", "the runner's state, no answer in time", "the provider's state", "the archive", "the upload"];
  realProcessIt.each(steps.flatMap(step => [[step, "once"], [step, "until the wait ends"]] as const))("%s refused %s: the next turn is in the same conversation", async (step, times) => {
    const { db, refusal, failures, first, followUp, states, thread, end } = await scene();
    try {
      const saved = await first({ digest: "before" });

      Object.assign(refusal, { step, left: times === "once" ? 1 : 1_000 });
      let next = await followUp({ digest: "after" });
      // Without the Runner's state nothing proves that it is suspended. It is ended, and the turn goes on from what the box holds.
      const waits = !step.startsWith("the runner's state");
      if (times === "until the wait ends" && waits) {
        await expect(next.result).rejects.toThrow("could not be retired");
        expect(refusal.refused, "the first attempt and three repeats").toBeGreaterThanOrEqual(4);
        expect(await states(next.id)).toEqual(["saving_last_turn", "save_not_finished"]);
        await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.id));
        refusal.left = 0;
        next = await followUp({ digest: "after" });
      }
      expect(await next.result, failures.slice(-8).join("\n")).toMatchObject({ exitCode: 0, timedOut: false });
      if (times === "once") {
        expect(refusal.refused).toBe(1);
        // The save repeats a dropped or refused read of its own accord where it can. Where it cannot, the next turn waits.
        expect([[], ["saving_last_turn", "restored"]]).toContainEqual(await states(next.id));
      }
      expect(await thread(), "one thread, one turn more").toMatchObject({ threadId: saved.threadId, nextTurn: 2 });
    } finally { await end(); }
  }, 120_000);

  realProcessIt("copies that earlier saves left in the box: they go once a save stands, not while it is refused", async () => {
    const { db, refusal, failures, sessionFolder, piHome, first, followUp, thread, end } = await scene();
    const { minutes } = oldCheckpointCopies;
    try {
      const saved = await first({ digest: "before" });
      const copy = async (file: string) => {
        const name = `.paperclip-checkpoint-${randomUUID()}`;
        await mkdir(dirname(join(sessionFolder, name, piHome, file)), { recursive: true });
        await writeFile(join(sessionFolder, name, piHome, file), "left\n", { mode: 0o444 });
        await chmod(dirname(join(sessionFolder, name, piHome, file)), 0o555);
        return name;
      };
      const packages = await copy("go/pkg/mod/example.org/module@v1.0.0/module.go"), talk = await copy("agent/sessions/one.jsonl");
      const copies = async () => (await readdir(sessionFolder)).filter(name => name.startsWith(".paperclip-checkpoint-")).sort();
      oldCheckpointCopies.minutes = 0;

      Object.assign(refusal, { step: "the upload", left: 1_000 });
      const refused = await followUp({ digest: "after" });
      await expect(refused.result).rejects.toThrow("could not be retired");
      expect(await copies(), "the save does not stand").toEqual([packages, talk].sort());
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, refused.id));

      refusal.left = 0;
      const next = await followUp({ digest: "after" });
      expect(await next.result, failures.slice(-8).join("\n")).toMatchObject({ exitCode: 0, timedOut: false });
      expect(await copies(), "a line of a conversation stays").toEqual([talk]);
      expect(await thread(), "one thread, one turn more").toMatchObject({ threadId: saved.threadId, nextTurn: 2 });
    } finally { oldCheckpointCopies.minutes = minutes; await end(); }
  }, 120_000);

  type Scene = Awaited<ReturnType<typeof scene>>;
  const withContext = (context: Scene["runtimeContext"]) => ({ ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) });
  type Change = Omit<Parameters<Scene["followUp"]>[0], "digest">;
  realProcessIt.each<[string, (scene: Scene) => Change | Promise<Change>, string]>([
    ["a secret's new version", () => ({ env: { DEPLOY_TOKEN: "value-2" } }), "value-2|none"],
    ["a variable added", () => ({ env: { DEPLOY_TOKEN: "value-1", MAIL_TOKEN: "new" } }), "value-1|new"],
    ["a skill added", async ({ runtimeContext }) => ({ env: { DEPLOY_TOKEN: "value-1" }, context: withContext({ ...runtimeContext, skills: [{ key: "fixture/booking",
      runtimeName: "booking", versionId: null, bundle: await materializeAsset([{ path: "SKILL.md", mode: 0o444, content: Buffer.from("---\nname: booking\ndescription: Books rooms.\n---\nBook it.\n") }]) }] }) }), "value-1|none"],
    ["a connected app's note", ({ runtimeContext }) => ({ env: { DEPLOY_TOKEN: "value-1" }, context: withContext({ ...runtimeContext,
      connectionInstructions: { text: "Ask before you book a room.", digest: hash("Ask before you book a room.") } } as typeof runtimeContext) }), "value-1|none"],
  ])("%s starts the Runner's program anew, in the same conversation", async (_name, change, expected) => {
    const it = await scene();
    try {
      const saved = await it.first({ digest: "same", env: { DEPLOY_TOKEN: "value-1" } });
      expect(await it.startedWith()).toEqual(["value-1|none"]);
      const next = await it.followUp({ digest: "same", ...await change(it) });
      expect(await next.result, it.failures.slice(-8).join("\n")).toMatchObject({ exitCode: 0, timedOut: false });
      expect(await it.startedWith(), "one program more, with today's values").toEqual(["value-1|none", expected]);
      expect(await it.thread(), "one thread, one turn more").toMatchObject({ threadId: saved.threadId, nextTurn: 2 });
      expect(await it.states(next.id)).toEqual([]);
    } finally { await it.end(); }
  }, 120_000);
});
