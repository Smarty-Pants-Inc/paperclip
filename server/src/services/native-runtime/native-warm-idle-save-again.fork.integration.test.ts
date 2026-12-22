// Fork: a finished turn whose idle save was refused is saved again without a message. The public entry, PostgreSQL, the
// Runner, the executor, the budget check and the object store on disk are real. Stand-ins: the box's transport, which
// refuses the transfers a case names, and the program that answers as Pi. The delays are short by the server's setting.
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { chmod, cp, mkdir, readFile, readdir, rename, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import https from "node:https";
import type { AddressInfo } from "node:net";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget, SandboxLeaseAcquisition } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, costEvents, environmentLeases, environments, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { createRequest, definePlugin, isJsonRpcResponse, JsonRpcCallError, parseMessage, PLUGIN_RPC_ERROR_CODES, serializeMessage, startWorkerRpcHost } from "@paperclipai/plugin-sdk";
import { createRunnerTestTlsTunnel } from "../../__tests__/helpers/docker-command-runner.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { logger } from "../../middleware/logger.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { budgetService } from "../budgets.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { preserveEnvironmentSyncOutErrorDiagnostic } from "../environment-sync-out-error.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { verifyNativeHarnessBackupStampAsync } from "./native-harness-backup-stamp.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, idleWarmNativeSessionOwners, readNativeSessionIdleWork, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "./off-loop-file-work.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const hash = (value: string) => createHash("sha256").update(value).digest("hex");
const listen = (server: ReturnType<typeof createServer>) =>
  new Promise<number>(resolve => server.listen(0, "127.0.0.1", () => resolve((server.address() as AddressInfo).port)));

/** The box's provider pack. The conversation is one file in the box: its thread and how many turns it knows. */
async function installProvider(pack: string, result: string, conversation: string) {
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml", home = dirname(conversation);
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"),
    `#!/bin/sh\nset -eu\nmkdir -p '${home}'\nprintf '%s\\n' '{"started":1}' >> '${home}/session.jsonl'\nchmod 600 '${home}/session.jsonl'\n` +
    `exec '${fakeCodexAppServer}' --state-file '${conversation}' --terminal-result-file '${result}' --durable-turn-ids\n`, { mode: 0o755 });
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

/** The server's own disk store behind the wire of its S3 client: only that setting makes it keep a conversation in a store. */
async function objectStore(root: string) {
  const disk = createLocalDiskStorageProvider(root);
  const server = createServer((req, res) => void (async () => {
    const objectKey = decodeURIComponent(new URL(req.url!, "http://store").pathname.replace(/^\/bucket\//, ""));
    if (req.method === "PUT") {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      const body = Buffer.concat(chunks);
      await disk.putObject({ objectKey, body, contentType: "application/octet-stream", contentLength: body.length });
      return void res.setHeader("etag", `"${createHash("md5").update(body).digest("hex")}"`).end();
    }
    const object = await disk.getObject({ objectKey });
    if (object.contentLength !== undefined) res.setHeader("content-length", object.contentLength);
    object.stream.pipe(res);
  })().catch(() => { res.statusCode = 404; res.end("<Error><Code>NoSuchKey</Code></Error>"); }));
  const port = await listen(server);
  for (const [name, value] of Object.entries({ PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "bucket",
    PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${port}`,
    PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture",
    AWS_EC2_METADATA_DISABLED: "true", PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex") })) vi.stubEnv(name, value);
  return { close: () => { server.closeAllConnections(); server.close(); } };
}

async function ingress(root: string) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const tunnel = await createRunnerTestTlsTunnel({ key, cert, port: PAPERCLIP_RUNNER_INGRESS_PORT });
  const previous = getCACertificates("default"), agent = https.globalAgent;
  const ca = [...previous, await readFile(cert, "utf8")];
  setDefaultCACertificates(ca);
  https.globalAgent = new https.Agent({ ca });
  return { url: `wss://127.0.0.1:${tunnel.port}`, async close() {
    https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(previous);
    await tunnel.close();
  } };
}

type PlugInCall = "environmentSyncOut" | "environmentExecute";
/** What the server receives when a sandbox plug-in's call throws this: from the SDK's own worker, over its wire. */
async function thrownByPlugIn(thrown: object, method: PlugInCall = "environmentSyncOut") {
  const stdin = new PassThrough(), stdout = new PassThrough(), lines = createInterface({ input: stdout });
  const fails = async () => { throw Object.assign(new Error("the provider refused"), thrown); };
  const worker = startWorkerRpcHost({ stdin, stdout, plugin: definePlugin({ async setup() {}, onEnvironmentSyncOut: fails, onEnvironmentExecute: fails }) });
  const call = async (name: string, params: unknown) => {
    stdin.write(serializeMessage(createRequest(name, params, name)));
    for (;;) {
      const [line] = await once(lines, "line") as [string], message = parseMessage(line);
      if (isJsonRpcResponse(message) && message.id === name) return message;
    }
  };
  try {
    await call("initialize", { config: {}, databaseNamespace: null, manifest: { id: "test.box", apiVersion: 1, version: "1.0.0", displayName: "Box", description: "Test",
      author: "Tests", categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.js" } } });
    const answer = await call(method, {});
    if (!("error" in answer) || !answer.error) throw new Error("The plug-in did not fail");
    const error = new JsonRpcCallError(answer.error);
    return method === "environmentSyncOut" ? preserveEnvironmentSyncOutErrorDiagnostic(error) : error;
  } finally { worker.stop(); lines.close(); stdin.destroy(); stdout.destroy(); }
}
/** The same from a plug-in with an SDK of its own, which fills the envelope itself. */
const ownEnvelope = (diagnostic: object) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "the transfer was refused",
  data: { schema: "paperclip/environment-sync-error/v1", diagnostic } });

type Refusal = { error: unknown; at?: "the first reading" };
/** A directory as the box. `refusals`: the next downloads that it refuses, the archive unless they say otherwise.
 * `idleSaves`: how many archives idle saves asked for. `gone`: the box answers nothing. */
function sandbox(state: { gone: boolean; refusals: Refusal[]; idleSaves: number }): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      if (state.gone) throw new Error("the box is gone");
      if (operationId.startsWith("runner-checkpoint-dir-") && files.some(file => file.targetPath.includes("/warm/.pending-"))) {
        state.idleSaves++;
        if (state.refusals[0] && !state.refusals[0].at) throw state.refusals.shift()!.error;
      }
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
    if (state.gone) throw new Error("the box is gone");
    if (state.refusals[0]?.at && args[1]?.includes("base64 <") && args[1].includes("runner-state.json")) throw state.refusals.shift()!.error;
    const startedAt = new Date().toISOString();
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

describeEmbeddedPostgres("a finished turn whose idle save was refused", () => {
  const environment = nativeRestartFixture();

  async function conversation(delaysMs: string) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId: firstRunId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const { normalizedSessionId } = native;
    const workspace = join(runtimeRoot, firstRunId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
    const inRunnerHome = join("pi-sessions", hash(normalizedSessionId), "provider.json");
    const inBox = join(runtime, "sessions", hash(normalizedSessionId), "runner", inRunnerHome);
    await installProvider(pack, join(workspace, "result.json"), inBox);
    const environmentId = randomUUID(), store = await objectStore(join(workspace, "objects")), tunnel = await ingress(workspace);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    vi.stubEnv("PAPERCLIP_WARM_CHECKPOINT_RETRY_DELAYS_MS", delaysMs);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId: firstRunId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: environmentId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const fingerprint = nativeToolContractFingerprintForTarget("remote", "pi_rpc");
    await db.insert(environments).values({ id: environmentId, name: `Box ${firstRunId}`, driver: "sandbox" });
    let box = { gone: false, refusals: [] as Refusal[], idleSaves: 0 }, providerLeaseId: string = randomUUID();
    let acquired: SandboxLeaseAcquisition = { outcome: "created", providerLeaseId };
    const log: string[] = [], said: string[] = [];
    // Only listened to: the server's own line tells when a wait has ended, so that no test sleeps.
    const listening = vi.spyOn(logger, "info");
    const heard = () => listening.mock.calls.filter(([, text]) => typeof text === "string" && text.startsWith("warm runner checkpoint"));
    const warning = vi.spyOn(logger, "warn");
    const warnings = () => warning.mock.calls.filter(([, text]) => typeof text === "string" && text.startsWith("warm runner checkpoint")).map(([fields]) => fields);
    const lines = () => heard().map(([, text]) => text), delays = () => heard().map(([fields]) => (fields as { delayMs?: number }).delayMs);

    async function turn(...refusals: Refusal[]) {
      let runId = firstRunId, runnerInstanceId = native.runnerInstanceId, next = execution;
      if (said.length) {
        runId = randomUUID();
        const [row] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
          invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, nativeSessionId: normalizedSessionId }).returning();
        await db.update(issues).set({ executionRunId: runId, status: "in_progress" }).where(eq(issues.id, issueId));
        ({ runnerInstanceId } = await prepareNativeHeartbeatRun({ db, run: row!, issue: { id: issueId, title: issue!.title, description: null, reviewPolicy: null },
          environmentLeaseId: native.environmentLeaseId }));
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        const previousRun = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId, currentRunId: runId, beforeCreatedAt: row!.createdAt });
        const continued = buildNativeExecutionWithCheckpoint({ normalizedSessionId, previousRun, executionTargetKind: "remote", assignedRemoteRoot: remoteCwd,
          buildExecution: selected => ({ ...execution, binding: { ...execution.binding, runId },
            session: { ...execution.session, normalizedSessionId: selected.normalizedSessionId }, task: { ...execution.task, prompt: "Go on." } }) });
        expect(continued.checkpoint, "the saved conversation is offered").not.toBeNull();
        next = continued.execution as typeof execution;
        await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: next,
          nativeToolContractFingerprint: fingerprint, sessionCheckpoint: continued.checkpoint } }).where(eq(heartbeatRuns.id, runId));
      } else {
        await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
          nativeToolContractFingerprint: fingerprint } }).where(eq(heartbeatRuns.id, runId));
      }
      said.push(runId);
      const leaseId = randomUUID(), generation = providerLeaseId;
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
        provider: "test-container", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container", environmentId, leaseId, remoteCwd,
        runner: sandbox(box), reusableLeaseConfigured: true, sandboxLeaseAcquisition: acquired,
        effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
          independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
        async getRunnerIngressEndpoint({ path }) {
          const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [], generation,
            refresh: async () => endpoint, close: async () => {} };
          return endpoint;
        } };
      acquired = { outcome: "resumed", providerLeaseId };
      const result = await executePaperclipNativeSession({ db, execution: next, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack, runnerEnvironment: { PATH: process.env.PATH! },
        runnerExecutionTarget: target, turnTimeoutMs: 30_000, onLog: async (_stream, line) => { log.push(line.trim()); } });
      // The idle save starts now. It reads the box before it downloads.
      box.refusals.push(...refusals);
      expect(result, log.slice(-8).join("\n")).toMatchObject({ exitCode: 0, timedOut: false });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      return { runId, leaseId, providerLeaseId };
    }
    const known = async (path: string) => JSON.parse(await readFile(path, "utf8")) as { threadId: string; nextTurn: number };
    /** The runs whose conversation the object store gives back, one row for each kind of copy. */
    const stored = async () => (await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
      eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
    const storedIs = (runId: string) => waitForCondition("the store to hold the turn", async () => {
      const runs = await stored();
      return runs.length > 0 && runs.every(run => run === runId);
    }, 45_000);
    /** Two turns. The first is saved; the idle save of the second is refused with these errors, one for each try. */
    const twoTurns = async (...refusals: Refusal[]) => {
      const first = await turn();
      await storedIs(first.runId);
      const saves = box.idleSaves, second = await turn(...refusals);
      await waitForCondition("the refused save", () => lines().length > 0 || box.idleSaves - saves > 1, 20_000);
      expect(await stored(), "the store still ends at turn 1").toEqual([first.runId]);
      return { first, second, saves: () => box.idleSaves - saves };
    };
    /** Ends what still runs in the box: the Runner and the program under it. */
    const killBox = async () => {
      for (const pid of (await readdir("/proc")).filter(name => /^\d+$/.test(name) && Number(name) !== process.pid)) {
        const line = await readFile(join("/proc", pid, "cmdline"), "utf8").catch(() => "");
        if (line.includes(remoteCwd)) try { process.kill(Number(pid), "SIGKILL"); } catch { /* It ended by itself. */ }
      }
    };
    return { db, companyId, agentId, issueId, turn, twoTurns, stored, storedIs, lines, delays, warnings, log, known, inBox,
      saved: join(scopedRunnerdStateRoot(execution), "failover-backups", "current"), inRunnerHome,
      /** Another server's controller owns this run, or a later one of the conversation. */
      async takeOver(runId: string, later: boolean) {
        const other = { controllerBootId: randomUUID(), controllerGeneration: 1 };
        if (!later) return void await db.update(nativeRunFinalizations).set(other).where(eq(nativeRunFinalizations.runId, runId));
        const id = randomUUID();
        await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
          invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, nativeSessionId: normalizedSessionId });
        await db.insert(nativeRunFinalizations).values({ runId: id, companyId, issueId, phase: "observed", ...other });
      },
      /** The run's row names this company. No request can do that: the table's own keys are off for this one write. */
      async runBelongsTo(runId: string, company: string) {
        await db.transaction(async tx => {
          await tx.execute(sql`set local session_replication_role = replica`);
          await tx.update(heartbeatRuns).set({ companyId: company }).where(eq(heartbeatRuns.id, runId));
        });
      },
      /** The box is lost with everything in it, and so are the server's own copies: only the object store is left for an empty box. */
      async newBox() {
        box.gone = true;
        await killBox();
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "the box is lost" }).catch(() => undefined);
        await rename(remoteCwd, join(workspace, "lost"));
        await rm(join(scopedRunnerdStateRoot(execution), "failover-backups"), { recursive: true, force: true });
        await installProvider(pack, join(workspace, "result.json"), inBox);
        box = { gone: false, refusals: [], idleSaves: 0 };
        acquired = { outcome: "replacement", providerLeaseId: randomUUID(), previousProviderLeaseId: providerLeaseId };
        ({ providerLeaseId } = acquired);
      },
      async end() {
        listening.mockRestore();
        warning.mockRestore();
        box.refusals.length = 0;
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" }).catch(() => undefined);
        await killBox();
        await tunnel.close();
        store.close();
        vi.unstubAllEnvs();
        // Unseal the fixture's own runtime-context directories for the fixture cleanup.
        for (const item of await readdir(workspace, { recursive: true, withFileTypes: true })) {
          if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
        }
      } };
  }
  const AGAIN = "warm runner checkpoint will be tried again", LONGER = "warm runner checkpoint is not tried again: the refusal asks for a longer wait";
  const NO_BUDGET = "warm runner checkpoint is not tried again: the budget allows no new work", ELSEWHERE = "warm runner checkpoint is not tried again: another server has the session";
  const NOT_OURS = "warm runner checkpoint is not tried again: its run is not in this company";
  const MOVED = "warm runner checkpoint is not tried again: the session is no longer idle here";
  const refused = async (): Promise<Refusal> => ({ error: await thrownByPlugIn({ status: 522 }) });

  realProcessIt("nobody writes: the retry stores turn 2, and a new box goes on from it", async () => {
    const it = await conversation("300,300,300");
    try {
      const { second, saves } = await it.twoTurns(await refused());
      await it.storedIs(second.runId);
      expect(it.lines()).toEqual([AGAIN]);
      expect(saves(), "the refused save and one more").toBe(2);
      // The server publishes its own copy and stamps the lease after the store has the turn.
      const lease = async () => (await it.db.select().from(environmentLeases).where(eq(environmentLeases.id, second.leaseId)))[0]!;
      await waitForCondition("the lease of turn 2 to name the saved copy", async () => verifyNativeHarnessBackupStampAsync(
        (await lease()).metadata?.nativeHarnessBackup, second.providerLeaseId, new AbortController().signal, it.saved));
      expect(await lease()).toMatchObject({ heartbeatRunId: second.runId, status: "active", providerLeaseId: second.providerLeaseId });
      const inBox = await it.known(it.inBox), copy = join(it.saved, "runner", it.inRunnerHome);
      expect(inBox.nextTurn).toBe(2);
      expect(await it.known(copy)).toEqual(inBox);
      expect(idleWarmNativeSessionOwners(), "the Runner stays with turn 2").toContainEqual(expect.objectContaining({ runId: second.runId }));

      await it.newBox();
      await it.turn();
      expect(await it.known(it.inBox), "the same thread, with turn 2 in it").toMatchObject({ threadId: inBox.threadId, nextTurn: 3 });
    } finally { await it.end(); }
  }, 120_000);

  const in900s = () => new Date(Date.now() + 900_000).toISOString();
  realProcessIt.each<[string, () => Promise<Refusal> | Refusal, transfers?: number]>([
    ["the plug-in's own error names a time and seconds", async () => ({ error: await thrownByPlugIn({ status: 429, unavailableUntil: in900s(), retryAfterSeconds: 900 }) })],
    ["only seconds, no status", async () => ({ error: await thrownByPlugIn({ retryAfterSeconds: 900 }) })],
    ["only a time, on the cause", async () => ({ error: await thrownByPlugIn({ cause: { unavailableUntil: in900s() } }) })],
    ["an envelope with milliseconds and nothing else that is known", () => ({ error: ownEnvelope({ retryAfterMs: 900_000 }) })],
    ["an envelope with a time", () => ({ error: ownEnvelope({ errorCode: "unknown", httpStatus: 429, unavailableUntil: in900s() }) })],
    ["only milliseconds, in the data of an error in the error's data", async () => ({ error: await thrownByPlugIn({ data: { error: { data: { retryAfterMs: 900_000 } } } }) })],
    ["a dropped connection, which is otherwise read again after a second", async () => ({ error: await thrownByPlugIn({ message: "read ECONNRESET", retryAfterMs: 900_000 }) })],
    ["the save's first command is refused, before any transfer", async () => ({ at: "the first reading",
      error: await thrownByPlugIn({ status: 429, unavailableUntil: in900s(), retryAfterSeconds: 900 }, "environmentExecute") }), 0],
    ["the first command meets a dropped connection, the wait is in the error's data", async () => ({ at: "the first reading",
      error: await thrownByPlugIn({ message: "read ECONNRESET", data: { retryAfterSeconds: 900 } }, "environmentExecute") }), 0],
  ])("asked to wait 900 s, it is not tried again after the short delay: %s", async (_name, refusal, transfers = 1) => {
    const it = await conversation("300,300,300");
    try {
      const { first, second, saves } = await it.twoTurns(await refusal());
      expect(it.lines()).toEqual([LONGER]);
      expect(it.warnings(), "the warning names the class of the failure and nothing of its content")
        .toEqual(transfers === 0 ? [{ runId: second.runId, errorClass: "JsonRpcCallError" }] : []);
      expect(saves()).toBe(transfers);
      expect(await it.stored()).toEqual([first.runId]);
    } finally { await it.end(); }
  }, 120_000);

  realProcessIt("refused four times, once with a wait that the next delay covers, once with a time that is past: three more tries, then quiet until the next turn", async () => {
    const it = await conversation("300,310,320");
    try {
      const covered = { error: await thrownByPlugIn({ status: 429, retryAfterSeconds: 0.3 }) };
      const past = { error: await thrownByPlugIn({ status: 429, unavailableUntil: new Date(Date.now() - 900_000).toISOString() }) };
      const { saves } = await it.twoTurns(await refused(), covered, past, await refused());
      await waitForCondition("the last refusal", () => it.log.filter(line => line.includes("remote checkpoint failed")).length === 4, 20_000);
      const third = await it.turn();
      await it.storedIs(third.runId);
      expect(saves(), "four refused saves of turn 2 and the save of turn 3").toBe(5);
      expect(it.lines()).toEqual([AGAIN, AGAIN, AGAIN]);
      expect(it.delays()).toEqual([300, 310, 320]);
    } finally { await it.end(); }
  }, 120_000);

  realProcessIt("a new turn during the wait ends it, and that turn is saved once", async () => {
    const it = await conversation("1500,300,300");
    try {
      const { saves } = await it.twoTurns(await refused());
      const third = await it.turn();
      await it.storedIs(third.runId);
      await waitForCondition("the end of the wait", () => it.lines().length > 1, 45_000);
      expect(it.lines()).toEqual([AGAIN, MOVED]);
      expect(saves(), "the refused save of turn 2 and the save of turn 3").toBe(2);
      expect((await it.known(it.inBox)).nextTurn).toBe(3);
    } finally { await it.end(); }
  }, 120_000);

  realProcessIt("a hand-over to another server during the wait ends it", async () => {
    const it = await conversation("1500,300,300");
    try {
      const { second, saves } = await it.twoTurns(await refused());
      await it.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
        warmOwnerHandoverHint({ companyId: it.companyId, runId: second.runId, controllerBootId: currentControllerBootId() })));
      await waitForCondition("the end of the wait", () => it.lines().length > 1, 45_000);
      await waitForCondition("the close", () => readNativeSessionIdleWork() === "none", 20_000);
      expect(it.lines()).toEqual([AGAIN, MOVED]);
      expect(saves(), "the close saves by itself, in another way").toBe(1);
      expect(await it.stored()).toEqual([second.runId]);
    } finally { await it.end(); }
  }, 120_000);

  realProcessIt.each(["this turn", "a later turn"])("another server took over %s: no second transfer", async taken => {
    const it = await conversation("1500,300,300");
    try {
      const { first, second, saves } = await it.twoTurns(await refused());
      await it.takeOver(second.runId, taken === "a later turn");
      await waitForCondition("the end of the wait", () => it.lines().length > 1 || saves() > 1, 45_000);
      expect(saves(), "no second transfer").toBe(1);
      expect(it.lines()).toEqual([AGAIN, ELSEWHERE]);
      expect(await it.stored()).toEqual([first.runId]);
    } finally { await it.end(); }
  }, 120_000);

  realProcessIt("the turn's run is not in the conversation's company: nothing is read from it, and no second transfer", async () => {
    const it = await conversation("1500,300,300");
    try {
      const { first, second, saves } = await it.twoTurns(await refused());
      await it.runBelongsTo(second.runId, randomUUID());
      await waitForCondition("the end of the wait", () => it.lines().length > 1 || saves() > 1, 45_000);
      await it.runBelongsTo(second.runId, it.companyId);
      expect(saves(), "no second transfer").toBe(1);
      expect(it.lines()).toEqual([AGAIN, NOT_OURS]);
      expect(await it.stored()).toEqual([first.runId]);
    } finally { await it.end(); }
  }, 120_000);

  // Last: the agent has no money after it.
  realProcessIt("no budget is left: no storage work, one line, and the turn stays where it is", async () => {
    const it = await conversation("1500,300,300");
    try {
      const { first, saves } = await it.twoTurns(await refused());
      await it.db.insert(costEvents).values({ companyId: it.companyId, agentId: it.agentId, issueId: it.issueId, provider: "example", model: "example/model",
        costCents: 500, occurredAt: new Date() });
      await budgetService(it.db).upsertPolicy(it.companyId, { scopeType: "agent", scopeId: it.agentId, amount: 100 }, null);
      await waitForCondition("the end of the wait", () => it.lines().length > 1 || saves() > 1, 45_000);
      expect(saves(), "no second transfer").toBe(1);
      expect(it.lines()).toEqual([AGAIN, NO_BUDGET]);
      expect(await it.stored()).toEqual([first.runId]);
    } finally { await it.end(); }
  }, 120_000);
});
