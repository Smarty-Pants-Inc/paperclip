import { execFileSync, spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readlinkSync } from "node:fs";
import { chmod, cp, mkdir, readFile, readdir, stat, writeFile } from "node:fs/promises";
import https from "node:https";
import { createConnection, type Socket } from "node:net";
import { dirname, join } from "node:path";
import { createServer, getCACertificates, setDefaultCACertificates } from "node:tls";
import { eq } from "drizzle-orm";
import { describe, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, processAlive, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary,
  PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork,
  sha256DirectoryTree } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

/**
 * Fork (pi_rpc): a kept Pi conversation that moves to a declared successor pack must run the successor's driver.
 * The real executor, a real runnerd over a TLS WebSocket, two sealed Pi packs and PostgreSQL. The box is a mount and
 * network namespace whose /opt/paperclip-runner/provider-pack is pack A, owned by the box's root and read-only, as in
 * a box image. Only the model behind each pack's driver is a fixture: the driver itself writes down its own path and process,
 * keeps the conversation's transcript, and refuses a model its pack does not list, as Pi does.
 */

const BAKED_PACK = "/opt/paperclip-runner/provider-pack";
const DRIVER = "dist/cli/pi-rpc-command.sh";
const hash = (value: string) => createHash("sha256").update(value).digest("hex");
const sha = (value: string) => `sha256:${hash(value)}`;

/** The mount arguments of a box with its own root, and optionally pack A baked into its image. */
function boxArguments(bakedPack: string | null): string[] {
  const args = ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net"];
  const mirror = (path: string) => {
    for (const entry of readdirSync(path, { withFileTypes: true })) {
      const source = join(path, entry.name);
      if (source === "/opt" || source === "/opt/paperclip-runner") continue;
      if (entry.isSymbolicLink()) args.push("--symlink", readlinkSync(source), source);
      else if (entry.isDirectory()) args.push("--dev-bind-try", source, source);
    }
  };
  mirror("/");
  args.push("--dir", "/opt");
  if (existsSync("/opt")) mirror("/opt");
  args.push("--dir", "/opt/paperclip-runner");
  if (bakedPack) args.push("--ro-bind", bakedPack, BAKED_PACK);
  return [...args, "--remount-ro", "/"];
}
const boxSupported = process.platform === "linux" && spawnSync("bwrap", [...boxArguments(null), "true"]).status === 0
  && spawnSync("nsenter", ["--version"]).status === 0;
// A lane that requires this test sets PAPERCLIP_REQUIRE_BOX_NAMESPACE, so a missing bubblewrap fails instead of skipping.
const suite = boxSupported || process.env.PAPERCLIP_REQUIRE_BOX_NAMESPACE ? describeEmbeddedPostgres : describe.skip;
/** An older runnerd to run against this server, for example one built from the merge base. */
const olderRunnerd = process.env.PAPERCLIP_TEST_OLDER_RUNNERD;

/** A sealed Pi-only pack. Its driver knows its own label, its own models and nothing about any other pack. */
async function sealPack(root: string, input: { label: string; models: string[]; workspace: string; predecessor?: { digest: string; runtime: string } }) {
  const artifact = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o755 });
    return { path, sha256: sha(text) };
  };
  const nodeCommand = await artifact("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`);
  const productionLock = await artifact("pnpm-lock.yaml", "lockfileVersion: '9.0'\n");
  await artifact(DRIVER, `#!/bin/sh\nexec '${process.execPath}' "$(dirname "$0")/pi-app-server-proxy.cjs" "$0"\n`);
  const piProxy = await artifact("dist/cli/pi-app-server-proxy.cjs", `
const { spawn } = require("node:child_process");
const { appendFileSync, readFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const label = ${JSON.stringify(input.label)}, models = ${JSON.stringify(input.models)}, workspace = ${JSON.stringify(input.workspace)};
const transcript = workspace + "/pi-session.jsonl";
const log = entry => appendFileSync(workspace + "/driver.jsonl", JSON.stringify({ label, pid: process.pid, ...entry }) + "\\n");
log({ event: "start", command: process.argv[2] });
if (process.env.PAPERCLIP_PI_READ_ONLY) log({ event: "read only", readOnly: process.env.PAPERCLIP_PI_READ_ONLY,
  disabled: JSON.parse(process.env.PAPERCLIP_PI_DISABLED_TOOLS), subagents: process.env.PAPERCLIP_PI_SUBAGENTS });
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", workspace + "/provider.json",
  "--terminal-result-file", workspace + "/result.json", "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
const threads = new Map();
let model = null, text = null;
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (frame.result && threads.has(frame.id)) {
    const method = threads.get(frame.id);
    threads.delete(frame.id);
    if (method === "thread/start") appendFileSync(transcript, JSON.stringify({ type: "session", id: frame.result.thread.id }) + "\\n");
    const history = readFileSync(transcript, "utf8").trim().split("\\n").map(entry => JSON.parse(entry));
    log({ event: method, thread: frame.result.thread.id, model, session: history[0].id, replies: history.slice(1).map(entry => entry.text) });
  }
  if (frame.method === "item/tool/call") {
    // The fixture model reads its answer once per process; each turn here has its own.
    frame.params.arguments = JSON.parse(readFileSync(workspace + "/result.json", "utf8"));
    text = frame.params.arguments.summary;
  }
  if (frame.method === "turn/completed") {
    appendFileSync(transcript, JSON.stringify({ type: "message", role: "assistant", text }) + "\\n");
    log({ event: "reply", text });
  }
  process.stdout.write(JSON.stringify(frame) + "\\n");
});
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "thread/start" || method === "thread/resume") {
    model = params.model;
    if (!models.includes(model)) {
      const message = "Model not found: " + model;
      log({ event: "refused", model });
      process.stdout.write(JSON.stringify({ id, error: { code: -32603, message, data: { providerFailure: {
        schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "model_unavailable",
        retryability: "requires_action", message } } } }) + "\\n");
      return;
    }
    threads.set(id, method);
  }
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
  const piExecutable = await artifact("pi-runtime/cli.js", "// the same Pi runtime in both packs\n");
  await artifact("pi-resources/addon.js", `// resources of ${input.label}\n`);
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const runtime = tree("pi-runtime");
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime, resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256,
    ...(input.predecessor ? { predecessors: [{ digest: input.predecessor.digest, piRuntimeSha256: input.predecessor.runtime }] } : {}) };
  const digest = sha(canonicalProviderPackJson(payload));
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload, digest }));
  return { root, digest, runtime: runtime.sha256 };
}

/** A running box. Its first process joins the box's own loopback to a socket outside, as a sandbox provider's router does. */
async function startBox(root: string, bakedPack: string | null) {
  const socket = join(root, "ingress.sock"), router = join(root, "router.cjs");
  await writeFile(router, `
const { createConnection, createServer } = require("node:net");
createServer(outer => {
  const inner = createConnection({ host: "127.0.0.1", port: ${PAPERCLIP_RUNNER_INGRESS_PORT} });
  for (const end of [outer, inner]) end.on("error", () => { outer.destroy(); inner.destroy(); });
  outer.pipe(inner).pipe(outer);
}).listen(${JSON.stringify(socket)}, () => console.log(process.pid));
`);
  const init = spawn("bwrap", [...boxArguments(bakedPack), "--die-with-parent", "--", process.execPath, router], { stdio: ["ignore", "pipe", "inherit"] });
  const pid = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout.setEncoding("utf8").once("data", line => resolve(Number(line)));
  });
  return { pid, socket, async stop() {
    const stopped = new Promise(resolve => init.once("close", resolve));
    process.kill(pid, "SIGKILL");
    await stopped;
  } };
}

/** The TLS endpoint a sandbox provider publishes for the box. */
async function ingress(root: string, box: { socket: string }) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const sockets = new Set<Socket>();
  const server = createServer({ key: await readFile(key), cert: await readFile(cert) }, outer => {
    const inner = createConnection(box.socket);
    for (const end of [outer, inner]) {
      sockets.add(end);
      end.on("close", () => sockets.delete(end));
      end.on("error", () => { outer.destroy(); inner.destroy(); });
    }
    outer.pipe(inner).pipe(outer);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("No ingress port");
  const previous = getCACertificates("default"), agent = https.globalAgent;
  const ca = [...previous, await readFile(cert, "utf8")];
  setDefaultCACertificates(ca);
  https.globalAgent = new https.Agent({ ca });
  return { url: `wss://127.0.0.1:${address.port}`, async close() {
    https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(previous);
    for (const socket of sockets) socket.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
  } };
}

/** Every command runs inside the box; files cross by copy. */
function boxRunner(box: { pid: number }): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({
    operations: await Promise.all(operations.map(async ({ operationId, files }) => {
      let bytesTransferred = 0;
      for (const file of files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.mode) await chmod(file.targetPath, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
      }
      return { operationId, filesTransferred: files.length, bytesTransferred };
    })) });
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    const startedAt = new Date().toISOString();
    const child = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(box.pid),
      `--wdns=${cwd ?? "/"}`, "--", command, ...args], { env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "pipe"] });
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

type DriverEntry = { label: string; pid: number; event: string; command?: string; thread?: string; model?: string;
  session?: string; replies?: string[]; text?: string };

suite("the driver a kept Pi conversation runs after its pack moved to a declared successor", () => {
  const environment = nativeRestartFixture();

  /** One conversation in one box: born on pack A (baked into the box, or uploaded), with pack B sealed as A's successor. */
  async function conversation(input: { born: "baked" | "uploaded" }) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const first = await environment.seedRun(randomUUID());
    const { db, issueId, native, preparedProfile } = first;
    const workspace = join(runtimeRoot, first.runId), remoteCwd = join(workspace, "box");
    await mkdir(remoteCwd, { recursive: true });
    const packA = await sealPack(join(workspace, "packs/a"), { label: "A", models: ["example/first"], workspace });
    const packB = await sealPack(join(workspace, "packs/b"), { label: "B", models: ["example/first", "example/second"], workspace,
      predecessor: packA });
    const uploadedPack = join(remoteCwd, ".paperclip-runtime/paperclip-runner/provider-pack");
    const environmentId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Box ${first.runId}`, driver: "sandbox" });
    const box = await startBox(workspace, input.born === "baked" ? packA.root : null);
    const tunnel = await ingress(workspace, box);
    const runner = boxRunner(box);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Answer the person.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const logs: string[] = [];
    let turns = 0;

    /** The person's next message: one run of the conversation on the pack the environment maps now. */
    const send = async (message: { reply: string; pack: { root: string }; model?: string; runnerd?: string; expectFailure?: boolean; planning?: boolean; configured?: Record<string, string> }) => {
      let runId = first.runId, runnerInstanceId = native.runnerInstanceId;
      if (turns++ > 0) {
        runId = randomUUID();
        const [next] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
          nativeSessionId: native.normalizedSessionId }).returning();
        await db.update(issues).set({ executionRunId: runId, status: "in_progress" }).where(eq(issues.id, issueId));
        const prepared = await prepareNativeHeartbeatRun({ db, run: next!, issue: { id: issueId, title: issue!.title,
          description: null, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
        runnerInstanceId = prepared.runnerInstanceId;
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
      }
      const [bound] = await db.select({ id: heartbeatRuns.completionContractId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contracts = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const contract = contracts.find(row => row.id === bound?.id) ?? contracts[0]!;
      const request = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: message.model ?? "example/first",
        issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: message.planning ? "planning" : "standard" },
        ...(message.planning ? { executionMode: "plan" as const, planningContext: { documentId: null, baseRevisionId: null, baseRevisionNumber: 0,
          markdown: "", sha256: hash(""), reviewContext: {} } } : {}),
        taskPrompt: "Answer the person.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: buildNativeCompletionContract(issue!, { revision: contract.revision }) } });
      // Admission takes the conversation's saved provider session from its last run, as the heartbeat does.
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const { execution, checkpoint } = buildNativeExecutionWithCheckpoint({ normalizedSessionId: native.normalizedSessionId,
        executionTargetKind: "remote", buildExecution: () => request,
        previousRun: turns === 1 ? null : await findNativeSessionResumeRun(db, { companyId, agentId, issueId, currentRunId: runId,
          normalizedSessionId: native.normalizedSessionId, beforeCreatedAt: run!.createdAt }) });
      expect(checkpoint === null, "only the first message has no saved session").toBe(turns === 1);
      await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: message.reply, completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
          criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
          remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const leaseId = randomUUID();
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.environmentId, environmentId));
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId, status: "active",
        provider: "test-container", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind),
        ...(checkpoint ? { sessionCheckpoint: checkpoint } : {}) } }).where(eq(heartbeatRuns.id, runId));
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container",
        environmentId, leaseId, remoteCwd, runner, effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
          nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false, independentControlCommands: true,
          incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
        sandboxLeaseAcquisition: { outcome: turns === 1 ? "created" : "resumed", providerLeaseId },
        async getRunnerIngressEndpoint({ path }) {
          const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
            generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
          return endpoint;
        } };
      // The operator maps this environment to a pack; that map is what makes a declared successor an upgrade.
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [environmentId]: message.pack.root }));
      const outcome = await executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: message.runnerd ?? defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: message.pack.root,
        runnerEnvironment: { PATH: process.env.PATH!, ...(message.configured ? { ...message.configured,
          PAPERCLIP_CONFIGURED_ENV_KEYS: JSON.stringify(Object.keys(message.configured).sort()) } : {}) }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onLog: async (stream, line) => { logs.push(`${stream}: ${line.trim().slice(0, 400)}`); },
      }).then(result => ({ result, error: null }), (error: unknown) => ({ result: null, error }));
      if (!message.expectFailure) expect(outcome.result, `${String(outcome.error)}\n${logs.slice(-15).join("\n")}`).toMatchObject({ exitCode: 0, timedOut: false });
      await db.update(heartbeatRuns).set({ status: outcome.result?.exitCode === 0 ? "succeeded" : "failed", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, runId));
      if (outcome.result?.exitCode === 0) {
        // The run's own finalizer commits its result after the executor returns.
        const resultId = randomUUID();
        await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contract.id,
          serverFingerprint: hash(runId), schemaStatus: "valid", resultJson: { reportedWorkDisposition: "done", summary: message.reply },
          canonicalSha256: hash(message.reply) });
        await db.update(nativeRunFinalizations).set({ phase: "committed", resultId, leaseOwner: null, leaseExpiresAt: null, recoveryState: null })
          .where(eq(nativeRunFinalizations.runId, runId));
      }
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return { runId, ...outcome, profile: row!.runnerProfileJson as Record<string, any> };
    };
    /** The idle close: the Runner is suspended, saved and gone, so the next message starts cold. */
    const park = async () => {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "idle" });
      await waitForCondition("parked conversation", () => readNativeSessionIdleWork() === "none", 20_000);
      for (const { pid } of (await driverLog()).filter(entry => entry.event === "start")) {
        await waitForCondition(`driver ${pid} to stop`, () => !processAlive(pid));
      }
    };
    const driverLog = async () => (await readFile(join(workspace, "driver.jsonl"), "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as DriverEntry);
    const starts = async () => (await driverLog()).filter(entry => entry.event === "start").map(({ label, command }) => ({ label, command }));
    /** The conversation's own transcript: its replies, in order. */
    const transcript = async () => (await readFile(join(workspace, "pi-session.jsonl"), "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as { type: string; text?: string }).filter(entry => entry.type === "message").map(entry => entry.text);
    const close = async () => {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      await box.stop();
      vi.unstubAllEnvs();
      // Unseal the fixture's own runtime-context directories for the fixture cleanup.
      for (const item of await readdir(workspace, { recursive: true, withFileTypes: true })) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
      }
    };
    return { db, issueId, packA, packB, uploadedPack, send, park, driverLog, starts, transcript, close };
  }

  realProcessIt("born on the pack baked into the box: a cold start on the mapped successor runs the successor's driver, then a warm turn keeps it", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      const born = await chat.send({ reply: "First answer.", pack: chat.packA });
      expect(await chat.starts()).toEqual([{ label: "A", command: `${BAKED_PACK}/${DRIVER}` }]);
      expect(born.profile.nativeProviderPackAdmission).toMatchObject({ providerPackDigest: chat.packA.digest });
      await chat.park();

      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB });
      // Every record names B.
      expect(moved.profile).toMatchObject({ nativeProviderPackAdmission: { providerPackDigest: chat.packB.digest },
        nativeProviderPackAdmissionPredecessor: { runId: born.runId, providerPackDigest: chat.packA.digest, successorDigest: chat.packB.digest } });
      // And B's driver is the process that ran.
      expect(await chat.starts()).toEqual([{ label: "A", command: `${BAKED_PACK}/${DRIVER}` },
        { label: "B", command: `${chat.uploadedPack}/${DRIVER}` }]);
      const log = await chat.driverLog();
      const opened = log.find(entry => entry.event === "thread/start")!;
      const resumed = log.filter(entry => entry.event === "thread/resume");
      expect(resumed).toEqual([expect.objectContaining({ label: "B", thread: opened.thread, session: opened.thread, replies: ["First answer."] })]);
      expect(moved.profile.nativeProviderPackDriver).toEqual({ command: `${chat.uploadedPack}/${DRIVER}`,
        packRoot: chat.uploadedPack, insideAdmittedPack: true });
      expect(born.profile.nativeProviderPackDriver).toEqual({ command: `${BAKED_PACK}/${DRIVER}`,
        packRoot: BAKED_PACK, insideAdmittedPack: true });

      // A warm turn: the same process, no second launch, and the record still names the driver that runs.
      const running = log.findLast(entry => entry.event === "start")!.pid;
      const warm = await chat.send({ reply: "Third answer.", pack: chat.packB });
      const after = await chat.driverLog();
      expect(after.filter(entry => entry.event === "start")).toHaveLength(2);
      expect(after.filter(entry => entry.event === "reply").map(({ label, pid, text }) => ({ label, pid, text })).slice(1))
        .toEqual([{ label: "B", pid: running, text: "Second answer." }, { label: "B", pid: running, text: "Third answer." }]);
      expect(processAlive(running)).toBe(true);
      expect(warm.profile.nativeProviderPackDriver).toEqual(moved.profile.nativeProviderPackDriver);
      expect(await chat.transcript()).toEqual(["First answer.", "Second answer.", "Third answer."]);
      expect([born, moved, warm].map(run => run.result?.summary)).toEqual(["First answer.", "Second answer.", "Third answer."]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("born on the pack baked into the box: a model that only the successor lists answers in the same conversation", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA });
      await chat.park();
      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB, model: "example/second", expectFailure: true });
      const log = await chat.driverLog();
      expect(log.filter(entry => entry.event === "refused").map(({ label, model }) => ({ label, model }))).toEqual([]);
      expect(moved.error).toBeNull();
      expect(moved.result).toMatchObject({ exitCode: 0, timedOut: false });
      const opened = log.find(entry => entry.event === "thread/start")!;
      expect(log.filter(entry => entry.event === "thread/start")).toHaveLength(1);
      expect(log.filter(entry => entry.event === "thread/resume")).toEqual([expect.objectContaining({ label: "B", model: "example/second",
        thread: opened.thread, session: opened.thread, replies: ["First answer."] })]);
      expect(log.filter(entry => entry.event === "reply").map(entry => entry.text)).toEqual(["First answer.", "Second answer."]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("born on an uploaded pack: a cold start on the mapped successor runs the successor's driver, as before", async () => {
    const chat = await conversation({ born: "uploaded" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA });
      await chat.park();
      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB });
      expect(moved.profile).toMatchObject({ nativeProviderPackAdmission: { providerPackDigest: chat.packB.digest },
        nativeProviderPackAdmissionPredecessor: { providerPackDigest: chat.packA.digest, successorDigest: chat.packB.digest } });
      expect(await chat.starts()).toEqual([{ label: "A", command: `${chat.uploadedPack}/${DRIVER}` },
        { label: "B", command: `${chat.uploadedPack}/${DRIVER}` }]);
      const log = await chat.driverLog();
      const opened = log.find(entry => entry.event === "thread/start")!;
      expect(log.filter(entry => entry.event === "thread/resume")).toEqual([expect.objectContaining({ label: "B", thread: opened.thread,
        session: opened.thread, replies: ["First answer."] })]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("a Plan-mode run starts Pi without the tools that change something, and the next Plan run and the work after it continue that conversation", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      // A project, a routine or the agent itself may set the same names: in Plan mode the server's word counts.
      const configured = { PAPERCLIP_PI_DISABLED_TOOLS: '["web_search"]', PAPERCLIP_PI_READ_ONLY: "off", PAPERCLIP_PI_SUBAGENTS: "on" };
      const first = await chat.send({ reply: "First plan.", pack: chat.packA, planning: true, configured });
      await chat.park();
      const second = await chat.send({ reply: "Second plan.", pack: chat.packA, planning: true, configured });
      // Pi is still running and has only the tools of the plan. The work needs its own start.
      const work = await chat.send({ reply: "Done.", pack: chat.packA, configured });
      const log = await chat.driverLog();
      // The driver's own read-only start, and for a driver from before that setting the list it knows, with the agent's own entries.
      const readOnly = { event: "read only", readOnly: "on", disabled: ["web_search", "bash", "powershell", "edit", "write"], subagents: "off" };
      expect(log.filter(entry => entry.event === "read only")).toEqual([expect.objectContaining(readOnly), expect.objectContaining(readOnly),
        expect.objectContaining({ readOnly: "off", disabled: ["web_search"], subagents: "on" })]);
      expect(new Set(log.filter(entry => entry.event === "read only").map(entry => entry.pid)).size).toBe(3);
      const opened = log.find(entry => entry.event === "thread/start")!;
      expect(log.filter(entry => entry.event === "thread/resume")).toEqual([expect.objectContaining({ thread: opened.thread, replies: ["First plan."] }),
        expect.objectContaining({ thread: opened.thread, replies: ["First plan.", "Second plan."] })]);
      expect([first, second, work].map(run => run.result?.summary)).toEqual(["First plan.", "Second plan.", "Done."]);
    } finally { await chat.close(); }
  }, 180_000);

  (olderRunnerd ? realProcessIt : realProcessIt.skip)("an older runnerd keeps the conversation's first driver and the run's record says so, until a runnerd that can move it", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, runnerd: olderRunnerd });
      await chat.park();
      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB, runnerd: olderRunnerd });
      expect(moved.profile.nativeProviderPackAdmission).toMatchObject({ providerPackDigest: chat.packB.digest });
      expect(await chat.starts()).toEqual([{ label: "A", command: `${BAKED_PACK}/${DRIVER}` }, { label: "A", command: `${BAKED_PACK}/${DRIVER}` }]);
      expect((await chat.driverLog()).filter(entry => entry.event === "reply").map(entry => entry.text)).toEqual(["First answer.", "Second answer."]);
      expect(moved.profile.nativeProviderPackDriver).toEqual({ command: `${BAKED_PACK}/${DRIVER}`,
        packRoot: chat.uploadedPack, insideAdmittedPack: false });
      await chat.park();

      const upgraded = await chat.send({ reply: "Third answer.", pack: chat.packB });
      expect((await chat.starts()).at(-1)).toEqual({ label: "B", command: `${chat.uploadedPack}/${DRIVER}` });
      expect((await chat.driverLog()).findLast(entry => entry.event === "thread/resume")).toMatchObject({ label: "B", replies: ["First answer.", "Second answer."] });
      expect(upgraded.profile.nativeProviderPackDriver).toEqual({ command: `${chat.uploadedPack}/${DRIVER}`,
        packRoot: chat.uploadedPack, insideAdmittedPack: true });
    } finally { await chat.close(); }
  }, 180_000);
});
