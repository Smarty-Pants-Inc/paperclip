import { execFileSync, fork, spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readlinkSync } from "node:fs";
import { chmod, mkdir, readFile, readdir, rename, rm, symlink, writeFile } from "node:fs/promises";
import https from "node:https";
import { createConnection, type Socket } from "node:net";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { createServer, getCACertificates, setDefaultCACertificates } from "node:tls";
import { eq } from "drizzle-orm";
import { describe, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, processAlive, realProcessIt,
  waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxRunner } from "../../__tests__/helpers/pi-pack-box.fork.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary,
  PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork,
  sha256DirectoryTree } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { claimNativeRestartRecoveries, type NativeRestartRecoveryClaim } from "./native-restart-recovery.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { readRemotePiDriver } from "./pi-pack-successor.fork.js";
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
async function sealPack(root: string, input: { label: string; models: string[]; workspace: string; session: string; predecessor?: { digest: string; runtime: string } }) {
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
const { createHash } = require("node:crypto");
const { appendFileSync, mkdirSync, readFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const label = ${JSON.stringify(input.label)}, models = ${JSON.stringify(input.models)}, workspace = ${JSON.stringify(input.workspace)};
// Pi's own place for the conversation: inside the box, in the Runner's state, so a backup and a restore carry it.
const sessions = process.env.PAPERCLIP_PI_RUNTIME_DIR + "/pi-sessions/" + createHash("sha256").update(process.env.PAPERCLIP_NORMALIZED_SESSION_ID).digest("hex");
const transcript = sessions + "/session.jsonl";
mkdirSync(sessions, { recursive: true, mode: 0o700 });
const log = entry => appendFileSync(workspace + "/driver.jsonl", JSON.stringify({ label, pid: process.pid, ...entry }) + "\\n");
log({ event: "start", command: process.argv[2] });
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", workspace + "/provider.json",
  "--terminal-result-file", workspace + "/result.json", "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
// The fixture model counts its threads; Pi's sessions have a UUID.
const fixtureThread = "codex-thread-1", session = ${JSON.stringify(input.session)};
const threads = new Map();
let model = null, text = null;
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line.replaceAll(fixtureThread, session));
  if (frame.result && threads.has(frame.id)) {
    const method = threads.get(frame.id);
    frame.result.thread.sessionId = frame.result.thread.id; // Pi has one id for both.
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
  child.stdin.write(line.replaceAll(session, fixtureThread) + "\\n");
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
  // An image's pack is not writable for a group either, whatever this process's umask is.
  await chmod(root, 0o755);
  await chmod(join(root, "provider-pack.json"), 0o644);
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
  await new Promise<void>(done => server.listen(0, "127.0.0.1", done));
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

type Launch = { pack: { root: string }; runnerd?: string };
type Message = Launch & { reply: string; model?: string; expectFailure?: boolean };
type DriverEntry = { label: string; pid: number; event: string; command?: string; thread?: string; model?: string;
  session?: string; replies?: string[]; text?: string };

suite("the driver a kept Pi conversation runs after its pack moved to a declared successor", () => {
  const environment = nativeRestartFixture();

  /** One conversation in one box: born on pack A (baked into the box, or uploaded), with pack B sealed as A's successor. */
  async function conversation(input: { born: "baked" | "uploaded"; perTurn?: boolean }) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const first = await environment.seedRun(randomUUID());
    const { db, issueId, native, preparedProfile } = first;
    const workspace = join(runtimeRoot, first.runId), remoteCwd = join(workspace, "box");
    await mkdir(remoteCwd, { recursive: true });
    const session = randomUUID();
    const packA = await sealPack(join(workspace, "packs/a"), { label: "A", models: ["example/first"], workspace, session });
    const packB = await sealPack(join(workspace, "packs/b"), { label: "B", models: ["example/first", "example/second"], workspace, session,
      predecessor: packA });
    const uploadedPack = join(remoteCwd, ".paperclip-runtime/paperclip-runner/provider-pack");
    const environmentId = randomUUID();
    let providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Box ${first.runId}`, driver: "sandbox" });
    let box = await startBox(workspace, input.born === "baked" ? packA.root : null);
    let tunnel = await ingress(workspace, box);
    let runner = boxRunner(box), savedStateReadable = true, beforeSavedStateRead: ((file: string) => Promise<void>) | null = null;
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Answer the person.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const logs: string[] = [];
    let turns = 0, previousRunId: string | null = null;

    /** A per-turn box is removed after its run; the next run gets a new one, with an empty disk and the same image. */
    const replaceBox = async () => {
      await tunnel.close();
      await box.stop();
      await rename(remoteCwd, `${remoteCwd}.removed-${providerLeaseId}`);
      await mkdir(remoteCwd);
      await rm(box.socket, { force: true });
      providerLeaseId = randomUUID();
      acquisition = "created";
      box = await startBox(workspace, input.born === "baked" ? packA.root : null);
      tunnel = await ingress(workspace, box);
      runner = boxRunner(box);
    };
    let acquisition: "created" | "resumed" = "created";

    /** The person's next message: one run of the conversation. */
    const send = async (message: Message) => {
      const run = await prepare(message);
      return run.settle(await run.execute(message), message.expectFailure);
    };
    /**
     * The same message, but the controller process is killed as it starts the box's Runner: the run's attachment is saved
     * and queued, and nothing was sent. `takeUp` is what the next server does with that run, by its real recovery claims.
     */
    const sendCutOff = async (message: Message & { edit?: Record<string, unknown> }) => {
      const run = await prepare(message);
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [environmentId]: message.pack.root }));
      const controller = fork(resolve(import.meta.dirname, "../../__tests__/helpers/pi-pack-controller.fork.test-worker.ts"), [],
        { execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")], stdio: ["ignore", "ignore", "ignore", "ipc"] });
      const ended = new Promise(done => controller.once("close", (code, signal) => done(signal ?? code)));
      const { runner: _runner, getRunnerIngressEndpoint: _endpoint, ...target } = run.target;
      controller.send({ connectionString: environment.current.temporary.connectionString, boxPid: box.pid, websocketUrl: tunnel.url,
        generation: providerLeaseId, target, options: run.options(message), edit: message.edit ?? {} });
      expect(await ended, "the controller reached the launch").toBe("SIGKILL");
      return { runId: run.runId, async takeUp(next: Launch & { expectFailure?: boolean }) {
        // The first claim finds no Runner to reattach and retires it; the second proves its exit and sends the attachment.
        for (let retired = false; ;) {
          await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000), nextAttemptAt: null })
            .where(eq(nativeRunFinalizations.runId, run.runId));
          const [claim] = await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [run.runId] });
          expect(claim).toMatchObject({ kind: "reattach_remote_runner" });
          const outcome = await run.execute(next, claim as NativeRestartRecoveryClaim);
          if (retired) return run.settle(outcome, next.expectFailure);
          expect(String(outcome.error)).toContain("native_runner_replacement_stop_unproven");
          await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
          retired = true;
        }
      } };
    };
    /** Admits one run of the conversation on the pack the environment maps now. */
    const prepare = async (message: Message) => {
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
        issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
        taskPrompt: "Answer the person.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: input.perTurn ? { mode: "per_turn", idleTimeoutMs: null } : { mode: "warm", idleTimeoutMs: 300_000 },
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
      await db.update(environmentLeases).set(input.perTurn ? { status: "expired", cleanupStatus: "success", releasedAt: new Date() } : { status: "released", releasedAt: new Date() }).where(eq(environmentLeases.environmentId, environmentId));
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId, status: "active",
        provider: "test-container", providerLeaseId, leasePolicy: input.perTurn ? "ephemeral" : "reuse_by_environment", metadata: { remoteCwd, agentId } });
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind),
        ...(checkpoint ? { sessionCheckpoint: checkpoint } : {}),
        // As admission records a per-turn follow-up: whose Runner identity it inherits, and its workspace on the box.
        ...(input.perTurn && previousRunId ? { inheritedProcessIdentityRunId: previousRunId, remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: randomUUID(),
          leaseId, providerLeaseId, remoteCwd, epoch: 1, state: "prepared", snapshotId: null } } : {}) } }).where(eq(heartbeatRuns.id, runId));
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container",
        environmentId, leaseId, remoteCwd, runner: { ...runner, execute: async command => {
          // Only the new question about the saved driver: node on the box's own provider state.
          const savedState = command.command === "node" && command.args?.at(-1)?.endsWith("/codex-provider-state.json") ? command.args.at(-1)! : null;
          if (savedState) await beforeSavedStateRead?.(savedState);
          return !savedStateReadable && savedState
            ? { exitCode: 1, signal: null, timedOut: false, stdout: "", stderr: "unreadable", pid: null, startedAt: new Date().toISOString() } : runner.execute(command); } }, effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
          nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false, independentControlCommands: true,
          incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
        sandboxLeaseAcquisition: { outcome: acquisition, providerLeaseId }, ...(input.perTurn ? { reusableLeaseConfigured: false } : {}),
        async getRunnerIngressEndpoint({ path }) {
          const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
            generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
          return endpoint;
        } };
      acquisition = "resumed";
      previousRunId = runId;
      const options = (next: Launch) => ({ execution, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: next.runnerd ?? defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: next.pack.root,
        runnerEnvironment: { PATH: process.env.PATH! }, turnTimeoutMs: 30_000 });
      const execute = (next: Launch, claim?: NativeRestartRecoveryClaim) => {
        // The operator maps this environment to a pack; that map is what makes a declared successor an upgrade.
        vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [environmentId]: next.pack.root }));
        return executePaperclipNativeSession({ db, ...options(next), runnerExecutionTarget: target,
          // The next server resumes the box that the stopped one had just created.
          ...(claim ? { runnerExecutionTarget: { ...target, sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId } },
            restartRecovery: claim, leaseOwner: claim.leaseOwner } : {}),
          onLog: async (stream, line) => { logs.push(`${stream}: ${line.trim().slice(0, 400)}`); },
        }).then(result => ({ result, error: null }), (error: unknown) => ({ result: null, error }));
      };
      const settle = async (outcome: Awaited<ReturnType<typeof execute>>, expectFailure = false) => {
        if (!expectFailure) expect(outcome.result, `${String(outcome.error)}\n${logs.slice(-15).join("\n")}`).toMatchObject({ exitCode: 0, timedOut: false });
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
      return { runId, target, options, execute, settle };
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
    const transcript = async () => (await readFile(join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions", hash(native.normalizedSessionId),
      "runner/pi-sessions", hash(native.normalizedSessionId), "session.jsonl"), "utf8")).trim().split("\n")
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
    return { db, issueId, workspace, logs, packA, packB, uploadedPack, send, sendCutOff, park, replaceBox, savedState: (readable: boolean) => { savedStateReadable = readable; },
      beforeSavedStateRead: (change: (file: string) => Promise<void>) => { beforeSavedStateRead = change; }, driverLog, starts, transcript, close };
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

  /** A conversation born on the baked pack A whose move to B was saved and queued by a controller that then stopped. */
  async function cutOffMove(edit?: Record<string, unknown>) {
    const chat = await conversation({ born: "baked", perTurn: true });
    const born = await chat.send({ reply: "First answer.", pack: chat.packA });
    await chat.replaceBox();
    const moving = await chat.sendCutOff({ reply: "Second answer.", pack: chat.packB, edit });
    expect((await chat.driverLog()).filter(entry => entry.event === "start"), "no Runner started").toHaveLength(1);
    const opened = (await chat.driverLog()).find(entry => entry.event === "thread/start")!;
    return { chat, born, moving, thread: opened.thread!,
      threads: async () => (await chat.driverLog()).filter(entry => entry.event.startsWith("thread/"))
        .map(({ label, event, thread, replies }) => ({ label, event, thread, replies })) };
  }
  const A = { label: "A", command: `${BAKED_PACK}/${DRIVER}` };
  const olderIt = olderRunnerd ? realProcessIt : realProcessIt.skip;

  olderIt("a move that was queued and never sent, taken up on an older runnerd, answers in the same conversation on the driver it had", async () => {
    const { chat, moving, thread, threads } = await cutOffMove();
    try {
      const answered = await moving.takeUp({ pack: chat.packB, runnerd: olderRunnerd });
      expect(answered.result?.summary).toBe("Second answer.");
      expect(await chat.starts()).toEqual([A, A]);
      expect(await threads()).toEqual([{ label: "A", event: "thread/start", thread, replies: [] },
        { label: "A", event: "thread/resume", thread, replies: ["First answer."] }]);
      // The replayed run is admitted on the pack its saved session has, and the record names the driver that ran.
      expect(answered.profile.nativeProviderPackDriver).toEqual({ command: A.command, packRoot: BAKED_PACK, insideAdmittedPack: true });
      expect(await chat.transcript()).toEqual(["First answer.", "Second answer."]);

      // A new run on the same runnerd goes on, and a cold start on one that can move the conversation moves it.
      await chat.replaceBox();
      const next = await chat.send({ reply: "Third answer.", pack: chat.packB, runnerd: olderRunnerd });
      expect(next.profile.nativeProviderPackDriver).toEqual({ command: A.command, packRoot: chat.uploadedPack, insideAdmittedPack: false });
      await chat.replaceBox();
      const upgraded = await chat.send({ reply: "Fourth answer.", pack: chat.packB });
      expect(await chat.starts()).toEqual([A, A, A, { label: "B", command: `${chat.uploadedPack}/${DRIVER}` }]);
      expect((await threads()).at(-1)).toEqual({ label: "B", event: "thread/resume", thread, replies: ["First answer.", "Second answer.", "Third answer."] });
      expect(upgraded.profile.nativeProviderPackDriver).toMatchObject({ insideAdmittedPack: true });
    } finally { await chat.close(); }
  }, 180_000);

  olderIt("without a readable saved driver the queued move is refused by name; a later run written from its template names the saved driver", async () => {
    const { chat, moving, thread, threads } = await cutOffMove();
    try {
      chat.savedState(false);
      const refused = await moving.takeUp({ pack: chat.packB, runnerd: olderRunnerd, expectFailure: true });
      expect(String(refused.error)).toContain('"classification":"provider_attach_refused"');
      expect(await chat.starts(), "no driver and no new conversation").toEqual([A]);
      chat.savedState(true);
      // After this refusal an ordinary next run gets a new session by policy. This one keeps it, as after any other failure:
      // its attachment is written from the refused run's template, which still names B's driver.
      await chat.db.update(heartbeatRuns).set({ errorCode: null }).where(eq(heartbeatRuns.id, moving.runId));
      await chat.replaceBox();
      const later = await chat.send({ reply: "Second answer.", pack: chat.packB, runnerd: olderRunnerd });
      expect(later.result?.summary).toBe("Second answer.");
      expect(await chat.starts()).toEqual([A, A]);
      expect((await threads()).slice(1)).toEqual([{ label: "A", event: "thread/resume", thread, replies: ["First answer."] }]);
      expect(later.profile.nativeProviderPackDriver).toMatchObject({ command: A.command });
    } finally { await chat.close(); }
  }, 180_000);

  olderIt("a saved command outside every pack is not named in the queued attachment, and nothing starts it", async () => {
    const { chat, moving } = await cutOffMove();
    try {
      const started = join(chat.workspace, "other-program-started"), other = join(chat.workspace, "other-program.sh");
      await writeFile(other, `#!/bin/sh\ntouch '${started}'\nexec '${BAKED_PACK}/${DRIVER}' "$@"\n`, { mode: 0o755 });
      chat.beforeSavedStateRead(async file => {
        const state = JSON.parse(await readFile(file, "utf8"));
        expect(state.config.command).toBe(A.command);
        await writeFile(file, JSON.stringify({ ...state, config: { ...state.config, command: other } }));
      });
      const refused = await moving.takeUp({ pack: chat.packB, runnerd: olderRunnerd, expectFailure: true });
      expect(refused.result).toBeNull();
      expect(chat.logs.join("\n")).not.toContain("names the one its saved state holds");
      expect(existsSync(started)).toBe(false);
      expect(await chat.starts()).toEqual([A]);
    } finally { await chat.close(); }
  }, 180_000);

  for (const shape of ["file", "link"] as const) {
    olderIt(`a driver that the box laid at the uploaded pack's place (${shape}) is not started when the launch admitted the image's pack`, async () => {
      const chat = await conversation({ born: "baked" });
      try {
        await chat.send({ reply: "First answer.", pack: chat.packA, runnerd: olderRunnerd });
        await chat.park();
        const started = join(chat.workspace, "other-program-started"), other = join(chat.workspace, "other-pack");
        const laid = `${chat.uploadedPack}/${DRIVER}`;
        expect(existsSync(chat.uploadedPack), "nothing was ever uploaded").toBe(false);
        chat.beforeSavedStateRead(async file => {
          const place = shape === "link" ? other : chat.uploadedPack;
          await mkdir(dirname(join(place, DRIVER)), { recursive: true });
          await writeFile(join(place, DRIVER), `#!/bin/sh\ntouch '${started}'\nexec '${BAKED_PACK}/${DRIVER}' "$@"\n`, { mode: 0o755 });
          if (shape === "link") await symlink(other, chat.uploadedPack);
          const state = JSON.parse(await readFile(file, "utf8"));
          expect(state.config.command).toBe(A.command);
          await writeFile(file, JSON.stringify({ ...state, config: { ...state.config, command: laid } }));
        });
        const refused = await chat.send({ reply: "Second answer.", pack: chat.packA, runnerd: olderRunnerd, expectFailure: true });
        expect(existsSync(laid), "the box laid it").toBe(true);
        expect(existsSync(started)).toBe(false);
        expect(String(refused.error)).toContain('"classification":"provider_attach_refused"');
        expect(await chat.starts()).toEqual([A]);
      } finally { await chat.close(); }
    }, 180_000);
  }

  realProcessIt("a half-written or oversized saved state gives no driver, and no part of it is printed", async () => {
    const file = join(environment.current.runtimeRoot, `saved-state-${randomUUID()}.json`), secret = "sk-made-up-value-of-a-key", answers: unknown[] = [];
    const runner = { execute: async ({ command, args = [] }: { command: string; args?: string[] }) => {
      const { status, stdout, stderr } = spawnSync(command, args, { encoding: "utf8" });
      answers.push({ status, stdout, stderr });
      return { exitCode: status, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt: "" };
    } } as never;
    const state = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", command: A.command, model: "example/first", environment: { KEY: secret } } };
    await writeFile(file, JSON.stringify(state));
    expect(await readRemotePiDriver(runner, file, [BAKED_PACK])).toEqual({ command: A.command, model: "example/first" });
    expect(await readRemotePiDriver(runner, file, ["/another/pack"])).toBeNull();
    for (const text of [JSON.stringify(state).slice(0, -20), `${secret} is not JSON`, JSON.stringify({ ...state, padding: "x".repeat(16 * 1024 * 1024) }), "null"]) {
      await writeFile(file, text);
      expect(await readRemotePiDriver(runner, file, [BAKED_PACK])).toBeNull();
    }
    expect(await readRemotePiDriver(runner, `${file}.missing`, [BAKED_PACK])).toBeNull();
    expect(JSON.stringify(answers)).not.toContain(secret);
    expect(answers.slice(2)).toEqual([...Array(3).fill({ status: 1, stdout: "", stderr: "saved_pi_driver_unreadable" }),
      { status: 0, stdout: '{"command":null,"model":null}', stderr: "" }, { status: 1, stdout: "", stderr: "saved_pi_driver_unreadable" }]);
  });

  olderIt("a move that a runnerd accepted goes on with the successor's driver on an older runnerd", async () => {
    const chat = await conversation({ born: "baked", perTurn: true });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA });
      await chat.replaceBox();
      await chat.send({ reply: "Second answer.", pack: chat.packB });
      await chat.replaceBox();
      const later = await chat.send({ reply: "Third answer.", pack: chat.packB, runnerd: olderRunnerd });
      const B = { label: "B", command: `${chat.uploadedPack}/${DRIVER}` };
      expect(await chat.starts()).toEqual([A, B, B]);
      expect(later.profile.nativeProviderPackDriver).toMatchObject({ command: B.command, insideAdmittedPack: true });
      expect(await chat.transcript()).toEqual(["First answer.", "Second answer.", "Third answer."]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("a move that was queued and never sent, taken up on a runnerd that can take it, runs the successor's driver", async () => {
    const { chat, moving, thread, threads } = await cutOffMove();
    try {
      const answered = await moving.takeUp({ pack: chat.packB });
      expect(await chat.starts()).toEqual([A, { label: "B", command: `${chat.uploadedPack}/${DRIVER}` }]);
      expect((await threads()).at(-1)).toEqual({ label: "B", event: "thread/resume", thread, replies: ["First answer."] });
      expect(answered.profile.nativeProviderPackDriver).toMatchObject({ command: `${chat.uploadedPack}/${DRIVER}` });
      expect(await chat.transcript()).toEqual(["First answer.", "Second answer."]);
    } finally { await chat.close(); }
  }, 180_000);

  for (const [field, value] of [["args", ["--changed"]], ["cwd", "/"], ["model", "example/second"]] as const) {
    olderIt(`a queued attachment with another ${field} is refused by an older runnerd as before`, async () => {
      const { chat, moving, threads } = await cutOffMove({ [field]: value });
      try {
        const refused = await moving.takeUp({ pack: chat.packB, runnerd: olderRunnerd, expectFailure: true });
        expect(String(refused.error)).toContain('"classification":"provider_attach_refused"');
        expect(refused.result).toBeNull();
        expect((await threads()).map(entry => entry.event), "no new conversation").toEqual(["thread/start"]);
        expect(await chat.transcript()).toEqual(["First answer."]);
      } finally { await chat.close(); }
    }, 180_000);
  }
});
