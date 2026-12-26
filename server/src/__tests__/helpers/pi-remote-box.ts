import { execFileSync, fork, spawn, spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { once } from "node:events";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readlinkSync } from "node:fs";
import { chmod, mkdir, readFile, readdir, rm, writeFile } from "node:fs/promises";
import https from "node:https";
import { createConnection, type Socket } from "node:net";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { createServer, getCACertificates, setDefaultCACertificates } from "node:tls";
import { eq } from "drizzle-orm";
import { describe, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { boxCommandServer } from "./box-commands.fork.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { buildPaperclipRuntimeMcpServers } from "../../services/heartbeat/run-preparation.js";
import { boxRunner } from "./pi-box-runner.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agentWakeupRequests, completionContracts, environmentLeases, environments, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, processAlive,
  waitForCondition } from "./native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary,
  PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "../../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../../services/native-runtime/native-execution-input.js";
import { cancelNativeSession, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork,
  sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "../../services/native-runtime/native-session-resume.js";
import { prepareNativeHeartbeatRun } from "../../services/native-runtime/prepare-native-run.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { materializeAsset } from "../../services/native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../../services/native-runtime/runtime-context.test-fixture.js";

/**
 * Fork (pi_rpc): a kept Pi conversation that moves to a declared successor pack must run the successor's driver.
 * The real executor, a real runnerd over a TLS WebSocket, two sealed Pi packs and PostgreSQL. The box is a mount and
 * network namespace whose /opt/paperclip-runner/provider-pack is pack A, owned by the box's root and read-only, as in
 * a box image. Only the model behind each pack's driver is a fixture: the driver itself writes down its own path and process,
 * keeps the conversation's transcript, and refuses a model its pack does not list, as Pi does.
 */

export const BAKED_PACK = "/opt/paperclip-runner/provider-pack";
export const DRIVER = "dist/cli/pi-rpc-command.sh";
const hash = (value: string) => createHash("sha256").update(value).digest("hex");
const sha = (value: string) => `sha256:${hash(value)}`;

/** The mount arguments of a box with its own root, and optionally pack A baked into its image. */
function boxArguments(bakedPack: string | null, pagesRoot?: string): string[] {
  const args = ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net"];
  const mirror = (path: string) => {
    for (const entry of readdirSync(path, { withFileTypes: true })) {
      const source = join(path, entry.name);
      if (source === "/opt" || source === "/opt/paperclip-runner" || (pagesRoot && (source === "/opt/hindsight-pages" || source === "/home"))) continue;
      if (entry.isSymbolicLink()) args.push("--symlink", readlinkSync(source), source);
      else if (entry.isDirectory()) args.push("--dev-bind-try", source, source);
    }
  };
  mirror("/");
  args.push("--dir", "/opt");
  if (existsSync("/opt")) mirror("/opt");
  args.push("--dir", "/opt/paperclip-runner");
  if (bakedPack) args.push("--ro-bind", bakedPack, BAKED_PACK);
  // Never let the publisher see the host's pages, home link or process table.
  if (pagesRoot) {
    args.push("--tmpfs", "/opt/hindsight-pages", "--tmpfs", "/home", "--dir", "/home/user");
    for (const file of [process.execPath, fakeCodexAppServer, defaultCapabilityRunnerdBinary()])
      if (file.startsWith("/home/")) args.push("--ro-bind", file, file);
    if (pagesRoot.startsWith("/home/")) args.push("--bind", pagesRoot, pagesRoot);
  }
  return [...args, "--remount-ro", "/"];
}
const boxSupported = process.platform === "linux" && spawnSync("bwrap", [...boxArguments(null), "true"]).status === 0
  && spawnSync("nsenter", ["--version"]).status === 0;
// A lane that requires this test sets PAPERCLIP_REQUIRE_BOX_NAMESPACE, so a missing bubblewrap fails instead of skipping.
export const suite = boxSupported || process.env.PAPERCLIP_REQUIRE_BOX_NAMESPACE ? describeEmbeddedPostgres : describe.skip;
/** An older runnerd to run against this server, for example one built from the merge base. */
export const olderRunnerd = process.env.PAPERCLIP_TEST_OLDER_RUNNERD;

/** A sealed Pi-only pack. Its driver knows its own label, its own models and nothing about any other pack. */
async function sealPack(root: string, input: { label: string; models: string[]; workspace: string; transcript: string; predecessor?: { digest: string; runtime: string } }) {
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
const { appendFileSync, existsSync, readFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const label = ${JSON.stringify(input.label)}, models = ${JSON.stringify(input.models)}, workspace = ${JSON.stringify(input.workspace)};
const transcript = ${JSON.stringify(input.transcript)};
require("node:fs").mkdirSync(require("node:path").dirname(transcript), { recursive: true });
const log = entry => appendFileSync(workspace + "/driver.jsonl", JSON.stringify({ label, pid: process.pid, ...entry }) + "\\n");
log({ event: "start", command: process.argv[2] });
if (process.env.PAPERCLIP_PI_READ_ONLY) log({ event: "read only", readOnly: process.env.PAPERCLIP_PI_READ_ONLY,
  disabled: JSON.parse(process.env.PAPERCLIP_PI_DISABLED_TOOLS), subagents: process.env.PAPERCLIP_PI_SUBAGENTS });
// What the agent itself finds in its pages folder as its turn begins.
const pagesSeen = () => { try { return require("node:fs").readdirSync("/home/user/hindsight-pages/pages", { recursive: true }).map(String).sort(); } catch { return []; } };
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", workspace + "/provider.json",
  "--terminal-result-file", workspace + "/result.json", "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
// The protocol peer calls its one thread codex-thread-1. Pi transcripts
// use UUIDs; keep the mapping stable across both packs and controllers.
const piThread = "20000000-0000-4000-8000-000000000001";
const threads = new Map();
let model = null, text = null;
const relay = line => {
  const frame = JSON.parse(line.replaceAll("codex-thread-1", piThread));
  // The model is still at work while the test holds its turn open.
  if (frame.method === "turn/completed" && existsSync(workspace + "/turn-held")) return void setTimeout(relay, 10, line);
  if (frame.result && threads.has(frame.id)) {
    const method = threads.get(frame.id);
    threads.delete(frame.id);
    if (method === "thread/start") appendFileSync(transcript, JSON.stringify({ type: "session", version: 3, id: frame.result.thread.id }) + "\\n");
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
};
createInterface({ input: child.stdout }).on("line", relay);
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "turn/start") log({ event: method, thread: params.threadId, input: JSON.stringify(params.input), pages: pagesSeen() });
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
  child.stdin.write(line.replaceAll(piThread, "codex-thread-1") + "\\n");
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
async function startBox(root: string, bakedPack: string | null, privatePids = false, pages = false) {
  const socket = join(root, "ingress.sock"), router = join(root, "router.cjs");
  const commands = privatePids ? join(root, "run.sock") : undefined;
  await writeFile(router, `
const { createConnection, createServer } = require("node:net");
${commands ? boxCommandServer(commands) : ""}
createServer(outer => {
  const inner = createConnection({ host: "127.0.0.1", port: ${PAPERCLIP_RUNNER_INGRESS_PORT} });
  for (const end of [outer, inner]) end.on("error", () => { outer.destroy(); inner.destroy(); });
  outer.pipe(inner).pipe(outer);
}).listen(${JSON.stringify(socket)}, () => console.log(process.pid));
`);
  const isolation = privatePids ? ["--unshare-pid", "--proc", "/proc", "--info-fd", "3"] : [];
  const init = spawn("bwrap", [...boxArguments(bakedPack, pages ? root : undefined), ...isolation, "--die-with-parent", "--", process.execPath, router],
    { stdio: ["ignore", "pipe", "inherit", "pipe"] });
  // The router announces readiness with its in-box PID. Teardown needs
  // the outer PID of the namespace owner, from bwrap itself.
  // It writes them in more than one piece.
  let info = "";
  const outer = privatePids ? new Promise<number>(resolve => (init.stdio[3] as Readable).on("data", piece => {
    info += piece;
    if (info.includes("}")) resolve(JSON.parse(info)["child-pid"]);
  })) : null;
  const routerPid = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout!.setEncoding("utf8").once("data", line => resolve(Number(line)));
  });
  const pid = outer ? await outer : routerPid;
  return { pid, commands, socket, async stop() {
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

type DriverEntry = { input?: string; pages?: string[]; label: string; pid: number; event: string; command?: string; thread?: string; model?: string;
  session?: string; replies?: string[]; text?: string };

export function usePiBox() {
  const environment = nativeRestartFixture();

  /** One conversation in one box: born on pack A (baked into the box, or uploaded), with pack B sealed as A's successor. */
  async function conversation(input: { born: "baked" | "uploaded"; provider?: string; separateController?: boolean; privatePids?: boolean; spool?: boolean; apps?: "live" | "fixed"; freshControllers?: boolean }) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const first = await environment.seedRun(randomUUID());
    const { db, issueId, native, preparedProfile } = first;
    const workspace = join(runtimeRoot, first.runId), remoteCwd = join(workspace, "box");
    await mkdir(remoteCwd, { recursive: true });
    const sessionHash = hash(native.normalizedSessionId);
    const runnerState = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions", sessionHash, "runner");
    const transcriptPath = input.spool ? join(workspace, ".paperclip-pi-spool", sessionHash, "session.jsonl")
      : input.separateController ? join(runnerState, "pi-sessions", sessionHash, "session.jsonl") : join(workspace, "pi-session.jsonl");
    const packA = await sealPack(join(workspace, "packs/a"), { label: "A", models: ["example/first"], workspace, transcript: transcriptPath });
    const packB = await sealPack(join(workspace, "packs/b"), { label: "B", models: ["example/first", "example/second"], workspace, transcript: transcriptPath,
      predecessor: packA });
    const uploadedPack = join(remoteCwd, ".paperclip-runtime/paperclip-runner/provider-pack");
    const environmentId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Box ${first.runId}`, driver: "sandbox" });
    const box = await startBox(workspace, input.born === "baked" ? packA.root : null, input.privatePids || !!input.apps, !!input.apps);
    const tunnel = await ingress(workspace, box);
    let credentialInCommand = false;
    const runner = boxRunner(box, input.apps ? request => {
      credentialInCommand ||= /pcgt_[\da-f-]{36}\./.test(JSON.stringify(request));
    } : undefined);
    const provider = input.provider ?? "test-container";
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    if (input.apps === "fixed") vi.stubEnv("PAPERCLIP_API_URL", environment.current.apiUrl);
    const gateway = input.apps ? createToolGatewayService(db, { toolActionSigningSecret: randomUUID() }) : null;
    if (gateway) registerAssignedMcpGateway(db, gateway);
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Answer the person.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const logs: string[] = [];
    let turns = 0, currentRunId = first.runId;

    /** The person's next message: one run of the conversation on the pack the environment maps now. */
    const send = async (message: { commentId?: string; wokenBy?: "user" | "agent" | "system"; reply: string; pack: { root: string }; model?: string; runnerd?: string; expectFailure?: boolean; planning?: boolean; configured?: Record<string, string>; person?: string;
      /** The model goes on until an event of this kind is out, instead of ending its turn at once. */
      until?: string }) => {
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
      if (message.person) await db.update(heartbeatRuns).set({ responsibleUserId: message.person }).where(eq(heartbeatRuns.id, runId));
      currentRunId = runId;
      const [bound] = await db.select({ id: heartbeatRuns.completionContractId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contracts = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const contract = contracts.find(row => row.id === bound?.id) ?? contracts[0]!;
      const [fixed] = input.apps === "fixed" ? await buildPaperclipRuntimeMcpServers({
        db, agent: { id: agentId, companyId, name: "Reader" }, runId,
      }) : [];
      if (input.apps === "fixed" && !fixed) throw new Error("Missing runtime gateway");
      if (gateway) {
        const digest = fixed ? fixed.connectionId.slice("assignment:".length) : hash("paperclip.live-apps.v1");
        runtimeContext.mcp = fixed ? { assignmentSetId: "sha256:" + digest, digest, bindingId: "native-mcp:" + runId }
          : { assignmentSetId: "paperclip.live-apps.v1", digest, bindingId: null };
        runtimeContext.connectionInstructions = await gateway.resolveConnectionInstructionsForRun({ companyId, agentId, runId }) ?? undefined;
        runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
      }
      let taskPrompt = "Answer the person.";
      if (message.commentId) {
        const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, message.commentId));
        taskPrompt = comment!.body;
        const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", runId,
          requestedByActorType: message.wokenBy ?? comment!.authorType, status: "claimed" }).returning();
        await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, contextSnapshot: { issueId, wakeReason: "issue_commented",
          wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] } }).where(eq(heartbeatRuns.id, runId));
      }
      const request = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: message.model ?? "example/first",
        issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: message.planning ? "planning" : "standard" },
        ...(message.planning ? { executionMode: "plan" as const, planningContext: { documentId: null, baseRevisionId: null, baseRevisionNumber: 0,
          markdown: "", sha256: hash(""), reviewContext: {} } } : {}),
        taskPrompt, workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: buildNativeCompletionContract(issue!, { revision: contract.revision }) } });
      // Admission takes the conversation's saved provider session from its last run, as the heartbeat does.
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const { execution, checkpoint } = buildNativeExecutionWithCheckpoint({ normalizedSessionId: native.normalizedSessionId,
        executionTargetKind: "remote", buildExecution: () => request, toolRefreshOnResume: input.apps === "live",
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
        provider, providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind, { liveApps: input.apps === "live" }),
        nativeToolRefreshOnResume: input.apps === "live",
        ...(checkpoint ? { sessionCheckpoint: checkpoint } : {}) } }).where(eq(heartbeatRuns.id, runId));
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: provider,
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
      const options = { execution, useRunnerd: true, toolRefreshOnResume: input.apps === "live", runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: message.runnerd ?? defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: message.pack.root,
        runnerEnvironment: { PATH: process.env.PATH!,
          ...(fixed ? { PAPERCLIP_NATIVE_MCP_NAME: fixed.name, PAPERCLIP_NATIVE_MCP_URL: fixed.url, PAPERCLIP_NATIVE_MCP_TOKEN: fixed.token } : {}),
          ...(message.configured ? { ...message.configured,
          PAPERCLIP_CONFIGURED_ENV_KEYS: JSON.stringify(Object.keys(message.configured).sort()) } : {}) }, runnerExecutionTarget: target, turnTimeoutMs: 30_000 };
      const onLog = async (stream: string, line: string) => { logs.push(`${stream}: ${line.trim().slice(0, 400)}`); };
      const firstController = async () => {
        const child = fork(new URL("./pi-idle-controller.test-worker.ts", import.meta.url), [], {
          execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
          env: { ...process.env, NODE_EXTRA_CA_CERTS: join(workspace, "test.crt"), TSX_DISABLE_CACHE: "1" },
          timeout: 120_000,
        });
        const exited = once(child, "exit");
        try {
          return await new Promise<Awaited<ReturnType<typeof executePaperclipNativeSession>>>((resolve, reject) => {
            child.once("error", reject);
            child.once("exit", code => reject(new Error(`first controller exited ${code}`)));
            child.on("message", frame => {
              const item = frame as { line?: string; result?: Awaited<ReturnType<typeof executePaperclipNativeSession>>; error?: string };
              if (item.line) void onLog("prior", item.line);
              if (item.error) reject(new Error(item.error));
              if (item.result) resolve(item.result);
            });
            child.send({ connectionString: environment.current.temporary.connectionString, pid: box.pid, commands: box.commands,
              url: tunnel.url, generation: providerLeaseId, options: { ...options, runnerExecutionTarget: { ...target, runner: undefined } } });
          });
        } finally {
          child.kill("SIGKILL");
          await exited;
        }
      };
      const events: { eventType: string; payload?: Record<string, unknown> }[] = [];
      const turnHeld = join(workspace, "turn-held");
      if (message.until) await writeFile(turnHeld, "");
      const outcome = await (input.freshControllers || turns === 1 && input.separateController ? firstController()
        : executePaperclipNativeSession({ ...options, db, onLog,
          onEvent: input.apps ? async event => {
            events.push(event);
            if (event.eventType === message.until) await rm(turnHeld, { force: true });
          } : undefined }))
        .then(result => ({ result, error: null }), (error: unknown) => ({ result: null, error }));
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
      return { runId, events, ...outcome, profile: row!.runnerProfileJson as Record<string, any> };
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
    const transcript = async () => (await readFile(transcriptPath, "utf8")).trim().split("\n")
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
    return { db, issueId, companyId, agentId, firstRunId: first.runId, stop: () => cancelNativeSession(first.runId, "Stop"),
      stopCurrent: () => cancelNativeSession(currentRunId, "Stop"), currentRun: () => currentRunId,
      credentialInCommand: () => credentialInCommand, packA, packB, uploadedPack, send, park, driverLog, starts, transcript, close,
      runner, runnerState, remoteCwd, transcriptPath, native, logs };
  }

  return conversation;
}
