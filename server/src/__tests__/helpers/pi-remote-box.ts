import { execFileSync, fork, spawn, spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { once } from "node:events";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readlinkSync } from "node:fs";
import { chmod, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import https from "node:https";
import { createConnection, type Socket } from "node:net";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { createServer, getCACertificates, setDefaultCACertificates } from "node:tls";
import { eq } from "drizzle-orm";
import { describe, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { boxCommandServer } from "./box-commands.fork.js";
import { boxRunner } from "./pi-box-runner.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, processAlive,
  waitForCondition } from "./native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary,
  PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "../../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../../services/native-runtime/native-execution-input.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork,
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

/** The mount arguments of a root of its own, optionally with a pack at the default path. */
function rootWith(bakedPack: string | null): string[] {
  const args: string[] = [];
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
/** A box has its own root, user and network. */
const boxArguments = (bakedPack: string | null) => ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net", ...rootWith(bakedPack)];
const boxSupported = process.platform === "linux" && spawnSync("bwrap", [...boxArguments(null), "true"]).status === 0
  && spawnSync("nsenter", ["--version"]).status === 0;
// A lane that requires this test sets PAPERCLIP_REQUIRE_BOX_NAMESPACE, so a missing bubblewrap fails instead of skipping.
export const suite = boxSupported || process.env.PAPERCLIP_REQUIRE_BOX_NAMESPACE ? describeEmbeddedPostgres : describe.skip;
/** A runnerd from before a run.attach could name a new driver command: today's build, but its build metadata doesn't list
 * what a run.attach may change. PAPERCLIP_TEST_OLDER_RUNNERD names a real one instead, for example one from the merge base. */
async function olderRunnerd(folder: string): Promise<string> {
  if (process.env.PAPERCLIP_TEST_OLDER_RUNNERD) return process.env.PAPERCLIP_TEST_OLDER_RUNNERD;
  const path = join(folder, "older-runnerd"), field = "piRunAttachCapabilities";
  if (existsSync(path)) return path;
  const program = await readFile(defaultCapabilityRunnerdBinary()), at = program.indexOf(field);
  if (at < 0) throw new Error(`runnerd doesn't hold ${field} in one piece`);
  // The field keeps its length and gets another name.
  program.write("no", at);
  await writeFile(path, program, { mode: 0o755 });
  const metadata = JSON.parse(execFileSync(path, ["--build-metadata"], { encoding: "utf8" }));
  expect(metadata).toHaveProperty("noRunAttachCapabilities");
  expect(metadata).not.toHaveProperty(field);
  return path;
}

/** A sealed Pi-only pack. Its driver knows its own label, its own models and nothing about any other pack. On a pack that
 * `raises`, each shell of a tool gives itself to the memory killer first. */
async function sealPack(root: string, input: { label: string; models: string[]; workspace: string; transcript: string; raises?: boolean; predecessor?: { digest: string; runtime: string } }) {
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
const transcript = ${JSON.stringify(input.transcript)};
require("node:fs").mkdirSync(require("node:path").dirname(transcript), { recursive: true });
const log = entry => appendFileSync(workspace + "/driver.jsonl", JSON.stringify({ label, pid: process.pid, ...entry }) + "\\n");
log({ event: "start", command: process.argv[2] });
if (process.env.PAPERCLIP_PI_READ_ONLY) log({ event: "read only", readOnly: process.env.PAPERCLIP_PI_READ_ONLY,
  disabled: JSON.parse(process.env.PAPERCLIP_PI_DISABLED_TOOLS), subagents: process.env.PAPERCLIP_PI_SUBAGENTS });
const shellStart = workspace + "/shell-start-" + label;
require("node:fs").writeFileSync(shellStart, ${JSON.stringify(input.raises ? "echo 1000 > /proc/self/oom_score_adj\n" : "")});
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", workspace + "/provider.json",
  "--terminal-result-file", workspace + "/result.json", "--durable-turn-ids"],
  { stdio: ["pipe", "pipe", "inherit"], env: { ...process.env, BASH_ENV: shellStart } });
// The protocol peer calls its one thread codex-thread-1. Pi transcripts
// use UUIDs; keep the mapping stable across both packs and controllers.
const piThread = "20000000-0000-4000-8000-000000000001";
const threads = new Map();
let model = null, text = null, finish = null;
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line.replaceAll("codex-thread-1", piThread));
  if (frame.result && threads.has(frame.id)) {
    const method = threads.get(frame.id);
    threads.delete(frame.id);
    if (method === "thread/start") appendFileSync(transcript, JSON.stringify({ type: "session", version: 3, id: frame.result.thread.id }) + "\\n");
    const history = readFileSync(transcript, "utf8").trim().split("\\n").map(entry => JSON.parse(entry));
    log({ event: method, thread: frame.result.thread.id, model, session: history[0].id, replies: history.slice(1).map(entry => entry.text) });
  }
  if (frame.method === "item/tool/call") {
    // The fixture model reads its answer once per process; each turn here has its own.
    const { request, ...answer } = JSON.parse(readFileSync(workspace + "/result.json", "utf8"));
    frame.params.arguments = answer;
    text = answer.summary;
    if (request) {
      finish = frame;
      process.stdout.write(JSON.stringify({ ...frame, id: "before-finish",
        params: { ...frame.params, ...request, callId: "before-finish" } }) + "\\n");
      return;
    }
  }
  if (frame.method === "turn/completed") {
    appendFileSync(transcript, JSON.stringify({ type: "message", role: "assistant", text }) + "\\n");
    log({ event: "reply", text });
  }
  process.stdout.write(JSON.stringify(frame) + "\\n");
});
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params, result } = JSON.parse(line);
  if (!method && id === "before-finish" && finish) {
    const receipt = JSON.parse(result.contentItems[0].text);
    const reply = receipt.result ?? receipt;
    log({ event: "tool", status: reply.status, error: receipt.error?.message ?? reply.data?.error ?? reply.error?.message });
    process.stdout.write(JSON.stringify(finish) + "\\n");
    finish = null;
    return;
  }
  if (method === "turn/start") log({ event: method, thread: params.threadId });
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
    runnerSourceRevision: "a".repeat(40), contractDigest: sha("contract"), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime, resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256,
    ...(input.predecessor ? { predecessors: [{ digest: input.predecessor.digest, piRuntimeSha256: input.predecessor.runtime }] } : {}) };
  const digest = sha(canonicalProviderPackJson(payload));
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload, digest }));
  return { root, digest, runtime: runtime.sha256 };
}

/** A running box. Its first process joins the box's own loopback to a socket outside, as a sandbox provider's router does. */
async function startBox(root: string, bakedPack: string | null, privatePids = false) {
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
  const init = spawn("bwrap", [...boxArguments(bakedPack), ...isolation, "--die-with-parent", "--", process.execPath, router],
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
  return { pid, commands, named: join(root, "named-commands.jsonl"), socket, async stop() {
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

type DriverEntry = { label: string; pid: number; event: string; command?: string; thread?: string; model?: string;
  session?: string; replies?: string[]; text?: string; status?: number; error?: string };

export function usePiBox() {
  const environment = nativeRestartFixture();

  /** One conversation in one box: born on pack A (baked into the box, or uploaded), with pack B sealed as A's successor.
   * With `ownPack` the box's image holds a pack C that the server doesn't have, and the server has A at the default path.
   * `raises` names the packs whose tools raise their own memory-killer score. */
  async function conversation(input: { born: "baked" | "uploaded"; provider?: string; separateController?: boolean; privatePids?: boolean; spool?: boolean;
    ownPack?: boolean; raises?: string }) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const first = await environment.seedRun(randomUUID());
    const { db, issueId, native, preparedProfile } = first;
    const workspace = join(runtimeRoot, first.runId), remoteCwd = join(workspace, "box");
    await mkdir(remoteCwd, { recursive: true });
    const sessionHash = hash(native.normalizedSessionId);
    const runnerState = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions", sessionHash, "runner");
    const transcriptPath = input.spool ? join(workspace, ".paperclip-pi-spool", sessionHash, "session.jsonl")
      : input.separateController ? join(runnerState, "pi-sessions", sessionHash, "session.jsonl") : join(workspace, "pi-session.jsonl");
    const pack = (label: string, models: string[], predecessor?: { digest: string; runtime: string }) => sealPack(join(workspace, "packs", label.toLowerCase()),
      { label, models, workspace, transcript: transcriptPath, raises: input.raises?.includes(label), predecessor });
    const packA = await pack("A", ["example/first"]);
    const packB = await pack("B", ["example/first", "example/second"], packA);
    const imagePack = input.ownPack ? await pack("C", ["example/first"]) : packA;
    const uploadedPack = join(remoteCwd, ".paperclip-runtime/paperclip-runner/provider-pack");
    const environmentId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: `Box ${first.runId}`, driver: "sandbox" });
    const box = await startBox(workspace, input.born === "baked" ? imagePack.root : null, input.privatePids);
    const tunnel = await ingress(workspace, box);
    const runner = boxRunner(box);
    const provider = input.provider ?? "test-container";
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Answer the person.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const logs: string[] = [];
    let turns = 0;

    /** The person's next message: one run of the conversation on the pack the environment maps now, or on the server's one pack. */
    const send = async (message: { request?: { tool: string; arguments: Record<string, unknown> }; beforeRun?: (runId: string) => Promise<void>;
      reply: string; pack: { root: string }; unmapped?: boolean; model?: string; olderRunnerd?: boolean; expectFailure?: boolean; planning?: boolean; configured?: Record<string, string> }) => {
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
      if (message.beforeRun) await message.beforeRun(runId);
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
        request: message.request, summary: message.reply, completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
          criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
          remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const leaseId = randomUUID();
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.environmentId, environmentId));
      await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId, status: "active",
        provider, providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind),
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
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", message.unmapped ? "" : JSON.stringify({ [environmentId]: message.pack.root }));
      const options = { execution, useRunnerd: true, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: message.olderRunnerd ? await olderRunnerd(workspace) : defaultCapabilityRunnerdBinary(),
        runnerRemoteProviderPackPath: input.ownPack ? BAKED_PACK : message.pack.root,
        runnerEnvironment: { PATH: process.env.PATH!, ...(message.configured ? { ...message.configured,
          PAPERCLIP_CONFIGURED_ENV_KEYS: JSON.stringify(Object.keys(message.configured).sort()) } : {}) }, runnerExecutionTarget: target, turnTimeoutMs: 30_000 };
      const onLog = async (stream: string, line: string) => { logs.push(`${stream}: ${line.trim().slice(0, 400)}`); };
      const firstController = async () => {
        // A server with a pack at the default path has a root of its own here, so that the machine's stays as it is.
        const program = input.ownPack ? ["bwrap", ...rootWith(packA.root), "--die-with-parent", "--", process.execPath] : [process.execPath];
        const child = fork(new URL("./pi-idle-controller.test-worker.ts", import.meta.url), [], {
          execPath: program[0], execArgv: [...program.slice(1), "--import", createRequire(import.meta.url).resolve("tsx")],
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
            child.send({ connectionString: environment.current.temporary.connectionString, pid: box.pid, commands: box.commands, named: box.named,
              url: tunnel.url, generation: providerLeaseId, options: { ...options, runnerExecutionTarget: { ...target, runner: undefined } } });
          });
        } finally {
          child.kill("SIGKILL");
          await exited;
        }
      };
      const outcome = await (turns === 1 && input.separateController ? firstController()
        : executePaperclipNativeSession({ ...options, db, onLog }))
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
    const named = async (name: string) => (await readFile(box.named, "utf8")).trim().split("\n")
      .map(line => JSON.parse(line) as { name: string; scores: boolean }).filter(command => command.name === name);
    /** For each Runner launch, in order: whether its command lowers the scores of the service manager and the Runner. */
    const launches = async () => (await named("paperclip-runner-launch")).map(command => command.scores);
    /** How often the server read a pack's driver in the box. */
    const driverReads = async () => (await named("paperclip-pi-driver")).length;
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
    return { db, issueId, agentId, companyId, server: environment.current.server!, packA, packB, uploadedPack, send, park, driverLog, starts, launches, driverReads, transcript, close,
      runner, runnerState, remoteCwd, transcriptPath, native, logs };
  }

  return conversation;
}
