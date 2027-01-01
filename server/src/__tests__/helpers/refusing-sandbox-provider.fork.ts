// Fork: a stand-in sandbox provider at the plug-in worker's RPC edge. Everything on this side of that edge is the
// product: queue, leases, workspace, executor, Runner, controller journal and saves. The boxes are real too: each has
// its own network namespace, files and runnerd. The provider can refuse one named file transfer, as it does with 429.
import { execFileSync, fork, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, readlinkSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { chmod, cp, mkdir, readFile, readdir, rename, rm, stat, writeFile } from "node:fs/promises";
import https from "node:https";
import { createConnection, type Socket } from "node:net";
import { dirname, join } from "node:path";
import { createServer, getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, asc, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { environmentSyncErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, authUsers, companies, companyMemberships, completionContracts, createDb, environments, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, plugins, principalPermissionGrants, type Db } from "@paperclipai/db";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { closeWarmNativeSessionsForEnvironment, sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { resolveManagedInstructionsRoot } from "../../services/agent-instructions.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { crossProcessServer } from "./cross-process-server.fork.js";
import { fakeCodexAppServer, type nativeRestartFixture } from "./native-restart.js";

const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const DRIVER = "dist/cli/pi-rpc-command.sh";
export const PROVIDER = "boat";

/** Where every box keeps its files, as seen from inside it: the same path in each box, as a provider's boxes have. */
const HOME = "/box";
/** The mounts of a box: the host's own files, its own directory at HOME, and a network of its own. */
function boxArguments(files?: string): string[] {
  const args = ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net"];
  for (const entry of readdirSync("/", { withFileTypes: true })) {
    const source = join("/", entry.name);
    if (entry.isSymbolicLink()) args.push("--symlink", readlinkSync(source), source);
    else if (entry.isDirectory()) args.push("--dev-bind-try", source, source);
  }
  if (files) args.push("--dir", HOME, "--bind", files, HOME);
  return [...args, "--remount-ro", "/"];
}
export const boxSupported = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary())
  && spawnSync("bwrap", [...boxArguments(), "true"]).status === 0 && spawnSync("nsenter", ["--version"]).status === 0;

/** A sealed Pi pack. Only the model behind its driver is a stand-in: it keeps its conversation in the Runner's own
 * state directory, so an old conversation opens in a new box only when its files came along. */
async function sealPack(root: string, shared: string, previous?: string) {
  const artifact = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o755 });
    return { path, sha256: sha(text) };
  };
  const nodeCommand = await artifact("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`);
  // The same model behind a Codex program, which the server copies into the box on its own.
  await artifact("codex", `#!/bin/sh\n[ "$1" = --version ] && { echo "codex-cli 0.1.0"; exit 0; }\n`
    + `exec '${process.execPath}' '${join(root, "dist/cli/pi-app-server-proxy.cjs")}'\n`);
  const productionLock = await artifact("pnpm-lock.yaml", "lockfileVersion: '9.0'\n");
  await artifact(DRIVER, `#!/bin/sh\nexec '${process.execPath}' "$(dirname "$0")/pi-app-server-proxy.cjs" "$0"\n`);
  const piProxy = await artifact("dist/cli/pi-app-server-proxy.cjs", `
${previous ? "// Successor driver.\n" : ""}const { spawn } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } = require("node:fs");
const { basename, dirname } = require("node:path");
const { createInterface } = require("node:readline");
const shared = ${JSON.stringify(shared)};
const log = entry => appendFileSync(shared + "/model.jsonl", JSON.stringify(entry) + "\\n");
const runtime = process.env.PAPERCLIP_PI_RUNTIME_DIR, asPi = runtime && existsSync(shared + "/as-pi");
const home = runtime ? runtime + "/pi-sessions/" + (asPi ? basename(dirname(runtime)) : "model") : process.env.CODEX_HOME + "/sessions/model", transcript = home + "/session.jsonl";
mkdirSync(home, { recursive: true, mode: 0o700 });
const lines = () => existsSync(transcript) ? readFileSync(transcript, "utf8").trim().split("\\n").map(line => JSON.parse(line)) : [];
const write = entry => appendFileSync(transcript, JSON.stringify(entry) + "\\n");
const endless = existsSync(shared + "/hold-reply"); if (endless) renameSync(shared + "/hold-reply", shared + "/reply-held");
// As in cut-line-refusing-sandbox-provider: a new Pi process inherits the conversation, not the running turn.
const state = home + "/provider.json";
const saved = existsSync(state) ? JSON.parse(readFileSync(state, "utf8")) : null;
let lost = saved?.activeTurnId;
if (lost) writeFileSync(state, JSON.stringify({ ...saved, activeTurnId: null }));
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", state,
  ...(endless ? ["--hold-turn"] : ["--terminal-result-file", shared + "/result.json"]), "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
// The stand-in server knows one name for its conversation. The model's own name is in the transcript.
let thread = lines()[0]?.id, cut = false, atWork = false, stopping = false;
// Who is at work leaves a trace, as a program does that writes into the folder.
setInterval(() => { if (atWork) appendFileSync(shared + "/at-work", Date.now() + "\\n"); }, 250).unref();
// The child waits for its finish call's reply. While it waits, the model can call a tool in that same turn.
let modelCall;
// Pi has one name for its conversation, in its file and in every answer.
const send = frame => process.stdout.write((asPi ? JSON.stringify(frame).replaceAll("codex-account-session", thread) : JSON.stringify(frame))
  .replaceAll("codex-thread-1", thread) + "\\n");
// Told of a file with an earlier conversation, it opens that in the same turn, before it answers. It waits a minute for one that is still to come.
let told, toldUntil;
createInterface({ input: child.stdout }).on("line", line => answer(JSON.parse(line)));
function answer(frame) {
  if (lost && frame.result?.thread?.turns) frame.result.thread.turns = [{ id: lost, status: "failed",
    error: { code: "provider_turn_lost_on_restore", recoverable: true } }];
  // The program begins a turn for a new goal, also while one is running. Codex doesn't.
  if (frame.method === "turn/started" && frame.params.turn.id === "provider-goal-turn-1") return;
  if (told && frame.method === "item/tool/call") {
    if (!existsSync(told) && Date.now() < toldUntil) return setTimeout(() => answer(frame), 25);
    log({ event: "opened", thread, text: existsSync(told) ? readFileSync(told, "utf8") : undefined });
    told = undefined;
  }
  if (frame.method === "item/tool/call" && existsSync(shared + "/hold-answer")) {
    if (existsSync(shared + "/call.json")) {
      renameSync(shared + "/call.json", shared + "/called.json");
      const call = JSON.parse(readFileSync(shared + "/called.json", "utf8"));
      modelCall = "model-call-" + randomUUID();
      process.stdout.write(JSON.stringify({ id: modelCall, method: "item/tool/call",
        params: { threadId: thread, turnId: frame.params.turnId, callId: modelCall, ...call } }) + "\\n");
    }
    return setTimeout(() => answer(frame), 25);
  }
  if (cut && frame.method === "item/tool/call") {
    child.stdin.write(JSON.stringify({ id: frame.id, result: { success: false, contentItems: [] } }) + "\\n");
    return;
  }
  if (cut && frame.method === "turn/completed") {
    frame.params.turn.status = cut;
    cut = false;
    send(frame);
    return;
  }
  // An endless turn says nothing more after its start, until it is told to stop.
  if (stopping && frame.method === "turn/completed") {
    atWork = stopping = false;
    frame.params.turn.status = "interrupted";
    send(frame);
    return;
  }
  if (atWork && frame.method && frame.method !== "turn/started") return;
  if (frame.method === "item/tool/call") {
    // Provider RPCs refresh result.json. A held turn's own answer is for this call only.
    const custom = existsSync(shared + "/answer.json");
    if (custom) renameSync(shared + "/answer.json", shared + "/answered.json");
    frame.params.arguments = JSON.parse(readFileSync(shared + (custom ? "/answered.json" : "/result.json"), "utf8"));
  }
  // The fake server normally emits a progress preview, not a publishable final answer.
  if (frame.method === "item/completed" && frame.params.item.type === "agentMessage" && existsSync(shared + "/final")) {
    frame.params.item.phase = "final_answer";
    frame.params.item.text = readFileSync(shared + "/final", "utf8");
  }
  if (frame.method === "turn/completed") {
    write({ type: "message", message: { role: "assistant", content: "Checked." } });
    appendFileSync(shared + "/answers", "answer\\n");
  }
  send(frame);
}
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (modelCall && id === modelCall) { modelCall = undefined; return; }
  if (method === "thread/start" || method === "turn/start") lost = null;
  if (method === "turn/steer") {
    log({ event: "steer", thread, text: JSON.stringify(params.input) });
    process.stdout.write(JSON.stringify({ id, ...(existsSync(shared + "/refuse-steer")
      ? { error: { code: -32000, message: readFileSync(shared + "/refuse-steer", "utf8") } } : { result: { turnId: params.expectedTurnId } }) }) + "\\n");
    return;
  }
  if (method === "thread/start") {
    if (existsSync(shared + "/hold-next-start")) {
      renameSync(shared + "/hold-next-start", shared + "/start-held");
      return;
    }
    thread = "talk-" + randomUUID();
    write({ type: "session", version: 3, id: thread });
    log({ event: "start", thread });
  }
  if (method === "thread/resume") {
    log({ event: "resume", thread: params.threadId });
    if (existsSync(shared + "/hold-next-resume")) {
      renameSync(shared + "/hold-next-resume", shared + "/held");
      return;
    }
    if (params.threadId !== thread) {
      const message = "pi_startup_refused: Pi requires a settled, complete owned session identity";
      process.stdout.write(JSON.stringify({ id, error: { code: -32000, message, data: { providerFailure: { schema: "paperclip.provider-failure.v1",
        provider: "pi_rpc", phase: "startup", category: "unknown", retryability: "unknown", message } } } }) + "\\n");
      return;
    }
  }
  if (method === "turn/start") {
    const text = JSON.stringify(params.input), before = lines().filter(entry => entry.message?.role === "user").length;
    write({ type: "message", message: { role: "user", content: text } });
    log({ event: "turn", thread, text, before });
    told = asPi ? /\\/[\\w./-]*\\/paperclip-earlier\\/[\\w./-]+?\\.jsonl/.exec(text)?.[0] : undefined;
    toldUntil = Date.now() + 60_000;
    atWork = existsSync(shared + "/endless");
    if (existsSync(shared + "/write-month")) {
      renameSync(shared + "/write-month", shared + "/month-written");
      if (!process.cwd().startsWith("/box/")) throw new Error("not in a disposable box");
      appendFileSync("month.txt", "March");
    }
    if (existsSync(shared + "/cut-next-turn")) {
      renameSync(shared + "/cut-next-turn", shared + "/turn-cut");
      cut = readFileSync(shared + "/turn-cut", "utf8");
    }
    if (existsSync(shared + "/hold-next-turn")) {
      renameSync(shared + "/hold-next-turn", shared + "/turn-held");
      return;
    }
  }
  if (method === "turn/interrupt" && atWork) stopping = true;
  child.stdin.write((thread ? line.replaceAll(thread, "codex-thread-1") : line) + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
  const piExecutable = await artifact("pi-runtime/cli.js", "// Pi\n");
  await artifact("pi-resources/addon.js", "// resources\n");
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const prior = previous && JSON.parse(await readFile(join(previous, "provider-pack.json"), "utf8"));
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    ...(prior ? { predecessors: [{ digest: prior.digest, piRuntimeSha256: prior.payload.pi_rpc.runtime.sha256 }] } : {}),
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256 };
  const digest = sha(canonicalProviderPackJson(payload));
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload, digest }));
  if (previous) {
    await mkdir(`${root}.archives`);
    const path = `${root}.archives/overlay.tar.zst`;
    execFileSync("tar", ["--zstd", "-cf", path, "-C", root, "."]);
    const bytes = await readFile(path);
    await writeFile(`${root}.archive.json`, JSON.stringify({ schema: "paperclip-runner/provider-pack-archive/v2",
      encoding: "tar+zstd", providerPackDigest: digest, files: [],
      overlay: { bytes: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex") } }));
  }
  return root;
}

/** Everything that runs on the network of this box: a stop leaves nothing alive, and keeps the files. */
function killAll(pid: number) {
  const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
  const own = network(pid);
  if (!own || own === network(process.pid)) return;
  for (const id of readdirSync("/proc")) if (/^\d+$/.test(id) && Number(id) !== pid && network(id) === own) {
    try { process.kill(Number(id), "SIGKILL"); } catch { /* already gone */ }
  }
}

/** As a provider that keeps the memory: nothing runs, and everything goes on when the box wakes. */
function freezeAll(pid: number, freeze: boolean) {
  const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
  const own = network(pid);
  if (!own || own === network(process.pid)) return;
  for (const id of readdirSync("/proc")) if (/^\d+$/.test(id) && Number(id) !== pid && network(id) === own) {
    try { process.kill(Number(id), freeze ? "SIGSTOP" : "SIGCONT"); } catch { /* already gone */ }
  }
}

/** The Runners alive on the network of this box. A frozen one does nothing. */
function runnersOf(pid: number): number {
  const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
  const own = network(pid);
  return !own || own === network(process.pid) ? 0 : readdirSync("/proc").filter(id => /^\d+$/.test(id) && network(id) === own
    && (() => { try { return readFileSync(`/proc/${id}/cmdline`, "utf8").split("\0")[0]!.endsWith("paperclip-runnerd")
      && !/^State:\tT/m.test(readFileSync(`/proc/${id}/status`, "utf8")); } catch { return false; } })()).length;
}

async function startBox(root: string, tls: { key: Buffer; cert: Buffer }, answers: () => boolean, cutOff: () => boolean, bootsAnew: () => boolean) {
  const files = join(root, "files"), tmp = join(root, "tmp"), bootId = join(root, "boot-id"), kernelBootId = "/proc/sys/kernel/random/boot_id";
  for (const folder of [files, tmp]) await mkdir(folder, { recursive: true });
  await writeFile(bootId, readFileSync(kernelBootId));
  const socket = join(root, "in.sock"), router = join(root, "router.cjs");
  await writeFile(router, `
const { createConnection, createServer } = require("node:net");
createServer(outer => {
  const inner = createConnection({ host: "127.0.0.1", port: ${PAPERCLIP_RUNNER_INGRESS_PORT} });
  for (const end of [outer, inner]) end.on("error", () => { outer.destroy(); inner.destroy(); });
  outer.pipe(inner).pipe(outer);
}).listen(${JSON.stringify(socket)}, () => console.log(process.pid));
`);
  const init = spawn("bwrap", [...boxArguments(files), "--ro-bind", bootId, kernelBootId, "--die-with-parent", "--", process.execPath, router], { stdio: ["ignore", "pipe", "inherit"] });
  const pid = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout.setEncoding("utf8").once("data", line => resolve(Number(line)));
  });
  const sockets = new Set<Socket>();
  const server = createServer(tls, outer => {
    if (!answers()) {
      // The connection stands and nothing behind it speaks, as while the Runner still waits for its files.
      sockets.add(outer.on("error", () => outer.destroy()).on("close", () => sockets.delete(outer)).resume());
      return;
    }
    const inner = createConnection(socket);
    for (const end of [outer, inner]) {
      sockets.add(end);
      end.on("close", () => sockets.delete(end));
      end.on("error", () => { outer.destroy(); inner.destroy(); });
    }
    outer.pipe(inner).pipe(outer);
    // What the Runner says still arrives. Once cut off, nothing more reaches it.
    inner.on("data", () => { if (cutOff()) outer.unpipe(inner).resume(); });
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("No ingress port");
  /** The host's path of a file named as the box names it. */
  const outside = (path: string) => path === HOME || path.startsWith(`${HOME}/`) ? join(files, path.slice(HOME.length)) : path;
  return { pid, tmp, outside, url: `wss://127.0.0.1:${address.port}`, halt: () => { killAll(pid); if (bootsAnew()) writeFileSync(bootId, `${randomUUID()}\n`); }, freeze: (on: boolean) => freezeAll(pid, on), runners: () => runnersOf(pid), async stop() {
    killAll(pid);
    for (const end of sockets) end.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
    const stopped = new Promise(resolve => init.once("close", resolve));
    try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
    await stopped;
  } };
}
type Box = Awaited<ReturnType<typeof startBox>>;
type Transfer = { providerLeaseId: string; direction: "in" | "out"; from: string; to: string; at: number; refused: boolean };

/** Boat's own words, as its plug-in reports a transfer its storage answered with 429. It keeps no HTTP status. */
export const refusal = (direction: "in" | "out", retryAfterMs?: number) => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
  ...(retryAfterMs !== undefined ? { data: environmentSyncErrorData({ status: 429, retryAfterMs }) } : {}),
  message: `Boat signed ${direction === "in" ? "upload" : "download"} failed: the transfer was refused` });

/** Saved files and conversations live in object storage, so a new box can open what an earlier one saved.
 * One store for the whole file: the product keeps its first run-log writer for the life of the process. */
export function objectStorage(fixture: ReturnType<typeof nativeRestartFixture>) {
  const storage = createMaintenanceS3Boundary();
  beforeAll(async () => {
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    const address = storage.server.address();
    if (!address || typeof address === "string") throw new Error("No object storage port");
    for (const [name, value] of Object.entries({ DATABASE_URL: fixture.current.temporary.connectionString, PAPERCLIP_STORAGE_PROVIDER: "s3",
      PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${address.port}`,
      PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture" })) vi.stubEnv(name, value);
  });
  afterAll(async () => {
    vi.unstubAllEnvs();
    await new Promise<void>(resolve => { storage.server.close(() => resolve()); storage.server.closeAllConnections(); });
    expect(storage.snapshot().errors).toEqual([]);
  });
}

export async function refusingSandboxTask(fixture: ReturnType<typeof nativeRestartFixture>, options: {
  agentFiles?: boolean; ownCompany?: boolean; codex?: boolean;
  /** Install the case's own workers instead of starting a second coordinator on the same database. */
  startServer?: typeof crossProcessServer;
} = {}) {
  const { runtimeRoot, temporary } = fixture.current;
  const db = createDb(temporary.connectionString) as unknown as Db;
  // STOP verifies every lease in the company, but this provider only knows this case's boxes.
  const companyId = options.ownCompany ? randomUUID() : fixture.current.companyId;
  if (options.ownCompany) await db.insert(companies).values({ id: companyId, name: "Sandbox task",
    issuePrefix: `BOX${companyId.slice(0, 8).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
  const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), pluginId = randomUUID(), environmentId = randomUUID();
  const root = join(runtimeRoot, issueId.slice(0, 8)), shared = join(root, "model");
  await mkdir(shared, { recursive: true });
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", join(root, "k"), "-out", join(root, "c"),
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const tls = { key: await readFile(join(root, "k")), cert: await readFile(join(root, "c")) };
  const authorities = getCACertificates("default"), agent = https.globalAgent;
  setDefaultCACertificates([...authorities, tls.cert.toString("utf8")]);
  https.globalAgent = new https.Agent({ ca: [...authorities, tls.cert.toString("utf8")] });
  await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true, enableIsolatedWorkspaces: true, remoteWorkspaceStorageEnabled: true });
  const pack = await sealPack(join(root, "pack"), shared);
  // A finished warm turn is saved while its box stays up, so the run before always has a current save.
  vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
  vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "controller"));
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", pack);
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_BINARY_PATH", defaultCapabilityRunnerdBinary());
  vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_CODEX_PATH", options.codex ? join(pack, "codex") : "");

  const boxes = new Map<string, Box>(), transfers: Transfer[] = [];
  let made = 0, ownTmp = false;
  /** Decides each transfer. True refuses it. */
  const provider: { refuse: (transfer: Omit<Transfer, "at" | "refused">) => boolean | Promise<boolean>;
    /** Whether a Runner in a box answers a new connection. */
    answers: (providerLeaseId: string) => boolean;
    /** A destroy only stops the box and says so, as Boat's plug-in does. */
    destroyOnlyStops?: boolean;
    /** True: the provider answers a destroy with an error, and the box runs on. */
    destroyRefused?: () => boolean;
    /** Asked at each word of a Runner. True: from then on nothing of the server reaches it. */
    cutOff?: () => boolean;
    /** A release stops the box and says so, as the real provider does. */
    stopsAtRelease?: boolean;
    /** A stopped box comes back with a new boot, as a real one does. */
    bootsAnew?: boolean;
    /** Named reboot with the whole disk back, as reported on inspection. */
    rebootedAt?: string;
    beforeArchive?: (live: string, archived: string, root: string) => Promise<void>;
    /** True or an exit code: that is how the command ends. The server unpacks again only after tar's own code for a fault, 2. */
    refusePack?: (phase: "extract" | "reuse") => boolean | number;
    /** How long the box needs for a command, in milliseconds. A command whose limit is shorter is cut, as the provider cuts it. */
    needs?: (command: string, timeoutMs: number) => number | Promise<number>;
    retryAfterMs?: number;
    reopenRecordedFolder?: boolean;
    /** Commands run as an ordinary user: a file that its owner closed can't be read. */
    ordinaryUser?: boolean;
    /** A stop keeps the programs in the box, asleep, and a wake lets them go on. */
    freezes?: boolean;
    /** Hears of each call, from every server, and can hold it. */
    before?: (method: string, providerLeaseId: string | undefined) => void | Promise<void>;
    resume?: () => "expired" | "refused" | "unknown" | "mismatch" } = { refuse: () => false, answers: () => true };
  const boxOf = (id: string) => {
    const box = boxes.get(id);
    if (!box) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "boat_sandbox_not_found" });
    return box;
  };
  async function sync(providerLeaseId: string, direction: "in" | "out", operations: { operationId: string; files: { sourcePath: string; targetPath: string;
    kind: string; mode?: number; exclude?: string[] }[]; postUploadCommands?: { command: string; cwd?: string; timeoutMs?: number }[] }[]) {
    const box = boxOf(providerLeaseId);
    const done = [];
    for (const { operationId, files, postUploadCommands } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        const transfer = { providerLeaseId, direction, from: file.sourcePath, to: file.targetPath };
        const refused = await provider.refuse(transfer);
        transfers.push({ ...transfer, at: Date.now(), refused });
        if (refused) throw refusal(direction, provider.retryAfterMs);
        const source = direction === "in" ? file.sourcePath : box.outside(file.sourcePath);
        const target = direction === "in" ? box.outside(file.targetPath) : file.targetPath;
        await mkdir(dirname(target), { recursive: true });
        await cp(source, target, { recursive: file.kind === "directory", verbatimSymlinks: true,
          filter: path => !(file.exclude ?? []).some(name => path === join(source, name)) });
        if (file.mode) await chmod(target, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(target)).size;
      }
      for (const { command, cwd, timeoutMs } of postUploadCommands ?? []) {
        const { exitCode, stderr } = await execute(box, { command: "sh", args: ["-c", command], cwd, timeoutMs });
        if (exitCode !== 0) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: `Boat command failed: ${stderr}` });
      }
      done.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: done };
  }
  async function execute(box: Box, { command, args = [], cwd, env, stdin, timeoutMs }: { command: string; args?: string[]; cwd?: string;
    env?: Record<string, string>; stdin?: string; timeoutMs?: number }): Promise<{ exitCode: number | null; signal: string | null;
    stdout: string; stderr: string; timedOut: boolean }> {
    const phase = args[1]?.includes("tar --zstd --ignore-zeros") && args[1].includes("/selected.tar.zst") ? "extract"
      : args[1]?.includes("const missing=[],anchors=") ? "reuse" : null;
    const refused = phase ? provider.refusePack?.(phase) : false;
    const needed = await provider.needs?.([command, ...args].join(" "), timeoutMs ?? 30_000) ?? 0;
    if (needed > (timeoutMs ?? 30_000)) return { exitCode: null, stderr: "", stdout: "", signal: null, timedOut: true };
    if (refused) return { exitCode: refused === true ? 2 : refused, stderr: "pack unavailable", stdout: "", signal: null, timedOut: false };
    if (args[2] === "paperclip-runner-authority-archive") {
      await provider.beforeArchive?.(box.outside(args[3]!), box.outside(args[5]!), root);
    }
    const child = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(box.pid),
      `--wdns=${cwd ?? HOME}`, "--",
      ...(provider.ordinaryUser ? ["setpriv", "--bounding-set=-dac_override,-dac_read_search", "--"] : []), command, ...args], { env: { PATH: process.env.PATH, HOME, TAR_OPTIONS: "--no-same-owner", ...(ownTmp ? { TMPDIR: box.tmp } : {}), ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs ?? 30_000);
    try {
      return await new Promise((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut }));
      });
    } finally { clearTimeout(timer); }
  }
  /** What the stand-in model reports as its result: done, under the contract of the run it works for. */
  async function writeResult() {
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId))
      .orderBy(desc(completionContracts.revision)).limit(1);
    if (!contract) return;
    const { criteria } = contract.contractJson as { criteria: { id: string }[] };
    // In one step: the model reads this file while the server goes on calling the box, and must never find it half written.
    const next = join(shared, `result-${randomUUID()}.json`);
    await writeFile(next, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Checked.", completionClaim: { contractRevision: String(contract.revision), objectiveSatisfied: true,
        criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await rename(next, join(shared, "result.json"));
  }
  const supportedMethods = ["environmentAcquireLease", "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease",
    "environmentStopLease", "environmentInspectLease", "environmentRealizeWorkspace", "environmentExecute", "environmentSyncIn",
    "environmentSyncOut", "environmentRunnerIngressEndpoint"];
  const call = async (_plugin: string, method: string, params: any): Promise<unknown> => {
    const id = params.providerLeaseId ?? params.lease?.providerLeaseId;
    await provider.before?.(method, id);
    await writeResult();
    if (method === "environmentAcquireLease") {
      const providerLeaseId = randomUUID();
      boxes.set(providerLeaseId, await startBox(join(root, `b${made++}`), tls, () => provider.answers(providerLeaseId), () => provider.cutOff?.() === true, () => provider.bootsAnew === true));
      return { providerLeaseId, metadata: { remoteCwd: HOME } };
    }
    if (method === "environmentResumeLease") {
      boxOf(id);
      const unavailable = provider.resume?.();
      if (unavailable === "expired") return { providerLeaseId: null, metadata: { expired: true } };
      if (unavailable === "unknown") return { providerLeaseId: null, metadata: {} };
      if (unavailable === "mismatch") return { providerLeaseId: null, metadata: { workspaceSentinel: { result: "mismatch" } } };
      if (unavailable === "refused") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "resume refused" });
      // File recovery exercises the provider's recorded folder. The other cases follow in build 18.
      if (provider.freezes) boxOf(id).freeze(false);
      const remoteCwd = provider.reopenRecordedFolder ? params.requestedCwd ?? params.leaseMetadata?.remoteCwd ?? HOME : HOME;
      return { providerLeaseId: id, metadata: { remoteCwd } };
    }
    if (method === "environmentReleaseLease") {
      if (!provider.stopsAtRelease) return undefined;
      boxes.get(id)?.halt();
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentDestroyLease" && provider.destroyRefused?.()) {
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "destroy refused" });
    }
    // A box that is gone: the provider looks for it, does not find it, and says so. It is no error.
    if (method === "environmentStopLease" && !boxes.has(id)) return { state: "destroyed", providerLeaseId: id };
    if (method === "environmentStopLease" || method === "environmentDestroyLease" && provider.destroyOnlyStops) {
      if (provider.freezes) boxOf(id).freeze(true);
      else boxOf(id).halt();
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentInspectLease") {
      if (boxes.has(id) && provider.rebootedAt) return { state: "active", providerLeaseId: id, files: "whole",
        lastReboot: { at: provider.rebootedAt, observedAt: new Date().toISOString() } };
      return boxes.has(id) ? { state: "running", providerLeaseId: id } : { state: "absent", providerLeaseId: id };
    }
    if (method === "environmentDestroyLease") {
      await boxes.get(id)?.stop();
      boxes.delete(id);
      return { state: "destroyed", providerLeaseId: id };
    }
    if (method === "environmentRealizeWorkspace") return { cwd: HOME };
    if (method === "environmentExecute") return execute(boxOf(id), params);
    if (method === "environmentSyncIn") return sync(id, "in", params.operations);
    if (method === "environmentSyncOut") return sync(id, "out", params.operations);
    if (method === "environmentRunnerIngressEndpoint") return { kind: "authenticated_websocket", websocketUrl: `${boxOf(id).url}${params.path}`,
      secretHeaders: [], generation: id };
    throw new Error(`Unexpected provider call: ${method}`);
  };
  const pluginKey = `test.boat.${pluginId}`;
  await db.insert(plugins).values({ id: pluginId, pluginKey, packageName: "@test/boat", version: "1.0.0", apiVersion: 1,
    categories: ["automation"], status: "ready", manifestJson: { id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: "Boat",
      description: "Boxes", author: "Test", categories: ["automation"], capabilities: ["environment.drivers.register"],
      entrypoints: { worker: "worker.js" }, environmentDrivers: [{ driverKey: PROVIDER, kind: "sandbox_provider", displayName: "Boat",
        supportsReusableLeases: true, sandboxCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true,
          independentControlCommands: true, runnerWebSocketIngress: true }, configSchema: { type: "object" } }] } as never });
  const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }), call } as unknown as PluginWorkerManager;

  await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
    createdAt: new Date(), updatedAt: new Date() });
  await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
  await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
  await db.insert(environments).values({ id: environmentId, name: `Box ${issueId}`, driver: "sandbox", status: "active",
    config: { provider: PROVIDER, reuseLease: true } });
  // The agent's own files, kept by the product and copied into each box, as the owner's agents have them.
  const agentFiles = resolveManagedInstructionsRoot({ companyId, id: agentId, name: "Worker", adapterConfig: {} });
  if (options.agentFiles) {
    await mkdir(agentFiles, { recursive: true });
    await writeFile(join(agentFiles, "AGENTS.md"), "Check the ledger.\n");
  }
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
    adapterConfig: { ...(options.codex ? { provider: "codex", model: "test-model" } : { provider: "pi_rpc", model: "example/first" }), lifecycleMode: "warm", idleTimeoutMs: 600_000,
      ...(options.agentFiles ? { instructionsBundleMode: "managed", instructionsRootPath: agentFiles, instructionsEntryFile: "AGENTS.md" } : {}) },
    runtimeConfig: {}, permissions: {}, defaultEnvironmentId: environmentId });
  if (options.agentFiles) {
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: owner,
      permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
  }
  await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
    assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
  registerAssignedMcpGateway(db, createToolGatewayService(db));
  const heartbeat = heartbeatService(db, { pluginWorkerManager });
  const endServer = await (options.startServer ?? crossProcessServer)(db, temporary.connectionString, heartbeat);

  const others: ChildProcess[] = [];
  /** Another server on the same database, storage and provider: a process of its own, with its own disk. `sameDisk`: with this one's, as after a restart. */
  async function otherServer(options: { sameDisk?: boolean } = {}) {
    const own = join(root, `server${others.length}`);
    await mkdir(join(own, "home"), { recursive: true });
    const child = fork(join(import.meta.dirname, "../fixtures/server-process.fork.ts"), { stdio: ["ignore", "inherit", "inherit", "ipc"],
      serialization: "advanced", execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, ...(options.sameDisk ? {} : { PAPERCLIP_HOME: join(own, "home"), PAPERCLIP_RUNNER_STATE_DIR: join(own, "controller") }), NODE_EXTRA_CA_CERTS: join(root, "c"),
        SERVER_PROCESS_METHODS: JSON.stringify(supportedMethods) } });
    others.push(child);
    const asked = new Map<number, (error?: string) => void>();
    let ask = 0;
    await new Promise<void>((resolve, reject) => {
      child.once("exit", code => reject(new Error(`The other server stopped (${code})`)));
      child.on("message", (message: any) => {
        if (message.ready) return resolve();
        if (message.asked) return asked.get(message.asked)?.(message.error);
        void pluginWorkerManager.call(message.plugin, message.method, message.params).then(value => ({ value }),
          error => ({ error: { code: error?.code ?? PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: String(error?.message ?? error) } }))
          .then(answer => { if (child.connected) child.send({ reply: message.call, ...answer }); });
      });
    });
    const request = (action: { wake: Parameters<typeof heartbeat.wakeup> } | { stopCompany: string; owner: string }) =>
      new Promise<void>((resolve, reject) => {
        asked.set(++ask, error => error ? reject(new Error(error)) : resolve());
        child.send({ ask, ...action });
      });
    return {
      child,
      emergencyStop: () => request({ stopCompany: companyId, owner }),
      /** This server takes the wake and runs its turn to the end; it keeps the session warm afterwards. */
      wakeup: (...wake: Parameters<typeof heartbeat.wakeup>) => request({ wake }),
    };
  }

  const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
    .orderBy(asc(heartbeatRuns.createdAt));
  const drain = async () => {
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    return runs();
  };
  const wake = async () => {
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    return drain();
  };
  let task: string = issueId;
  const say = async (body: string, context: Record<string, unknown> = {}, wakeup: (...wake: Parameters<typeof heartbeat.wakeup>) => Promise<unknown> = heartbeat.wakeup) => {
    // The person's words reopen the finished task, as the board's own route does.
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, task));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: task, authorType: "user", authorUserId: owner, body }).returning();
    await wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId: task, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: task, taskId: task, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...context } });
    return comment!;
  };
  /** What reached the model: the conversations it opened, and each turn with the turns it already knew. */
  const model = async () => existsSync(join(shared, "model.jsonl")) ? (await readFile(join(shared, "model.jsonl"), "utf8")).trim().split("\n")
    .map(line => JSON.parse(line) as { event: "start" | "resume" | "turn" | "steer" | "opened"; thread: string; text?: string; before?: number }) : [];
  return { db, heartbeat, controller: join(root, "controller"), pluginWorkerManager, agentFiles, companyId, agentId, issueId, owner, environmentId, provider, transfers, boxes, otherServer, runs, drain, wake, say, model,
    async upgradePack() {
      await closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" });
      const successor = await sealPack(join(root, "successor"), shared, pack);
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [environmentId]: successor }));
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", successor);
    },
    /** Another task of the same agent: from now on a person writes there. */
    workOn: (other: string) => { task = other; },
    refuseSteer: (error = "pi_steer_not_delivered: no turn takes it") => writeFile(join(shared, "refuse-steer"), error),
    writeMonthOnNextTurn: () => writeFile(join(shared, "write-month"), ""),
    finalAnswer: (text: string) => writeFile(join(shared, "final"), text),
    /** The model's program takes the next request to open a conversation and gives no answer. */
    holdNextStart: () => writeFile(join(shared, "hold-next-start"), ""),
    startIsHeld: () => existsSync(join(shared, "start-held")),
    holdNextResume: () => writeFile(join(shared, "hold-next-resume"), ""),
    /** The provider ends the next turn by itself, before its answer. Nobody asked it to stop. */
    cutNextTurn: (status: "interrupted" | "cancelled" = "interrupted") => writeFile(join(shared, "cut-next-turn"), status),
    /** The model names and keeps its conversation as Pi itself does, and opens an earlier one that it is told of. Each box gets a temporary folder of its own. */
    worksAsPi: () => { ownTmp = true; return writeFile(join(shared, "as-pi"), ""); },
    /** What the model read in the earlier conversations that it was told of. */
    opened: async () => (await model()).filter(e => e.event === "opened").map(e => e.text ?? null),
    waitForInput: () => writeFile(join(shared, "hold-answer"), ""),
    async calls(tool: string, args: Record<string, unknown>) {
      await writeFile(join(shared, "call.next"), JSON.stringify({ tool, arguments: args }));
      await rename(join(shared, "call.next"), join(shared, "call.json"));
    },
    async releaseAnswer(result?: Record<string, unknown>) {
      if (result) await writeFile(join(shared, "answer.json"), JSON.stringify(result));
      await rm(join(shared, "hold-answer"), { force: true });
    },
    /** The next program's reply has no end but a Stop. */ holdReply: () => writeFile(join(shared, "hold-reply"), ""),
    holdNextTurn: () => writeFile(join(shared, "hold-next-turn"), ""),
    /** Every turn from now on works until it is told to stop, or answers as before. */
    endlessTurns: (on: boolean) => on ? writeFile(join(shared, "endless"), "") : rm(join(shared, "endless"), { force: true }),
    /** When an endless turn was at work, every quarter of a second. */
    atWork: async () => existsSync(join(shared, "at-work")) ? (await readFile(join(shared, "at-work"), "utf8")).trim().split("\n").map(Number) : [],
    answerCount: async () => (await readFile(join(shared, "answers"), "utf8")).trim().split("\n").length,
    opens: async () => (await model()).filter(e => e.event === "start" || e.event === "resume").map(({ event, thread }) => ({ event, thread })),
    turns: async () => (await model()).filter(e => e.event === "turn"),
    /** The conversation's own file in each box, in the order the boxes were made; also of a box that is gone. */
    histories: () => Promise.all(Array.from({ length: made }, async (_, n) => {
      const files = join(root, `b${n}`, "files");
      const path = (await readdir(files, { recursive: true })).find(name => name.endsWith("pi-sessions/model/session.jsonl"));
      return path ? readFile(join(files, path), "utf8") : null;
    })),
    /** How often these words reached the model. */
    heard: async (words: string) => (await model()).filter(e => e.event === "turn" && e.text!.includes(words)).length,
    holds: () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)),
    async close() {
      provider.refuse = () => false;
      for (const child of others) if (child.exitCode === null && child.signalCode === null) {
        const ended = new Promise(resolve => child.once("exit", resolve));
        child.kill("SIGKILL");
        await ended;
      }
      await heartbeat.drainActiveRunExecutions();
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup", forceStopUnsettled: true } as never).catch(() => undefined);
      await endServer();
      for (const box of boxes.values()) await box.stop();
      https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(authorities);
      for (const item of await readdir(root, { recursive: true, withFileTypes: true }).catch(() => [])) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700).catch(() => undefined);
      }
      await rm(root, { recursive: true, force: true });
    } };
}
