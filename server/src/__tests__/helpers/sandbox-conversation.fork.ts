// Fork: one agent's task whose conversation lives in a sandbox, worked by server processes that a test can kill. Only the
// provider's API and the model are stand-ins: queue, leases, executor, Runner, journal and stored copies are the product's.
import { execFileSync, fork, spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, readlinkSync } from "node:fs";
import { chmod, cp, mkdir, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { createConnection, type Socket } from "node:net";
import { dirname, join } from "node:path";
import { createServer } from "node:tls";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import { agents, authUsers, companies, companyMemberships, completionContracts, createDb, environments, issues, plugins, type Db } from "@paperclipai/db";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { redactSensitiveText } from "../../redaction.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { boxCommandServer, runBoxCommand } from "./box-commands.fork.js";
import { savedFolders } from "./saved-folders.fork.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { fakeCodexAppServer, type nativeRestartFixture } from "./native-restart.js";
import { getsThrough, lostSight, ownBoot, wordByWord } from "./lost-sight.fork.js";
import { channel, type Controller } from "./sandbox-conversation.fork.test-worker.js";

const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const DRIVER = "dist/cli/pi-rpc-command.sh";
const PROVIDER = "boat";

/** Where every box keeps its files, as seen from inside it: the same path in each box, as a provider's boxes have. */
const HOME = "/box";
/** A box: the host's own files, its own directory at HOME, and a network and processes of its own. */
function boxArguments(files?: string): string[] {
  const args = ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net", "--unshare-pid"];
  for (const entry of readdirSync("/", { withFileTypes: true })) {
    const source = join("/", entry.name);
    if (entry.isSymbolicLink()) args.push("--symlink", readlinkSync(source), source);
    else if (entry.isDirectory() && entry.name !== "proc") args.push("--dev-bind-try", source, source);
  }
  if (files) args.push("--dir", HOME, "--bind", files, HOME);
  return [...args, "--proc", "/proc", ...ownBoot(files), "--remount-ro", "/"];
}
export const boxSupported = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary())
  && spawnSync("bwrap", [...boxArguments(), "true"]).status === 0;

/** A sealed Pi pack. Only the model behind its driver is a stand-in: it keeps its conversation in the Runner's own
 * state directory, so an old conversation opens in a new box only when its files came along. */
async function sealPack(root: string, shared: string, modelArgs: readonly string[] | null) {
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
const { randomUUID } = require("node:crypto");
const { appendFileSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, watch, writeFileSync } = require("node:fs");
const { basename, dirname, join } = require("node:path");
const { createInterface } = require("node:readline");
${wordByWord(shared)}
const shared = ${JSON.stringify(shared)};
const log = entry => appendFileSync(shared + "/model.jsonl", JSON.stringify({ ...entry, at: Date.now() }) + "\\n");
// As Pi keeps it: one folder for each session, named as the session's own folder in the box.
const state = process.env.PAPERCLIP_PI_RUNTIME_DIR, home = join(state, "pi-sessions", basename(dirname(state)));
const transcript = join(home, "session.jsonl");
mkdirSync(home, { recursive: true, mode: 0o700 });
const lines = () => existsSync(transcript) ? readFileSync(transcript, "utf8").trim().split("\\n").map(line => JSON.parse(line)) : [];
const write = entry => appendFileSync(transcript, JSON.stringify(entry) + "\\n");
// Only the first turn of the whole task is held. The stand-in keeps its own count in the box, and would hold again in a new one.
const modelArgs = existsSync(shared + "/hold-next") ? ["--hold-turn", "--held-output", "--held-output-count", "20", ...JSON.parse(readFileSync(shared + "/hold-next", "utf8"))] : ${JSON.stringify(modelArgs)};
const heldBefore = Boolean(modelArgs?.includes("--hold-first-durable-turn")) && existsSync(shared + "/held-turn");
const holds = !heldBefore && Boolean(modelArgs?.some(arg => arg.startsWith("--hold-")));
let folder, pieces = 0;
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", home + "/provider.json",
  ...(heldBefore ? null : modelArgs) ?? ["--terminal-result-file", shared + "/result.json"], "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
// The stand-in server knows one name for its conversation. The model's own name is in the transcript, and is both of its ids.
let thread = lines()[0]?.id;
// As Pi's driver does it: the turn that a person's Stop ends is a completed one, not an interrupted one.
let personStopped = false;
// A test can have a person's Stop reach Pi for a turn that Pi has ended and the Runner doesn't know to be over yet. As Pi's
// driver does it: the first Stop on a turn is answered at once and ends it, and a Stop on a turn that has ended is refused.
// So that they meet in every run, the turn's end is kept back until that Stop is here, or until the test lets it go.
let keptStop, keptEnd;
const answeredStops = new Set();
function refuseStop(id) {
  log({ event: "stop", thread, refused: true });
  process.stdout.write(JSON.stringify({ id, error: { code: -32000,
    message: "Pi request failed; check launch binding, resources.json, runtime context and RPC input" } }) + "\\n");
}
function endStoppedTurn() {
  if (!keptStop) return;
  const { id, line, watcher } = keptStop;
  keptStop = undefined;
  watcher.close();
  answeredStops.add(id);
  child.stdin.write(line + "\\n");
}
/** Whether this Stop is dealt with here. If not, the stand-in server ends its turn in the ordinary way. */
function meetStop(id, line) {
  if (keptEnd) {
    // The file says which of the two the Runner reads first: Pi's refusal, or the end of the turn. Or the end takes its time: Pi saves the turn's history.
    const { give, order } = keptEnd;
    keptEnd = undefined;
    if (order === "end-first" || order === "unanswered") give();
    if (order === "unanswered") log({ event: "stop", thread, unanswered: true }); else refuseStop(id);
    if (order === "refusal-first") give();
    if (order === "end-later") setTimeout(give, 2_000);
    return true;
  }
  if (keptStop) { refuseStop(id); endStoppedTurn(); return true; }
  if (existsSync(shared + "/refuse-stops")) { refuseStop(id); return true; }
  log({ event: "stop", thread, refused: false });
  if (!existsSync(shared + "/keep-stopped-turn")) return false;
  rmSync(shared + "/keep-stopped-turn");
  process.stdout.write(JSON.stringify({ id, result: {} }) + "\\n");
  const release = () => { if (existsSync(shared + "/end-stopped-turn")) endStoppedTurn(); };
  keptStop = { id, line, watcher: watch(shared, release) };
  release();
  return true;
}
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (!frame.method && answeredStops.delete(frame.id)) return;
  if (frame.method === "item/tool/call") frame.params.arguments = JSON.parse(readFileSync(shared + "/result.json", "utf8"));
  if (frame.method === "turn/completed" && personStopped) { personStopped = false; frame.params.turn.status = "completed"; }
  if (frame.method === "turn/completed") write({ type: "message", message: { role: "assistant", content: "Checked." } });
  const give = sent => process.stdout.write(JSON.stringify(sent).replaceAll("codex-thread-1", thread).replaceAll("codex-account-session", thread) + "\\n");
  if (frame.method === "turn/completed" && existsSync(shared + "/keep-turn-end")) {
    const [order, cut] = readFileSync(shared + "/keep-turn-end", "utf8").split(" ");
    // The provider cut the turn short: nobody asked for it, and the reply is not finished.
    if (cut) frame.params.turn.status = "interrupted";
    keptEnd = { give: () => give(frame), order };
    rmSync(shared + "/keep-turn-end");
    log({ event: "ended", thread });
    return;
  }
  give(frame);
  // A held turn has said something and used a tool, both to the end, before it is held.
  if (holds && frame.method === "item/agentMessage/delta" && ++pieces === 20) {
    give({ method: "item/completed", params: { threadId: frame.params.threadId, turnId: frame.params.turnId, item: { id: "held-words", type: "agentMessage", phase: "commentary", text: "March looks right so far." } } });
    const item = { id: "held-command", type: "commandExecution", command: "cat march.txt" };
    for (const [method, more] of [["item/started", { status: "inProgress" }], ["item/completed", { status: "completed", aggregatedOutput: "Written before the Stop.", exitCode: 0 }]])
      give({ method, params: { threadId: frame.params.threadId, turnId: frame.params.turnId, item: { ...item, ...more } } });
  }
});
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "thread/start") {
    thread = randomUUID();
    write({ type: "session", version: 3, id: thread });
    log({ event: "start", thread });
  }
  if (method === "thread/resume") {
    log({ event: "resume", thread: params.threadId });
    if (existsSync(shared + "/hold-next-resume")) { rmSync(shared + "/hold-next-resume"); return; }
    const refused = existsSync(shared + "/refuse-next-resume");
    if (refused) rmSync(shared + "/refuse-next-resume");
    if (refused || params.threadId !== thread) {
      process.stdout.write(JSON.stringify({ id, error: { code: -32000, message: "Provider request failed." } }) + "\\n");
      return;
    }
  }
  if (method === "turn/interrupt" && params.reason === "person_stop") {
    if (!keptEnd && !existsSync(shared + "/refuse-stops")) personStopped = true;
    if (meetStop(id, thread ? line.replaceAll(thread, "codex-thread-1") : line)) return;
  }
  folder = params?.cwd ?? folder;
  if (method === "turn/start") {
    // A held turn leaves a file in the task's folder; each turn notes what it finds there.
    const files = folder && existsSync(folder) ? readdirSync(folder).filter(name => name.endsWith(".txt")) : undefined;
    if (holds && !existsSync(shared + "/held-turn")) {
      writeFileSync(shared + "/held-turn", ""); rmSync(shared + "/hold-next", { force: true });
      if (folder) writeFileSync(join(folder, "march.txt"), "Written before the Stop.");
    }
    const text = JSON.stringify(params.input), before = lines().filter(entry => entry.message?.role === "user").length;
    write({ type: "message", message: { role: "user", content: text } });
    log({ event: "turn", thread, text, before, files, folder });
    if (existsSync(shared + "/fail-next")) {
      // After some words the turn ends: refused, by the typed answer of the model's provider; rejected, for the provider can't take the request
      // as it is; broken, by an error of no known kind; gone, for the program ends by itself. Nothing: broken before the first word.
      const [how, ...more] = JSON.parse(readFileSync(shared + "/fail-next", "utf8"));
      if (more.length) writeFileSync(shared + "/fail-next", JSON.stringify(more)); else rmSync(shared + "/fail-next");
      if (folder) writeFileSync(join(folder, "may.txt"), "Written before the turn failed.");
      const turn = { id: "failed-" + randomUUID() }, words = "I looked at the first page.", message = "Provider declined this request.", code = "provider_policy_refusal";
      const item = { id: "words-" + turn.id, type: "agentMessage", text: words }, send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
      if (how !== "nothing") write({ type: "message", message: { role: "assistant", content: words } });
      send({ id, result: { turn } });
      send({ method: "turn/started", params: { threadId: thread, turn } });
      if (how !== "nothing") for (const [method, text] of [["item/started", ""], ["item/completed", words]]) send({ method, params: { threadId: thread, turnId: turn.id, item: { ...item, text } } });
      const failed = error => send({ method: "turn/completed", params: { threadId: thread, turn: { ...turn, status: "failed", error } } });
      if (how === "gone") process.stdout.write("", () => process.exit(1));
      else if (how === "broken" || how === "nothing") failed({ code: "provider_error", message: "The answer broke off." });
      else failed({ code: how === "rejected" ? "pi_provider_error" : code, message, providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc",
        phase: "turn", category: "invalid_request", ...(how === "rejected" ? {} : { providerCode: code }), retryability: "requires_action", message } });
      return;
    }
  }
  child.stdin.write((thread ? line.replaceAll(thread, "codex-thread-1") : line) + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
  const piExecutable = await artifact("pi-runtime/cli.js", "// Pi\n");
  await artifact("pi-resources/addon.js", "// resources\n");
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") },
    artifacts: { nodeCommand, productionLock, piProxy, piExecutable }, distDigest: tree("dist").sha256 };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: sha(canonicalProviderPackJson(payload)) }));
  return root;
}

/** The processes in this box but its first one and the provider's. */
function inBox(pid: number) {
  const space = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/pid`); } catch { return null; } };
  const inside = (id: string) => { try { return Number(/^NSpid:.*\t(\d+)$/m.exec(readFileSync(`/proc/${id}/status`, "utf8"))?.[1]); } catch { return 0; } };
  const own = space(pid);
  if (!own || own === space(process.pid)) return [];
  return readdirSync("/proc").filter(id => /^\d+$/.test(id) && space(id) === own && inside(id) > 2).map(Number);
}
function signalAll(ids: number[], signal: "SIGKILL" | "SIGSTOP") {
  for (const id of ids) try { process.kill(id, signal); } catch { /* already gone */ }
  return ids.length;
}
/** A stop leaves nothing alive, and keeps the files. */
function killAll(pid: number) { while (signalAll(inBox(pid), "SIGKILL")); }

async function startBox(root: string, tls: { key: Buffer; cert: Buffer }) {
  const files = join(root, "files");
  await mkdir(files, { recursive: true });
  const socket = join(root, "in.sock"), commands = join(root, "run.sock"), router = join(root, "router.cjs");
  // The provider's own process in the box: it passes connections on to the Runner and runs the commands it is asked for.
  await writeFile(router, `
const { createConnection, createServer } = require("node:net");
${boxCommandServer(commands)}
createServer(outer => {
  const inner = createConnection({ host: "127.0.0.1", port: ${PAPERCLIP_RUNNER_INGRESS_PORT} });
  for (const end of [outer, inner]) end.on("error", () => { outer.destroy(); inner.destroy(); });
  outer.pipe(inner).pipe(outer);
}).listen(${JSON.stringify(socket)}, () => console.log("ready"));
`);
  const init = spawn("bwrap", [...boxArguments(files), "--die-with-parent", "--info-fd", "3", "--", process.execPath, router],
    { stdio: ["ignore", "pipe", "inherit", "pipe"] });
  let info = "";
  init.stdio[3]!.on("data", chunk => { info += chunk; });
  const pid = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout!.once("data", () => resolve(JSON.parse(info)["child-pid"]));
  });
  const sockets = new Set<Socket>();
  const server = createServer(tls, outer => {
    if (!getsThrough(pid, outer)) return;
    const inner = createConnection(socket);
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
  /** The host's path of a file named as the box names it. */
  const outside = (path: string) => path === HOME || path.startsWith(`${HOME}/`) ? join(files, path.slice(HOME.length)) : path;
  const run = (request: object) => runBoxCommand(commands, request);
  return { pid, outside, run, url: `wss://127.0.0.1:${address.port}`, halt: () => killAll(pid), hang: () => { const ids = inBox(pid); signalAll(ids, "SIGSTOP"); return ids; }, cut: () => { for (const end of sockets) end.destroy(); }, async stop() {
    killAll(pid);
    for (const end of sockets) end.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
    const stopped = new Promise(resolve => init.once("close", resolve));
    try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
    await stopped;
  } };
}
type Box = Awaited<ReturnType<typeof startBox>>;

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

export async function sandboxConversation(fixture: ReturnType<typeof nativeRestartFixture>,
  /** Options for the stand-in model server, in place of the result it reports: the turn then ends as the server ends it. */
  { modelArgs = null }: { modelArgs?: readonly string[] | null } = {}) {
  const { companyId, runtimeRoot, temporary } = fixture.current;
  const db = createDb(temporary.connectionString) as unknown as Db;
  const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), pluginId = randomUUID(), environmentId = randomUUID();
  const root = join(runtimeRoot, issueId.slice(0, 8)), shared = join(root, "model");
  await mkdir(shared, { recursive: true });
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", join(root, "k"), "-out", join(root, "c"),
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const tls = { key: await readFile(join(root, "k")), cert: await readFile(join(root, "c")) };
  await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true, enableIsolatedWorkspaces: true, remoteWorkspaceStorageEnabled: true });
  const pack = await sealPack(join(root, "pack"), shared, modelArgs);

  const boxes = new Map<string, Box>();
  /** When a sandbox was stopped, and when one that had been stopped was started again. */
  const stops: { box: string; at: number }[] = [], restarted = new Map<string, string>(), asleep = new Set<string>();
  let loseNextSave = false, filesRefused = false, refuseBoxes = false, nextMove: (() => Promise<void>) | null = null;
  // The pack check on a box whose files are still coming back: how much reading is left, and the time each try was given.
  let coldPack = 0, silentFrom = Infinity, packRoot = "";
  const packChecks: number[] = [];
  const sight = lostSight(boxes, shared, HOME);
  /** As the provider answers: a command that outlasts its time is never confirmed, and what it read stays read. */
  const readColdPack = async ({ args, timeoutMs = 30_000 }: { args?: string[]; timeoutMs?: number }) => {
    if (!args?.[1]?.includes("paperclip-pack-check=")) return;
    packRoot = args[2]!;
    packChecks.push(timeoutMs);
    if (packChecks.length >= silentFrom) await new Promise(() => {});
    if (coldPack > timeoutMs) {
      coldPack -= timeoutMs;
      throw new Error("Boat command result_unconfirmed, evidence=unknown (possibly ran).");
    }
    coldPack = 0;
  };
  let toolLivesOn = false, filesLoadUntil = 0, silent = false, namesRestarts = true, saveTakes = 0, slowSaves = 0, askedForFiles = 0;
  const boxOf = (id: string) => {
    const box = boxes.get(id);
    if (!box) throw new Error("boat_sandbox_not_found");
    if (asleep.has(id)) throw new Error("boat_sandbox_stopped");
    return box;
  };
  const saves = savedFolders(boxes, HOME);
  async function sync(box: Box, direction: "in" | "out", operations: { operationId: string; files: { sourcePath: string; targetPath: string;
    kind: string; mode?: number; exclude?: string[] }[]; postUploadCommands?: { command: string; cwd?: string; timeoutMs?: number }[] }[]) {
    const done = [];
    for (const { operationId, files, postUploadCommands } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        if (saveTakes && direction === "out" && file.kind === "directory") { slowSaves++; await new Promise(done => setTimeout(done, saveTakes)); }
        // A conversation is saved from its own folder into the store of the saves. Everything else that leaves the sandbox is the task's files.
        if (filesRefused && direction === "out" && !file.targetPath.includes("/failover-backups/") && !file.sourcePath.includes("/sessions/")) throw new Error("Boat signed download failed");
        if (loseNextSave && direction === "out" && file.kind === "directory") {
          loseNextSave = false;
          throw new Error("Boat signed download failed");
        }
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
        if (exitCode !== 0) throw new Error(`Boat command failed: ${redactSensitiveText(stderr)}`);
      }
      done.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: done };
  }
  const execute = (box: Box, { command, args = [], cwd = HOME, env, stdin, timeoutMs = 30_000 }: { command: string; args?: string[];
    cwd?: string; env?: Record<string, string>; stdin?: string; timeoutMs?: number }) =>
    saves.command(args, args => box.run({ command, args, cwd, stdin, timeoutMs, env: { PATH: process.env.PATH, HOME, TAR_OPTIONS: "--no-same-owner", ...env } }));
  /** What the stand-in model reports as its result: done, under the contract of the run it works for. */
  async function writeResult() {
    const [contract] = await db.select().from(completionContracts)
      .where(and(eq(completionContracts.companyId, companyId), eq(completionContracts.issueId, issueId)))
      .orderBy(desc(completionContracts.revision)).limit(1);
    if (!contract) return;
    const { criteria } = contract.contractJson as { criteria: { id: string }[] };
    await writeFile(join(shared, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Checked.", completionClaim: { contractRevision: String(contract.revision), objectiveSatisfied: true,
        criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
  }
  const provider = async (method: string, params: any): Promise<unknown> => {
    const id = params.providerLeaseId ?? params.lease?.providerLeaseId;
    await writeResult();
    const unusual = await sight.answer(method, params);
    if (unusual !== undefined) return unusual;
    if (method === "environmentAcquireLease") {
      const providerLeaseId = randomUUID();
      boxes.set(providerLeaseId, await startBox(join(root, `b-${providerLeaseId.slice(0, 8)}`), tls));
      return { providerLeaseId, metadata: { remoteCwd: HOME } };
    }
    if (method === "environmentResumeLease") {
      asleep.delete(id);
      if (stops.some(stop => stop.box === id && stop.at > Date.parse(restarted.get(id) ?? "1970-01-01"))) restarted.set(id, new Date().toISOString());
      // A sandbox can go on where it stood: a tool of the agent, which keeps the folder of its conversation in its environment, lives on.
      if (toolLivesOn && boxes.has(id)) await execute(boxes.get(id)!, { command: "sh", args: ["-c",
        'find /box -type d -path "*/paperclip-runner/sessions/*" -prune | while read -r folder; do LEFT="$folder" setsid sleep 600 > /dev/null 2>&1 < /dev/null & done'] });
      // As the real providers do it: the folder that was asked for, when one was.
      return boxes.has(id) ? { providerLeaseId: id, metadata: { remoteCwd: params.requestedCwd ?? HOME } } : { providerLeaseId: null, metadata: { expired: true } };
    }
    if (method === "environmentReleaseLease") return undefined;
    if (method === "environmentStopLease") {
      boxes.get(id)?.halt();
      stops.push({ box: id, at: Date.now() });
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentInspectLease" && Date.now() < filesLoadUntil) askedForFiles++;
    if (method === "environmentInspectLease") return boxes.has(id) ? { state: asleep.has(id) ? "stopped" : "active", providerLeaseId: id, files: Date.now() < filesLoadUntil ? "loading" : "whole",
      ...(namesRestarts && restarted.has(id) ? { lastReboot: { at: restarted.get(id), reason: "resume", observedAt: new Date().toISOString() } } : {}) } : { state: "absent", providerLeaseId: id };
    if (method === "environmentDestroyLease") {
      await boxes.get(id)?.stop();
      boxes.delete(id);
      return { state: "destroyed", providerLeaseId: id };
    }
    if (method === "environmentRealizeWorkspace") return { cwd: HOME };
    if (method === "environmentExecute") {
      if (silent && params.args?.[0] === "/proc/uptime") throw new Error("boat_sandbox_does_not_answer");
      await readColdPack(params);
      if (params.args?.[2] === "paperclip-runner-authority-archive" && nextMove) { const held = nextMove; nextMove = null; await held(); }
      return execute(boxOf(id), params);
    }
    if (method === "environmentSyncIn") return sync(boxOf(id), "in", params.operations);
    if (method === "environmentSyncOut") return saves.fetch(params.operations, () => sync(boxOf(id), "out", params.operations));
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

  await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
    createdAt: new Date(), updatedAt: new Date() });
  await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
  await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
  await db.insert(environments).values({ id: environmentId, name: `Box ${issueId}`, driver: "sandbox", status: "active",
    config: { provider: PROVIDER, reuseLease: true } });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
    adapterConfig: { provider: "pi_rpc", model: "example/first", lifecycleMode: "warm", idleTimeoutMs: 600_000 },
    runtimeConfig: {}, permissions: {}, defaultEnvironmentId: environmentId });
  await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
    assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

  const controllers = new Set<ReturnType<typeof fork>>();
  /** A server process with a data folder of its own. */
  async function startController() {
    const home = join(root, `controller-${controllers.size}`);
    const worker = fork(join(import.meta.dirname, "sandbox-conversation.fork.test-worker.ts"), [], {
      execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, PAPERCLIP_HOME: home, PAPERCLIP_RUNNER_STATE_DIR: join(home, "sessions"), NODE_EXTRA_CA_CERTS: join(root, "c"),
        PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: pack, PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: defaultCapabilityRunnerdBinary() } });
    controllers.add(worker);
    const ask = saves.heard(channel(worker, (method, [params]) => provider(method, params)));
    await ask("start", { companyId, agentId, issueId, owner, environmentId });
    return { wake: () => ask("wake"), say: (words, by) => ask("say", words, by), reset: () => ask("reset"), retry: () => ask("retry"), stop: () => ask("stop"), pause: () => ask("pause"), serve: () => ask("serve"), pass: () => ask("pass"), work: more => ask("work", more),
      async kill() {
        const gone = new Promise(resolve => worker.once("exit", resolve));
        if (worker.exitCode === null && worker.signalCode === null && worker.kill("SIGKILL")) await gone;
      }, shareWork: () => ask("shareWork"), round: () => ask("round") } as Controller & { kill(): Promise<void> };
  }
  /** What reached the model: the conversations it opened, and each turn with the turns it already knew. */
  const model = async () => existsSync(join(shared, "model.jsonl")) ? (await readFile(join(shared, "model.jsonl"), "utf8"))
    // The model can be in the middle of writing its last line.
    .split("\n").slice(0, -1)
    .map(line => JSON.parse(line) as { event: "start" | "resume" | "turn" | "stop" | "ended"; thread: string; text?: string; before?: number; files?: string[]; folder?: string;
      refused?: boolean; unanswered?: boolean; at: number }) : [];
  return { db, companyId, agentId, issueId, owner, startController, stops,
    openedAt: async () => (await model()).filter(e => e.event === "start" || e.event === "resume").map(({ at }) => at),
    /** The box slept: reading its pack takes this long from now on. */
    coolPack: (ms: number) => { coldPack = ms; silentFrom = Infinity; packChecks.length = 0; },
    /** From this check of the pack on, the box says nothing. */
    silencePack: (check: number) => { silentFrom = check; },
    /** One file of the pack in the box is not the released one. */
    async spoilPack() {
      for (const box of boxes.values()) {
        const file = box.outside(join(packRoot, DRIVER));
        await chmod(file, 0o755);
        await writeFile(file, `${await readFile(file, "utf8")}# other\n`);
      }
    },
    /** The time that each check of the pack was given since then. */
    packChecks: () => [...packChecks],
    /** The next download of a saved folder fails once. */
    loseNextSave: () => { loseNextSave = true; },
    /** The provider says for so long that the files of its sandboxes are still being loaded. It names no restart: a sandbox that rested goes on where it stood. Silent: the sandbox doesn't say how long it is up. */
    letFilesLoad: (ms: number, says: "answers" | "silent") => { filesLoadUntil = Date.now() + ms; silent = says === "silent"; namesRestarts = false; },
    /** How often a server asked for them while they were being loaded. */
    askedForFiles: () => askedForFiles,
    /** Every saved folder takes so long to fetch from now on. */
    slowSaves: (ms: number) => { saveTakes = ms; },
    /** How many of them were begun. */
    slowSavesBegun: () => slowSaves,
    /** A tool outlives every stop of the sandbox from now on. */
    letToolLiveOn: () => { toolLivesOn = true; },
    /** The Runner and its provider end, as they do when a box restarts. The box keeps its files. */
    stopRunner: () => { for (const box of boxes.values()) box.halt(); },
    /** The sandboxes are shut down: nothing can start in one before it is resumed. They keep their files. */
    shutDown: () => {
      for (const [id, box] of boxes) { box.halt(); box.cut(); asleep.add(id); stops.push({ box: id, at: Date.now() }); }
    },
    /** The Runner and its provider stand still, and keep their connections. The box itself still answers its provider. */
    hangRunner: () => [...boxes.values()].flatMap(box => box.hang()),
    async loseBox() {
      for (const [id, box] of boxes) { boxes.delete(id); await box.stop(); }
    },
    /** While it is true, the task's files can't be fetched from a sandbox. A conversation still can. */
    refuseDownloads: (yes: boolean) => { filesRefused = yes; },
    /** The next turns fail after some words, each in its way. The provider refuses the text, when none is named. */
    failNext: (...ends: ("refused" | "rejected" | "broken" | "gone" | "nothing")[]) => writeFile(join(shared, "fail-next"), JSON.stringify(ends.length ? ends : ["refused"])),
    /** The next model process holds its turn open until it is stopped. */
    holdNext: (more: string[] = []) => writeFile(join(shared, "hold-next"), JSON.stringify(more)),
    /** The next model process never answers the opening of the saved conversation. */
    holdNextResume: () => writeFile(join(shared, "hold-next-resume"), ""),
    refuseNextResume: () => writeFile(join(shared, "refuse-next-resume"), ""),
    /** The server loses sight of the Runner. */
    sight,
    opens: async () => (await model()).filter(e => e.event === "start" || e.event === "resume").map(({ event, thread }) => ({ event, thread })),
    /** The saved folders, and what is left in the sandboxes. */
    saves,
    turns: async () => (await model()).filter(e => e.event === "turn").map(({ thread, before }) => ({ thread, before })),
    /** Pi answers the next Stop at once and keeps its turn open until a second Stop, or until `endStoppedTurn`. */
    keepStoppedTurn: () => writeFile(join(shared, "keep-stopped-turn"), ""),
    endStoppedTurn: () => writeFile(join(shared, "end-stopped-turn"), ""),
    /** The next turn ends in Pi, by itself or cut short by the provider, and the report of that end is kept back until a Stop reaches Pi, which refuses it, or
     * never answers it. */
    keepTurnEnd: (order: "refusal-first" | "end-first" | "end-later" | "unanswered", cut = false) => writeFile(join(shared, "keep-turn-end"), cut ? `${order} cut` : order),
    /** Pi refuses every person's Stop from now on, and its turn goes on. */
    refuseStops: () => writeFile(join(shared, "refuse-stops"), ""),
    /** Whether Pi ended a turn whose end was kept back. */
    turnEndKept: async () => (await model()).some(e => e.event === "ended"),
    /** The person's Stops that reached Pi, and whether Pi refused each. */
    stopsAtPi: async () => (await model()).filter(e => e.event === "stop").map(({ refused, unanswered }) => unanswered ? "unanswered" : refused ? "refused" : "accepted"),
    /** Each turn as the model got it: the words, and the text files in the task's folder. */
    heard: async () => (await model()).filter(e => e.event === "turn"),
    async close() {
      for (const worker of controllers) worker.kill("SIGKILL");
      for (const box of boxes.values()) await box.stop();
      for (const item of await readdir(root, { recursive: true, withFileTypes: true }).catch(() => [])) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700).catch(() => undefined);
      }
      await rm(root, { recursive: true, force: true });
    } };
}
