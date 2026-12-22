// Fork: one agent's task whose conversation lives in a sandbox, worked by server processes that a test can kill. Only the
// provider's API and the model are stand-ins: queue, leases, executor, Runner, journal and stored copies are the product's.
import { execFileSync, fork, spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { accessSync, constants, existsSync, readdirSync, readFileSync, readlinkSync } from "node:fs";
import { chmod, cp, mkdir, readFile, readdir, rm, rmdir, stat, writeFile } from "node:fs/promises";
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
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { fakeCodexAppServer, type nativeRestartFixture } from "./native-restart.js";
import { channel, type Controller } from "./sandbox-conversation.fork.test-worker.js";

const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const DRIVER = "dist/cli/pi-rpc-command.sh";
const PROVIDER = "boat";

/** Where every box keeps its files, as seen from inside it: the same path in each box, as a provider's boxes have. */
const HOME = "/box";
/** A box: the host's own files, its own directory at HOME, and a network and processes of its own. */
function boxArguments(files?: string, boot?: string): string[] {
  const args = ["--unshare-user", "--uid", "0", "--gid", "0", "--unshare-net", "--unshare-pid"];
  for (const entry of readdirSync("/", { withFileTypes: true })) {
    const source = join("/", entry.name);
    if (entry.isSymbolicLink()) args.push("--symlink", readlinkSync(source), source);
    else if (entry.isDirectory() && entry.name !== "proc") args.push("--dev-bind-try", source, source);
  }
  if (files) args.push("--dir", HOME, "--bind", files, HOME);
  return [...args, "--proc", "/proc", ...(boot ? ["--ro-bind", boot, "/proc/sys/kernel/random/boot_id"] : []), "--remount-ro", "/"];
}
export const boxSupported = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary())
  && spawnSync("bwrap", [...boxArguments(), "true"]).status === 0;

/** A sealed Pi pack. Only the model behind its driver is a stand-in: it keeps its conversation in the Runner's own
 * state directory, so an old conversation opens in a new box only when its files came along. */
async function sealPack(root: string, shared: string) {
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
const { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } = require("node:fs");
const { basename, dirname, join } = require("node:path");
const { createInterface } = require("node:readline");
const shared = ${JSON.stringify(shared)};
const log = entry => appendFileSync(shared + "/model.jsonl", JSON.stringify(entry) + "\\n");
// As Pi keeps it: one folder for each session, named as the session's own folder in the box.
const state = process.env.PAPERCLIP_PI_RUNTIME_DIR, home = join(state, "pi-sessions", basename(dirname(state)));
const transcript = join(home, "session.jsonl");
mkdirSync(home, { recursive: true, mode: 0o700 });
const lines = () => existsSync(transcript) ? readFileSync(transcript, "utf8").trim().split("\\n").map(line => JSON.parse(line)) : [];
const write = entry => appendFileSync(transcript, JSON.stringify(entry) + "\\n");
// As the real driver keeps it: the last turn beside the session. A turn that was running died with its process.
const turnFile = join(home, "turn.json"), stateFile = join(home, "provider.json");
const lastTurn = () => existsSync(turnFile) ? JSON.parse(readFileSync(turnFile, "utf8")) : null;
let running = null;
if (existsSync(stateFile)) writeFileSync(stateFile, JSON.stringify({ ...JSON.parse(readFileSync(stateFile, "utf8")), activeTurnId: null }));
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", stateFile,
  "--terminal-result-file", shared + "/result.json", "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
// The stand-in server knows one name for its conversation. The model's own name is in the transcript, and is both of its ids.
let thread = lines()[0]?.id;
// A held turn has begun and says nothing more.
let held = false, kept = [];
// A turn that works on by itself, until the word comes: its tool writes a line and the model is asked, ten times a second.
let tool = null, asks = null;
const work = () => {
  held = true;
  const wait = setInterval(() => {
    if (!existsSync(shared + "/end-now")) return;
    clearInterval(wait); clearInterval(asks); asks = null; tool.kill("SIGKILL"); held = false;
    pass(command("item/completed", "completed"));
    kept.splice(0).forEach(pass);
  }, 20);
  tool = spawn("sh", ["-c", "while :; do date +%s%3N >> " + process.env.HOME + "/tool.log; sleep 0.1; done"], { stdio: "ignore" });
  asks = setInterval(() => log({ event: "ask", thread, at: Date.now() }), 100);
};
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (!held || !frame.method || frame.method === "turn/started") pass(frame); else if (asks) kept.push(frame);
  if (asks && frame.method === "turn/started") pass(command("item/started", "inProgress"));
});
const command = (method, status) => ({ method, params: { threadId: thread, turnId: running, item: { type: "commandExecution", id: "work-" + running,
  command: "work", cwd: process.cwd(), status, commandActions: [], aggregatedOutput: "", exitCode: status === "completed" ? 0 : null } } });
const pass = frame => {
  // A turn that has done its work and waits for the word before it ends.
  if (frame.method === "turn/completed" && existsSync(shared + "/ask-before-end")) {
    renameSync(shared + "/ask-before-end", shared + "/ending");
    const wait = setInterval(() => { if (existsSync(shared + "/end-now")) { clearInterval(wait); pass(frame); } }, 20);
    return;
  }
  const turn = frame.params?.turn?.id ?? frame.params?.turnId;
  if (frame.method === "turn/started") { running = turn; writeFileSync(turnFile, JSON.stringify({ id: turn, status: "inProgress", items: [] })); }
  if (frame.method === "turn/completed") { running = null; writeFileSync(turnFile, JSON.stringify({ id: turn, status: "completed", items: [] })); }
  if (frame.method === "item/tool/call") frame.params.arguments = JSON.parse(readFileSync(shared + "/result.json", "utf8"));
  if (frame.method === "turn/completed") write({ type: "message", message: { role: "assistant", content: "Checked." } });
  process.stdout.write(JSON.stringify(frame).replaceAll("codex-thread-1", thread).replaceAll("codex-account-session", thread) + "\\n");
};
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "thread/start") {
    thread = randomUUID();
    write({ type: "session", version: 3, id: thread });
    log({ event: "start", thread });
  }
  if (method === "thread/resume") {
    log({ event: "resume", thread: params.threadId });
    const refused = existsSync(shared + "/refuse-next-resume");
    if (refused) rmSync(shared + "/refuse-next-resume");
    if (refused || params.threadId !== thread) {
      process.stdout.write(JSON.stringify({ id, error: { code: -32000, message: "Provider request failed." } }) + "\\n");
      return;
    }
  }
  if (method === "thread/read") {
    let last = lastTurn();
    if (last?.status === "inProgress" && last.id !== running) last = { ...last, status: "failed", error: { code: "provider_turn_lost_on_restore",
      recoverable: true, message: "The previous Pi turn was lost when its process stopped." } };
    process.stdout.write(JSON.stringify({ id, result: { thread: { id: thread, turns: last ? [last] : [] } } }) + "\\n");
    return;
  }
  if (method === "turn/interrupt" && asks) {
    clearInterval(asks); asks = null; tool.kill("SIGKILL"); held = false;
    writeFileSync(turnFile, JSON.stringify({ id: running, status: "interrupted", items: [] }));
    for (const frame of [{ id, result: {} }, { method: "turn/completed", params: { threadId: thread, turn: { id: running, status: "interrupted", items: [] } } }]) {
      process.stdout.write(JSON.stringify(frame) + "\\n");
    }
    running = null;
    return;
  }
  if (method === "turn/start") {
    const text = JSON.stringify(params.input), before = lines().filter(entry => entry.message?.role === "user").length;
    write({ type: "message", message: { role: "user", content: text } });
    log({ event: "turn", thread, text, before });
    if (existsSync(shared + "/work-next-turn")) { renameSync(shared + "/work-next-turn", shared + "/working"); work(); }
    if (existsSync(shared + "/hold-next-turn")) { renameSync(shared + "/hold-next-turn", shared + "/held"); held = true; }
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

/** Everything in this box but its first process and the provider's: a stop leaves nothing alive, and keeps the files. */
const space = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/pid`); } catch { return null; } };
const isRunner = (id: string) => {
  try {
    return readFileSync(`/proc/${id}/cmdline`, "utf8").includes("\0--runner-id\0")
      && !/\) Z [^)]*$/.test(readFileSync(`/proc/${id}/stat`, "utf8"));
  } catch { return false; }
};
/** The Runners that live in the box of this process. */
const runnersOf = (pid: number) => readdirSync("/proc").filter(id => /^\d+$/.test(id) && space(id) === space(pid) && isRunner(id));
const inside = (id: string) => { try { return Number(/^NSpid:.*\t(\d+)$/m.exec(readFileSync(`/proc/${id}/status`, "utf8"))?.[1]); } catch { return 0; } };
/** All of it stands still, or goes on where it was. */
function signalAll(pid: number, signal: "SIGSTOP" | "SIGCONT") {
  const own = space(pid), done = new Set<string>();
  if (!own || own === space(process.pid)) return;
  for (let more = true; more;) {
    more = false;
    for (const id of readdirSync("/proc")) if (/^\d+$/.test(id) && !done.has(id) && space(id) === own && inside(id) > 2) {
      more = true;
      done.add(id);
      try { process.kill(Number(id), signal); } catch { /* already gone */ }
    }
  }
}
function killAll(pid: number, runnerOnly = false) {
  const own = space(pid);
  if (!own || own === space(process.pid)) return;
  for (let left = true; left;) {
    left = false;
    for (const id of readdirSync("/proc")) if (/^\d+$/.test(id) && space(id) === own && inside(id) > 2 && (!runnerOnly || isRunner(id))) {
      left = true;
      try { process.kill(Number(id), "SIGKILL"); } catch { /* already gone */ }
    }
  }
}

/** Each command a provider runs gets a scope of its own, and everything the command leaves running stays in it. This machine's part
 * of that, or null where nobody may make one. */
const scopes = (() => {
  try {
    const own = join("/sys/fs/cgroup", /^0::(.*)$/m.exec(readFileSync("/proc/self/cgroup", "utf8"))![1]!);
    accessSync(own, constants.W_OK);
    return own;
  } catch { return null; }
})();
export const scopesSupported = scopes !== null;

async function startBox(root: string, tls: { key: Buffer; cert: Buffer }) {
  const files = join(root, "files");
  await mkdir(files, { recursive: true });
  const boot = join(root, "boot-id");
  await writeFile(boot, `${randomUUID()}\n`);
  const socket = join(root, "in.sock"), commands = join(root, "run.sock"), router = join(root, "router.cjs");
  const scopeRoot = scopes && join(scopes, `box-${randomUUID().slice(0, 8)}`);
  // The provider's own process in the box: it passes connections on to the Runner and runs the commands it is asked for.
  await writeFile(router, `
const { createConnection, createServer } = require("node:net");
${boxCommandServer(commands, scopeRoot)}
createServer(outer => {
  const inner = createConnection({ host: "127.0.0.1", port: ${PAPERCLIP_RUNNER_INGRESS_PORT} });
  for (const end of [outer, inner]) end.on("error", () => { outer.destroy(); inner.destroy(); });
  outer.pipe(inner).pipe(outer);
}).listen(${JSON.stringify(socket)}, () => console.log("ready"));
`);
  const init = spawn("bwrap", [...boxArguments(files, boot), "--die-with-parent", "--info-fd", "3", "--", process.execPath, router],
    { stdio: ["ignore", "pipe", "inherit", "pipe"] });
  let info = "";
  init.stdio[3]!.on("data", chunk => { info += chunk; });
  const pid = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout!.once("data", () => resolve(JSON.parse(info)["child-pid"]));
  });
  const sockets = new Set<Socket>(), connections: [Socket, Socket][] = [];
  let unreachable = false;
  const server = createServer(tls, outer => {
    if (unreachable) { outer.on("error", () => undefined).destroy(); return; }
    const inner = createConnection(socket);
    for (const end of [outer, inner]) {
      sockets.add(end);
      end.on("close", () => sockets.delete(end));
      end.on("error", () => { outer.destroy(); inner.destroy(); });
    }
    outer.pipe(inner).pipe(outer);
    connections.push([outer, inner]);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("No ingress port");
  /** The host's path of a file named as the box names it. */
  const outside = (path: string) => path === HOME || path.startsWith(`${HOME}/`) ? join(files, path.slice(HOME.length)) : path;
  const run = (request: object) => runBoxCommand(commands, request);
  /** What the server says no longer arrives. What the Runner says still does. */
  const loseReceipts = () => { for (const [outer, inner] of connections) { outer.unpipe(inner); outer.resume(); } };
  let asleep = false;
  /** As measured on the real provider: a stop keeps the disk and freezes the machine. A wake within some minutes lets every process
   * go on. Only a later one is a new start, with another boot. */
  const sleep = () => {
    asleep = true;
    signalAll(pid, "SIGSTOP");
    for (const end of sockets) end.destroy();
  };
  const wake = async (restarted: boolean) => {
    if (!asleep) return;
    if (restarted) { killAll(pid); await writeFile(boot, `${randomUUID()}\n`); } else signalAll(pid, "SIGCONT");
    asleep = false;
  };
  /** The provider's way to the Runner's port breaks, and is there again after a while. */
  const breakWay = async (during: () => Promise<unknown>) => {
    unreachable = true;
    for (const end of sockets) end.destroy();
    await during();
    unreachable = false;
  };
  return { pid, files, breakWay, sleep, wake, asleep: () => asleep, loseReceipts, outside, run, url: `wss://127.0.0.1:${address.port}`, halt: (runnerOnly?: boolean) => killAll(pid, runnerOnly), async stop() {
    killAll(pid);
    for (const end of sockets) end.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
    const stopped = new Promise(resolve => init.once("close", resolve));
    try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
    await stopped;
    // A scope goes once nothing is in it.
    if (scopeRoot && existsSync(scopeRoot)) await expect.poll(async () => {
      for (const name of await readdir(scopeRoot, { withFileTypes: true })) if (name.isDirectory()) await rmdir(join(scopeRoot, name.name)).catch(() => undefined);
      return await rmdir(scopeRoot).then(() => true, () => false);
    }, { timeout: 10_000 }).toBe(true);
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

export async function sandboxConversation(fixture: ReturnType<typeof nativeRestartFixture>) {
  const { companyId, runtimeRoot, temporary } = fixture.current;
  const db = createDb(temporary.connectionString) as unknown as Db;
  const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), pluginId = randomUUID(), environmentId = randomUUID();
  const root = join(runtimeRoot, issueId.slice(0, 8)), shared = join(root, "model");
  await mkdir(shared, { recursive: true });
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", join(root, "k"), "-out", join(root, "c"),
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const tls = { key: await readFile(join(root, "k")), cert: await readFile(join(root, "c")) };
  await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true, enableIsolatedWorkspaces: true, remoteWorkspaceStorageEnabled: true });
  const pack = await sealPack(join(root, "pack"), shared);

  const boxes = new Map<string, Box>();
  let loseNextSave = false, sleepLong = false;
  /** How the server's next looks at the Runner's process go unanswered. */
  let badLooks: ("lost" | "hangs" | "no home" | { says: string })[] = [];
  let looks = 0;
  /** When files were read out of a box that had slept, and the lines that the working tool had written by then. */
  const readAfterWake: { at: number; lines: number }[] = [];
  let woken = false;
  const toolLines = () => [...boxes.values()].flatMap(({ files }) => existsSync(join(files, "tool.log"))
    ? readFileSync(join(files, "tool.log"), "utf8").trim().split("\n") : []).length;
  const boxOf = (id: string) => {
    const box = boxes.get(id);
    if (!box) throw new Error("boat_sandbox_not_found");
    if (box.asleep()) throw new Error("Boat box is stopped; resume it through Paperclip");
    return box;
  };
  async function sync(box: Box, direction: "in" | "out", operations: { operationId: string; files: { sourcePath: string; targetPath: string;
    kind: string; mode?: number; exclude?: string[] }[]; postUploadCommands?: { command: string; cwd?: string; timeoutMs?: number }[] }[]) {
    const done = [];
    for (const { operationId, files, postUploadCommands } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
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
  const execute = (box: Box, { command, args = [], cwd = HOME, env, stdin, timeoutMs = 30_000, scope }: { command: string; args?: string[];
    cwd?: string; env?: Record<string, string>; stdin?: string; timeoutMs?: number; scope?: string }) =>
    box.run({ command, args, cwd, stdin, timeoutMs, scope, env: { PATH: process.env.PATH, HOME, TAR_OPTIONS: "--no-same-owner", ...env } });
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
    if (method === "environmentAcquireLease") {
      const providerLeaseId = randomUUID();
      boxes.set(providerLeaseId, await startBox(join(root, `b-${providerLeaseId.slice(0, 8)}`), tls));
      return { providerLeaseId, metadata: { remoteCwd: HOME } };
    }
    if (method === "environmentResumeLease") {
      const box = boxes.get(id);
      if (!box) return { providerLeaseId: null, metadata: { expired: true } };
      if (box.asleep()) { await box.wake(sleepLong); woken = true; }
      return { providerLeaseId: id, metadata: { remoteCwd: params.requestedCwd ?? HOME } };
    }
    if (method === "environmentReleaseLease") return undefined;
    // As the real provider answers: a box that is gone is "destroyed", also when it is asked to stop.
    if (method === "environmentStopLease") {
      boxes.get(id)?.sleep();
      return { state: boxes.has(id) ? "stopped" : "destroyed", providerLeaseId: id };
    }
    if (method === "environmentInspectLease") return { state: boxes.has(id) ? boxes.get(id)!.asleep() ? "stopped" : "active" : "destroyed", providerLeaseId: id };
    if (method === "environmentDestroyLease") {
      await boxes.get(id)?.stop();
      boxes.delete(id);
      return { state: "destroyed", providerLeaseId: id };
    }
    if (method === "environmentRealizeWorkspace") return { cwd: HOME };
    if (method === "environmentExecute" && params.args?.[2] === "paperclip-runner-monitor") {
      looks++;
      const look = badLooks.shift();
      if (look === "lost") return { exitCode: null, signal: null, timedOut: false, stdout: "", stderr: "Boat lost the command when the sandbox stopped or restarted; its result is unknown." };
      if (typeof look === "object") throw new Error(look.says);
      if (look === "hangs") {
        await new Promise(resolve => setTimeout(resolve, params.timeoutMs));
        return { exitCode: null, signal: null, timedOut: true, stdout: "", stderr: "Command exceeded its budget; termination is not confirmed." };
      }
      // The home folder of a woken box is not there yet: nothing can start in it, and no file in it can be read.
      if (look === "no home") {
        const away = (path: string) => path === HOME || path.startsWith(`${HOME}/`) ? `/away${path}` : path;
        return execute(boxOf(id), { ...params, command: "sh", args: ["-c", 'cd -- "$0" || exit $?; exec "$@"', away(params.cwd ?? HOME), params.command, ...params.args.map(away)], cwd: "/" });
      }
    }
    if (method === "environmentExecute") return execute(boxOf(id), params);
    if (method === "environmentSyncIn") return sync(boxOf(id), "in", params.operations);
    if (method === "environmentSyncOut" && woken) readAfterWake.push({ at: Date.now(), lines: toolLines() });
    if (method === "environmentSyncOut") return sync(boxOf(id), "out", params.operations);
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
    const ask = channel(worker, (method, [params]) => provider(method, params));
    await ask("start", { companyId, agentId, issueId, owner, environmentId });
    return { wake: () => ask("wake"), say: words => ask("say", words), retry: () => ask("retry"),
      takeOver: () => ask("takeOver"), pause: () => ask("pause"), cancel: by => ask("cancel", by), round: () => ask("round"),
      async kill() {
        const gone = new Promise(resolve => worker.once("exit", resolve));
        if (worker.exitCode === null && worker.signalCode === null && worker.kill("SIGKILL")) await gone;
      } } as Controller & { kill(): Promise<void> };
  }
  /** What reached the model: the conversations it opened, and each turn with the turns it already knew. */
  const model = async () => existsSync(join(shared, "model.jsonl")) ? (await readFile(join(shared, "model.jsonl"), "utf8")).trim().split("\n")
    .map(line => JSON.parse(line) as { event: "start" | "resume" | "turn" | "ask"; thread: string; text?: string; before?: number; at?: number }) : [];
  return { db, companyId, issueId, agentId, startController,
    /** The next download of a saved folder fails once. */
    loseNextSave: () => { loseNextSave = true; },
    /** The Runner and its provider end, as they do when a box restarts, or the Runner alone. The box keeps its files. */
    stopRunner: (alone = false) => { for (const box of boxes.values()) box.halt(alone); },
    async loseBox() {
      for (const [id, box] of boxes) { boxes.delete(id); await box.stop(); }
    },
    /** The next turn begins and then says nothing more: whoever kills its Runner or its server cuts it. */
    holdNextTurn: () => writeFile(join(shared, "hold-next-turn"), ""),
    /** Somebody starts a program in the box that no Runner knows: a command of ours leaves it running, or it stands in another scope. */
    async startInBox(command: string, scope?: string) {
      const [box] = boxes.values();
      return Number((await execute(box!, { command: "sh", args: ["-c", `${command} >/dev/null 2>&1 & echo $!; sleep 1`], scope })).stdout);
    },
    /** Whether that program still runs. */
    async runsInBox(pid: number) {
      const [box] = boxes.values();
      return (await execute(box!, { command: "sh", args: ["-c", 'kill -0 "$0"', String(pid)] })).exitCode === 0;
    },
    /** The next turn works on by itself until somebody ends it. */
    workNextTurn: () => writeFile(join(shared, "work-next-turn"), ""),
    working: () => existsSync(join(shared, "working")),
    asleep: () => [...boxes.values()].every(box => box.asleep()),
    /** From now on a box sleeps so long that it starts anew. */
    sleepLong: () => { sleepLong = true; },
    readAfterWake, toolLines,
    /** The model's own clock: when the working turn asked it. */
    asks: async () => (await model()).filter(e => e.event === "ask").map(({ at }) => at!),
    /** For a while the way to the Runner is gone, and the server's looks at its process get such answers. */
    async loseSight(ms: number, answers: typeof badLooks = []) {
      badLooks = [...answers];
      looks = 0;
      const [box] = boxes.values();
      await box!.breakWay(() => new Promise(resolve => setTimeout(resolve, ms)));
    },
    looks: () => looks,
    /** The provider stops the box of its own, or starts the machine anew: every process is gone, and the boot is another. */
    async putToSleep(restart = false) {
      for (const box of boxes.values()) {
        box.sleep();
        if (restart) await box.wake(true);
      }
    },
    turnHeld: () => existsSync(join(shared, "held")),
    /** The next turn does its work and then waits for `endNow` before it ends. */
    askBeforeEnd: () => writeFile(join(shared, "ask-before-end"), ""),
    ending: () => existsSync(join(shared, "ending")),
    endNow: () => writeFile(join(shared, "end-now"), ""),
    loseReceipts: () => { for (const box of boxes.values()) box.loseReceipts(); },
    /** The processes of the Runners that live now. */
    runners: () => [...boxes.values()].flatMap(({ pid }) => runnersOf(pid)),
    /** What the Runner has written down and nobody has received yet. */
    async unreceived() {
      const events: string[] = [];
      for (const { files } of boxes.values()) for (const path of await readdir(files, { recursive: true })) if (path.endsWith("/runner/runner-state.json")) {
        const { outbox } = JSON.parse(await readFile(join(files, path), "utf8")) as { outbox: { eventType: string }[] };
        events.push(...outbox.map(({ eventType }) => eventType));
      }
      return events;
    },
    refuseNextResume: () => writeFile(join(shared, "refuse-next-resume"), ""),
    opens: async () => (await model()).filter(e => e.event === "start" || e.event === "resume").map(({ event, thread }) => ({ event, thread })),
    turns: async () => (await model()).filter(e => e.event === "turn").map(({ thread, before }) => ({ thread, before })),
    async close() {
      for (const worker of controllers) worker.kill("SIGKILL");
      for (const box of boxes.values()) await box.stop();
      for (const item of await readdir(root, { recursive: true, withFileTypes: true }).catch(() => [])) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700).catch(() => undefined);
      }
      await rm(root, { recursive: true, force: true });
    } };
}
