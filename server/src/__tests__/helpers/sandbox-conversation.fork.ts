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
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { fakeCodexAppServer, type nativeRestartFixture } from "./native-restart.js";
import { channel, type Controller } from "./sandbox-conversation.fork.test-worker.js";

const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const DRIVER = "dist/cli/pi-rpc-command.sh";
const PROVIDER = "boat";

/** Where every box keeps its files, as seen from inside it: the same path in each box, as a provider's boxes have. */
const HOME = "/box";
/** A box: the host's own files, its own directory at HOME, a network and processes of its own, and the ID of its own boot. */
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
const { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync } = require("node:fs");
const { basename, dirname, join } = require("node:path");
const { createInterface } = require("node:readline");
const shared = ${JSON.stringify(shared)};
const log = entry => appendFileSync(shared + "/model.jsonl", JSON.stringify({ ...entry, at: Date.now() }) + "\\n");
// As Pi keeps it: one folder for each session, named as the session's own folder in the box.
const state = process.env.PAPERCLIP_PI_RUNTIME_DIR, home = join(state, "pi-sessions", basename(dirname(state)));
const transcript = join(home, "session.jsonl");
mkdirSync(home, { recursive: true, mode: 0o700 });
const lines = () => existsSync(transcript) ? readFileSync(transcript, "utf8").trim().split("\\n").map(line => JSON.parse(line)) : [];
const write = entry => appendFileSync(transcript, JSON.stringify(entry) + "\\n");
// At work: it writes in the box for as long as it lives, and so does a program that its shell left behind.
const beat = who => setInterval(() => {
  try { appendFileSync("/box/beats.jsonl", JSON.stringify({ who, pid: process.pid, at: Date.now() }) + "\\n"); } catch {}
}, 100);
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", home + "/provider.json",
  ...${JSON.stringify(modelArgs)} ?? ["--terminal-result-file", shared + "/result.json"], "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
// The stand-in server knows one name for its conversation. The model's own name is in the transcript, and is both of its ids.
let thread = lines()[0]?.id, held = false;
// As Pi's driver does it: the turn that a person's Stop ends is a completed one, not an interrupted one.
let personStopped = false;
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  // Its turn never comes to its result.
  if (held && frame.method === "item/tool/call") return;
  if (frame.method === "item/tool/call") frame.params.arguments = JSON.parse(readFileSync(shared + "/result.json", "utf8"));
  if (frame.method === "turn/completed" && personStopped) { personStopped = false; frame.params.turn.status = "completed"; }
  if (frame.method === "turn/completed") write({ type: "message", message: { role: "assistant", content: "Checked." } });
  process.stdout.write(JSON.stringify(frame).replaceAll("codex-thread-1", thread).replaceAll("codex-account-session", thread) + "\\n");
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
    const refused = existsSync(shared + "/refuse-next-resume");
    if (refused) rmSync(shared + "/refuse-next-resume");
    if (refused || params.threadId !== thread) {
      process.stdout.write(JSON.stringify({ id, error: { code: -32000, message: "Provider request failed." } }) + "\\n");
      return;
    }
  }
  if (method === "turn/interrupt" && params.reason === "person_stop") personStopped = true;
  if (method === "turn/start") {
    const text = JSON.stringify(params.input), before = lines().filter(entry => entry.message?.role === "user").length;
    write({ type: "message", message: { role: "user", content: text } });
    log({ event: "turn", thread, text, before });
    held = existsSync(shared + "/hold-turns");
    if (held) {
      beat("model").unref();
      const left = "setInterval(()=>{try{require('fs').appendFileSync('/box/beats.jsonl',JSON.stringify({who:'program',pid:process.pid,at:Date.now()})+String.fromCharCode(10))}catch{}},100)";
      spawn("sh", ["-c", 'nohup setsid "$0" -e "$1" >/dev/null 2>&1 &', process.execPath, left], { stdio: "ignore" });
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

/** Everything in this box but its first process and the provider's: a stop leaves nothing alive, and keeps the files. */
function killAll(pid: number) {
  const space = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/pid`); } catch { return null; } };
  const inside = (id: string) => { try { return Number(/^NSpid:.*\t(\d+)$/m.exec(readFileSync(`/proc/${id}/status`, "utf8"))?.[1]); } catch { return 0; } };
  const own = space(pid);
  if (!own || own === space(process.pid)) return;
  for (let left = true; left;) {
    left = false;
    for (const id of readdirSync("/proc")) if (/^\d+$/.test(id) && space(id) === own && inside(id) > 2) {
      left = true;
      try { process.kill(Number(id), "SIGKILL"); } catch { /* already gone */ }
    }
  }
}

/** Every program in this box but its first process and the provider's. */
function programsIn(pid: number): number[] {
  const space = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/pid`); } catch { return null; } };
  const inside = (id: string) => { try { return Number(/^NSpid:.*\t(\d+)$/m.exec(readFileSync(`/proc/${id}/status`, "utf8"))?.[1]); } catch { return 0; } };
  const own = space(pid);
  return !own || own === space(process.pid) ? [] : readdirSync("/proc").filter(id => /^\d+$/.test(id) && space(id) === own && inside(id) > 2).map(Number);
}

/** Started again on the same files it is the same box after a new boot: nothing runs in it, and its boot has a new ID. */
async function startBox(root: string, tls: { key: Buffer; cert: Buffer }, reachable = () => true) {
  const files = join(root, "files"), boot = join(root, "boot_id");
  await mkdir(files, { recursive: true });
  await writeFile(boot, `${randomUUID()}\n`);
  const socket = join(root, "in.sock"), commands = join(root, "run.sock"), router = join(root, "router.cjs");
  for (const left of [socket, commands]) await rm(left, { force: true });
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
  const init = spawn("bwrap", [...boxArguments(files, boot), "--die-with-parent", "--info-fd", "3", "--", process.execPath, router],
    { stdio: ["ignore", "pipe", "inherit", "pipe"] });
  let info = "";
  init.stdio[3]!.on("data", chunk => { info += chunk; });
  const pid = await new Promise<number>((resolve, reject) => {
    init.once("error", reject).once("exit", code => reject(new Error(`The box stopped (${code})`)));
    init.stdout!.once("data", () => resolve(JSON.parse(info)["child-pid"]));
  });
  const sockets = new Set<Socket>();
  const server = createServer(tls, outer => {
    if (!reachable()) { outer.on("error", () => {}).destroy(); return; }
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
  /** The provider lays every program to sleep where it is, or lets it go on from there. */
  const signal = (name: "SIGSTOP" | "SIGCONT") => { for (const id of programsIn(pid)) try { process.kill(id, name); } catch { /* already gone */ } };
  return { pid, root, outside, run, signal, programs: () => programsIn(pid), url: `wss://127.0.0.1:${address.port}`, halt: () => killAll(pid),
    cut: () => { for (const end of sockets) end.destroy(); }, async stop() {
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
export function objectStorage(fixture: ReturnType<typeof nativeRestartFixture>, options?: Parameters<typeof createMaintenanceS3Boundary>[0]) {
  let atNextRead: ((key: string) => Promise<unknown>) | undefined;
  const storage = createMaintenanceS3Boundary({ ...options, beforeGet: async key => {
    const answer = await options?.beforeGet?.(key);
    if (!key.includes("/native-harness-backups/")) return answer;
    const during = atNextRead;
    atNextRead = undefined;
    await during?.(key);
    return answer;
  } });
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
  /** This happens while the next download of a saved conversation waits for its first byte. It is told which object that is. */
  return { ...storage, duringNextRead: (happens: (key: string) => Promise<unknown>) => { atNextRead = happens; },
    /** The saved conversations that the store has now: the digest of each object under its name. */
    saves: () => Object.fromEntries(storage.snapshot().objects.filter(({ key }) => key.includes("/native-harness-backups/"))
      .map(({ key, sha256 }) => [key, sha256])) };
}

/** How long this provider keeps a stopped box's machine: until then a wake brings its programs back as they were. */
const KEEPS_MACHINE_MS = 10 * 60_000;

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
  let loseNextSave = false, refusePacks = false;
  /** A provider that lays a stopped box to sleep with its programs, for the tests that ask for it. */
  const sleep = { on: false, wakes: true, stops: true, bootsAnew: true, failNextCommand: false,
    /** Whether a server's connection to the Runner in a box stands. The provider's own calls go another way. */
    reachable: true,
    /** What it says of a box that it is asked about, if not the truth; and how often it was asked. */
    says: null as "unknown" | "error" | null, asked: 0,
    /** What happens elsewhere just when a box is woken. */
    onWake: null as null | (() => Promise<unknown>),
    beforeStop: null as null | (() => Promise<void>),
    since: new Map<string, number>(),
    /** Each stop asked for, and each wake with what it brought back. */
    log: [] as { event: "stop" | "wake"; at: number; boot?: "same" | "new" }[], advanced: 0 };
  const boxOf = (id: string) => {
    const box = boxes.get(id);
    if (!box) throw new Error("boat_sandbox_not_found");
    if (sleep.since.has(id)) throw new Error("The sandbox is stopped");
    return box;
  };
  const now = () => Date.now() + sleep.advanced;
  async function layToSleep(id: string) {
    if (sleep.since.has(id)) return;
    boxOf(id).signal("SIGSTOP");
    boxOf(id).cut();
    sleep.since.set(id, now());
  }
  async function wakeUp(id: string) {
    const since = sleep.since.get(id), box = boxes.get(id)!;
    if (since === undefined) return;
    if (!sleep.wakes) throw new Error("resume refused");
    await sleep.onWake?.();
    const boot = sleep.bootsAnew && now() - since >= KEEPS_MACHINE_MS ? "new" : "same";
    if (boot === "new") {
      await box.stop();
      boxes.set(id, await startBox(box.root, tls, () => sleep.reachable));
    }
    sleep.log.push({ event: "wake", at: now(), boot });
    sleep.since.delete(id);
    if (boot === "same") box.signal("SIGCONT");
  }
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
        if (refusePacks && direction === "out" && file.sourcePath.endsWith("/workspace.pcws")) throw new Error("The signed download failed");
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
    box.run({ command, args, cwd, stdin, timeoutMs, env: { PATH: process.env.PATH, HOME, TAR_OPTIONS: "--no-same-owner", ...env } });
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
      boxes.set(providerLeaseId, await startBox(join(root, `b-${providerLeaseId.slice(0, 8)}`), tls, () => sleep.reachable));
      return { providerLeaseId, metadata: { remoteCwd: HOME } };
    }
    if (method === "environmentResumeLease") {
      if (boxes.has(id)) await wakeUp(id);
      return boxes.has(id) ? { providerLeaseId: id, metadata: { remoteCwd: params.requestedCwd ?? HOME } } : { providerLeaseId: null, metadata: { expired: true } };
    }
    if (method === "environmentReleaseLease") return undefined;
    if (method === "environmentStopLease" && sleep.on) {
      sleep.log.push({ event: "stop", at: now() });
      if (!boxes.has(id)) return { state: "destroyed", providerLeaseId: id };
      if (!sleep.stops) throw new Error("The provider did not confirm the stop");
      await sleep.beforeStop?.();
      await layToSleep(id);
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentStopLease") {
      boxOf(id).halt();
      return { state: "stopped", providerLeaseId: id };
    }
    if (method === "environmentInspectLease" && sleep.on) {
      sleep.asked += 1;
      if (sleep.says === "error") throw new Error("The provider did not answer");
      return { state: sleep.says ?? (!boxes.has(id) ? "destroyed" : sleep.since.has(id) ? "stopped" : "active"), providerLeaseId: id };
    }
    if (method === "environmentInspectLease") return boxes.has(id) ? { state: "running", providerLeaseId: id } : { state: "absent", providerLeaseId: id };
    if (method === "environmentDestroyLease") {
      await boxes.get(id)?.stop();
      boxes.delete(id);
      return { state: "destroyed", providerLeaseId: id };
    }
    if (method === "environmentRealizeWorkspace") return { cwd: HOME };
    if (method === "environmentExecute" && sleep.failNextCommand) {
      sleep.failNextCommand = false;
      throw new Error("The connection was reset");
    }
    if (method === "environmentExecute") return execute(boxOf(id), params);
    if (method === "environmentSyncIn") return sync(boxOf(id), "in", params.operations);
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
    return { wake: taskId => ask("wake", taskId ?? issueId), say: words => ask("say", words), retry: () => ask("retry"), stop: () => ask("stop"), dispatch: () => ask("dispatch"), pause: () => ask("pause"), serveWithRecovery: () => ask("serveWithRecovery"),
      serve: () => ask("serve"), standBy: on => ask("standBy", on), look: () => ask("look"), caughtUp: () => ask("caughtUp"), request: (method, path, body, key) => ask("request", method, path, body, key),
      async kill() {
        const gone = new Promise(resolve => worker.once("exit", resolve));
        if (worker.exitCode === null && worker.signalCode === null && worker.kill("SIGKILL")) await gone;
      } } as Controller & { kill(): Promise<void> };
  }
  /** What reached the model: the conversations it opened, and each turn with the turns it already knew. */
  const model = async () => existsSync(join(shared, "model.jsonl")) ? (await readFile(join(shared, "model.jsonl"), "utf8")).trim().split("\n")
    .map(line => JSON.parse(line) as { event: "start" | "resume" | "turn"; thread: string; text?: string; before?: number; at: number }) : [];
  return { db, companyId, agentId, issueId, owner, environmentId, startController, sleep, layToSleep, wakeUp, now,
    /** Where the server process that was started as this one (0 is the first) keeps its sessions. */
    sessions: (server: number) => join(root, `controller-${server}`, "sessions"),
    box: (id: string) => boxes.get(id)!, boxIds: () => [...boxes.keys()],
    /** From now on each turn stays open, and its model leaves a program of its own at work in the box. */
    holdTurns: (on: boolean) => on ? writeFile(join(shared, "hold-turns"), "") : rm(join(shared, "hold-turns"), { force: true }),
    /** What wrote in a box, and when. */
    beats: (id: string) => (existsSync(boxes.get(id)!.outside("/box/beats.jsonl")) ? readFileSync(boxes.get(id)!.outside("/box/beats.jsonl"), "utf8") : "").split("\n")
      .flatMap(line => { try { return [JSON.parse(line) as { who: "model" | "program"; pid: number; at: number }]; } catch { return []; } }),
    model,
    /** The next download of a saved folder fails once. */
    loseNextSave: () => { loseNextSave = true; },
    /** Reject the transfer of a packed workspace while the provider is unavailable. */
    refusePacks: (on: boolean) => { refusePacks = on; },
    boxes: () => boxes.size,
    /** The Runner and its provider end, as they do when a box restarts. The box keeps its files. */
    stopRunner: () => { for (const box of boxes.values()) box.halt(); },
    async loseBox() {
      for (const [id, box] of boxes) { boxes.delete(id); sleep.since.delete(id); await box.stop(); }
    },
    refuseNextResume: () => writeFile(join(shared, "refuse-next-resume"), ""),
    opens: async () => (await model()).filter(e => e.event !== "turn").map(({ event, thread }) => ({ event, thread })),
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
