// A provider conversation can be opened and saved without ever getting a turn: the server stops before it sends the first one, or
// the start falls. The run that goes on with that conversation gives it what a first open gives it: the whole first message, with
// the handoff once. A conversation that may have had a turn never gets a second handoff.
// The product runs as its own server process, unmodified, on its own routes, with its own startup recovery and its real Runner. The
// scripted peers are outside it: the provider's program, which the server gets through its own settings, and a sandbox provider
// plugin whose sandboxes are directories here. The server is held at one of its own writes in the real database, so a case can stop
// it exactly there.
// Every case reads the first input which the provider received.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { constants, existsSync } from "node:fs";
import { copyFile, mkdir, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";
import { and, asc, eq, like } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, authUsers, boardApiKeys, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createBoardApiToken, hashBearerToken } from "../services/board-auth.js";
import { readNativeControllerRecovery } from "../services/native-runtime/native-controller-recovery.js";
import { sha256DirectoryTree } from "../services/native-runtime/native-session-executor.js";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { waitForCondition } from "./helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { writeLoopbackSandboxPlugin } from "./helpers/loopback-sandbox-plugin.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const HANDOFF = "## Fresh session handoff";
/** Hang guards, far above a normal case. */
const CASE_MS = 300_000, STEP_MS = 150_000, READY_MS = 180_000;
type Provider = "codex" | "pi_rpc";
/** Every case needs the real Runner, and no other program of this repository. */
const realRunnerIt = existsSync(defaultCapabilityRunnerdBinary()) ? it : it.skip;

// The provider: it speaks the app-server frames that the Runner's Codex and Pi drivers share, and keeps its conversations on
// disk. It records what it receives. It waits at a gate where a case made one, and ends when its Runner ends.
const standIn = (root: string) => `
const { appendFileSync, existsSync, readFileSync, writeFileSync } = require("node:fs");
const { readFile } = require("node:fs/promises");
const { randomUUID } = require("node:crypto");
const { createInterface } = require("node:readline");
const root = ${JSON.stringify(root)};
const record = value => appendFileSync(root + "/provider.jsonl", JSON.stringify(value) + "\\n");
const send = value => process.stdout.write(JSON.stringify(value) + "\\n");
const gate = name => {
  if (!existsSync(root + "/" + name)) return;
  record({ kind: "waits", threadId, text: name });
  return readFile(root + "/" + name).catch(() => undefined);
};
const saved = () => root + "/threads/" + threadId + ".json";
const last = () => existsSync(saved()) ? JSON.parse(readFileSync(saved(), "utf8")) : null;
if (process.argv[2] === "--version") { console.log("codex-cli 0.999.0"); process.exit(0); }
let threadId = null, turnId = null, tools = [];
const pending = new Map();
const call = (name, args) => new Promise(resolve => {
  const id = "tool-" + randomUUID();
  pending.set(id, resolve);
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
function settle(status, error) {
  writeFileSync(saved(), JSON.stringify({ id: turnId, status, items: [] }));
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status, ...(error ? { error } : {}) } } });
  turnId = null;
}
async function turn(input) {
  const text = (input ?? []).map(part => part.text ?? "").join("\\n");
  record({ kind: "input", threadId, text });
  await gate("turn");
  const reviewer = /ASK-REVIEW ([0-9a-f-]{36})/.exec(text)?.[1];
  const criteria = [...new Set([...text.matchAll(/"criterionIds":\\s*\\[([^\\]]*)\\]/g)].flatMap(match => JSON.parse("[" + match[1] + "]")))];
  if (tools.includes("resolve_review")) await call("resolve_review", { decision: "accept" });
  const result = await call("paperclip_finish", { schema: "paperclip.run_result.v1", summary: "The span is checked.", evidence: [], verification: [],
    artifacts: [], reportedWorkDisposition: reviewer ? "needs_review" : "done",
    attentionRequests: reviewer ? [{ kind: "review", summary: "Please review the work.", ownerClass: "agent", targetAgentId: reviewer }] : [],
    completionClaim: { contractRevision: /"revision":\\s*"([^"]+)"/.exec(text)?.[1] ?? "1", objectiveSatisfied: true, remainingWork: [],
      criteria: (criteria.length ? criteria : ["objective"]).map(criterionId => ({ criterionId, status: "satisfied", evidenceRefs: [] })) } });
  record({ kind: "finish", threadId, result });
  send({ method: "item/completed", params: { threadId, turnId, item: { id: "answer-" + randomUUID(), type: "agentMessage", text: "Done." } } });
  settle("completed");
}
createInterface({ input: process.stdin }).on("line", async line => {
  const message = JSON.parse(line), { id, method, params } = message;
  if (!method) {
    pending.get(id)?.(message.error ? { error: message.error } : message.result);
    pending.delete(id);
  } else if (method === "initialize") send({ id, result: { user: { sessionId: "stand-in" }, serverInfo: { name: "stand-in", version: "1" } } });
  else if (method === "thread/start" || method === "thread/resume") {
    tools = (params?.dynamicTools ?? []).map(tool => tool.name);
    threadId = method === "thread/resume" && params?.threadId ? params.threadId : randomUUID();
    record({ kind: "open", method, threadId });
    if (method === "thread/start") writeFileSync(saved(), "null");
    else if (!existsSync(saved())) { send({ id, error: { code: -32600, message: "no rollout found for thread id " + threadId } }); return; }
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? "stand-in", modelProvider: "stand-in" } });
  } else if (method === "thread/read") {
    const before = last();
    // A real Codex says whether a turn runs. The Runner refuses a thread that doesn't.
    send({ id, result: { thread: { id: threadId, sessionId: threadId, status: { type: turnId ? "active" : "idle" }, turns: [...(before && before.id !== turnId ? [{ ...before, status: before.status === "inProgress" ? "interrupted" : before.status }] : []),
      ...(turnId ? [{ id: turnId, status: "inProgress" }] : [])] } } });
  } else if (method === "thread/turns/list") {
    const before = last();
    send({ id, result: { data: [...(turnId ? [{ id: turnId, status: "inProgress" }] : []),
      ...(before && before.id !== turnId ? [{ ...before, status: before.status === "inProgress" ? "interrupted" : before.status }] : [])], nextCursor: null } });
  } else if (method === "turn/steer") {
    record({ kind: "steer", threadId, text: (params?.input ?? []).map(part => part.text ?? "").join("\\n") });
    send({ id, result: { turnId } });
  } else if (method === "turn/start") {
    turnId = randomUUID();
    writeFileSync(saved(), JSON.stringify({ id: turnId, status: "inProgress", items: [] }));
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    // Answer after the Runner has the turn/start response, as a provider does.
    setImmediate(() => turn(params?.input).catch(error => { record({ kind: "error", text: String(error?.stack ?? error) }); settle("failed", { message: String(error) }); }));
  } else if (id !== undefined) send({ id, result: {} });
}).on("close", () => process.kill(process.pid, "SIGKILL"));
`;

/** A sealed provider pack that serves Pi only. Its Pi driver is this program. */
async function sealPiPack(root: string, driver: string) {
  const sha256 = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
  const file = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o755 });
    return { path, sha256: sha256(text) };
  };
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  await file("dist/cli/pi-rpc-command.sh", `#!/bin/sh\nexec '${driver}'\n`);
  await file("pi-resources/README.md", "No resources.\n");
  const artifacts = { nodeCommand: await file("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`),
    productionLock: await file("pnpm-lock.yaml", "lockfileVersion: '9.0'\n"),
    piProxy: await file("dist/cli/pi-app-server-proxy.cjs", "// The driver above has its own.\n"),
    piExecutable: await file("pi-runtime/cli.js", "// The driver above has its own.\n") };
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" }, runnerSourceRevision: "a".repeat(40),
    target: { platform: process.platform, architecture: process.arch }, distDigest: tree("dist").sha256, artifacts,
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") } };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: sha256(canonicalProviderPackJson(payload)) }));
  return root;
}

type Seen = { kind: "open" | "input" | "steer" | "waits" | "finish" | "error"; method?: string; threadId: string; text?: string; result?: unknown };
async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  return port;
}
const inputs = (entries: Seen[]) => entries.filter(entry => entry.kind === "input");
const opens = (entries: Seen[]) => entries.filter(entry => entry.kind === "open").map(entry => entry.method);
const copies = (text: string, part: string) => text.split(part).length - 1;

describe("a conversation that was opened and never got a turn", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root = "", origin = "", env: NodeJS.ProcessEnv;
  const storage = createMaintenanceS3Boundary();
  type Server = { child: ChildProcess; exited: Promise<void>; output: string[]; ready: boolean };
  let server: Server | undefined;
  /** What the servers of this file logged about a history that they could not read. */
  const unread: string[] = [];

  async function start() {
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), "--import", join(root, "installed-codex.mjs"), join(serverRoot, "src/index.ts")],
      { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env });
    const output: string[] = [];
    const exited = new Promise<void>(resolve => { child.once("exit", () => resolve()).once("error", () => resolve()); });
    // Owned from here on. A start that fails ends its server before the test goes on.
    const started: Server = server = { child, exited, output, ready: false };
    let timer: NodeJS.Timeout | undefined;
    await new Promise<void>((resolve, reject) => {
      timer = setTimeout(() => reject(new Error("The server was not ready by the deadline")), READY_MS);
      void exited.then(() => reject(new Error("The server exited before it was ready")));
      for (const stream of [child.stdout!, child.stderr!]) createInterface({ input: stream }).on("line", line => {
        output.push(line.slice(0, 300));
        if (/task's history (could not be read|was left out)/i.test(line)) unread.push(line);
        if (output.length > 200) output.shift();
        if (line.includes("Server startup recovery complete")) { started.ready = true; resolve(); }
      });
    }).catch(async (error: Error) => {
      await kill(started);
      throw new Error(`${error.message}:\n${output.slice(-40).join("\n")}`);
    }).finally(() => clearTimeout(timer));
  }
  async function kill(target = server) {
    target?.child.kill("SIGKILL");
    await target?.exited;
    if (server === target) server = undefined;
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("opened-without-turn-");
    db = createDb(database.connectionString);
    root = await mkdtemp(join(tmpdir(), "opened-without-turn-"));
    await mkdir(join(root, "threads"));
    await writeFile(join(root, "provider.jsonl"), "");
    // The temporary directory can be under a package of ES modules, so the script's name says CommonJS. The server copies the
    // Codex command into the sandbox under a name of its own, so the command is a launcher.
    await writeFile(join(root, "provider.cjs"), standIn(root));
    await writeFile(join(root, "provider"), `#!/bin/sh\nexec '${process.execPath}' '${join(root, "provider.cjs")}' "$@"\n`, { mode: 0o755 });
    // A local agent starts the Codex which is installed beside the server. Here that package is one with the same launcher.
    await mkdir(join(root, "installed-codex"));
    await writeFile(join(root, "installed-codex", "package.json"), JSON.stringify({ name: "@openai/codex", version: "0.999.0", bin: { codex: "codex" } }));
    await copyFile(join(root, "provider"), join(root, "installed-codex", "codex"));
    await writeFile(join(root, "installed-codex.mjs"), `import { registerHooks } from "node:module";
registerHooks({ resolve: (name, context, next) => name === "@openai/codex/package.json"
  ? { url: ${JSON.stringify(pathToFileURL(join(root, "installed-codex", "package.json")).href)}, shortCircuit: true } : next(name, context) });
`);
    const [port, runnerPort] = await Promise.all([freePort(), freePort()]);
    const certificate = await writeLoopbackSandboxPlugin(join(root, "plugin"), join(root, "boxes"), runnerPort);
    // The Runner of the sandbox, on a port that is free here.
    execFileSync("cc", ["-x", "c", "-o", join(root, "runnerd"), "-"], { input: `#include <string.h>\n#include <unistd.h>
      int main(int argc, char **argv) {
        for (int i = 1; i + 1 < argc; i++) if (strcmp(argv[i], "--listen-port") == 0) argv[i + 1] = "${runnerPort}";
        execv(${JSON.stringify(defaultCapabilityRunnerdBinary())}, argv);
        return 127;
      }` });
    await writeFile(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    // A sandbox's task directory is saved to object storage.
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    origin = `http://127.0.0.1:${port}`;
    await writeFile(join(root, "config.json"), JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(root, "backups") } },
      logging: { mode: "file", logDir: join(root, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    // The next server process gets the same secrets, home and port, as the same installation does.
    env = {
      PATH: process.env.PATH, NODE_EXTRA_CA_CERTS: certificate, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test",
      PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: "opened-without-turn",
      PAPERCLIP_RUNNER_STATE_DIR: join(root, "state"), CODEX_HOME: join(root, "codex"), OPENAI_API_KEY: "fixture-key",
      PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(root, "runnerd"), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: join(root, "provider"),
      PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: await sealPiPack(join(root, "pack"), join(root, "provider")),
      PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
      PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(storage.server.address() as AddressInfo).port}`, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_EC2_METADATA_DISABLED: "true", AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture",
      DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin,
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
    };
    await start();
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    await api("POST", "/plugins/install", { packageName: join(root, "plugin"), isLocalPath: true });
  }, 300_000);

  // A case that stopped between the two servers leaves none, or one that is not ready.
  beforeEach(async () => { if (!server?.ready) { await kill(); await start(); } }, 240_000);

  afterEach(async () => {
    // A case that stopped half way must not leave a gate, a held write or a failing one to the next one.
    for (const end of [...left]) await end();
  });

  afterAll(async () => {
    await kill();
    // A Runner outlives its server, which saved the process number of each. The ones that are left still have this file's directory in their command.
    const started = await db?.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.eventType, "native.process_identity_recorded"));
    for (const pid of new Set(started?.map(event => String(event.payload?.processPid)))) {
      if (root && spawnSync("ps", ["-p", pid, "-o", "args="], { encoding: "utf8" }).stdout.includes(root)) process.kill(Number(pid), "SIGKILL");
    }
    storage.server.closeAllConnections();
    storage.server.close();
    await db?.$client.end();
    await database?.cleanup();
    // The server keeps some of its files read-only.
    if (root) { execFileSync("chmod", ["-R", "u+w", root]); await rm(root, { recursive: true, force: true }); }
  }, 120_000);

  /** Asks the server as the person at its own machine, or as the one whose key this is. */
  async function api<T = { id: string }>(method: string, path: string, body?: unknown, key?: string): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { "content-type": "application/json", ...(key && { authorization: `Bearer ${key}` }) },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 400)}${response.status < 500 ? "" : `\n${server?.output.slice(-60).join("\n")}`}`).toBe(true);
    return (text ? JSON.parse(text) : null) as T;
  }
  const seen = async () => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").filter(Boolean).map(line => JSON.parse(line) as Seen);

  /** What a case still has to end. */
  const left = new Set<() => Promise<void>>();
  /** The provider waits where this gate is, until the case removes it or the provider dies. It says itself that it waits: any program of
   * this machine can open a named pipe. */
  async function gate(name: string) {
    const path = join(root, name), before = (await seen()).length;
    execFileSync("mkfifo", [path]);
    const holder = await open(path, constants.O_RDWR);
    const remove = async () => { left.delete(remove); await rm(path); await holder.close(); };
    left.add(remove);
    return { remove, reached: () => waitForCondition(`the provider waits at "${name}"`, async () =>
      (await seen()).slice(before).some(entry => entry.kind === "waits" && entry.text === name), STEP_MS) };
  }

  /** A company with one agent on this provider. Each agent has its own sandbox environment. */
  async function company(provider: Provider, { local = false, lifecycleMode = "per_turn" } = {}) {
    const companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    // Inserted, because the route first checks a new agent's provider account, and the scripted provider has none.
    const agent = async (name: string) => {
      const environment = local ? { id: null } : await api("POST", `/companies/${companyId}/environments`, { name: `${name} ${companyId}`, driver: "sandbox", config: { provider: "loopback" } });
      const [row] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "active", adapterType: "paperclip_runner",
        defaultEnvironmentId: environment.id, adapterConfig: { provider, lifecycleMode,
          ...(provider === "codex" ? { model: "test-model" } : { model: "example/model", piRpcThinkingLevel: "low" }) },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, permissions: {} }).returning({ id: agents.id });
      return row!.id;
    };
    const agentId = await agent("Worker");
    const runs = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const events = (runId: string, eventType: string) => db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, eventType)));
    /** How the server started this run again. A server that starts looks for such runs twice. When its own start of the run is
     * still under way at the second look, it records that it waits for it. Whether that happens depends on the machine's speed. */
    const disposition = async (runId: string) => (await events(runId, "native.recovery.transition"))
      .filter(event => event.payload?.reason !== "current_controller_preparing").map(event => event.payload?.runnerDisposition);
    /** The task's run number `count` ended well (or as `ends` says), and the server has settled it and let the task go. */
    async function ended(issueId: string, count: number, ends = ["succeeded"]) {
      // One query, because the server moves these three together when it starts the run again itself.
      const read = async () => (await db.select({ run: heartbeatRuns, next: nativeRunFinalizations.nextAttemptAt, holder: issues.executionRunId }).from(heartbeatRuns)
        .innerJoin(issues, eq(issues.id, heartbeatRuns.issueId)).leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt)).offset(count - 1).limit(1))[0];
      let row = await read();
      await waitForCondition(`run ${count} ends`, async () => {
        row = await read();
        if (!row || row.next || ["queued", "running", "scheduled_retry"].includes(row.run.status)) return false;
        const { id, status } = row.run;
        if (status === "succeeded" && row.holder === id) return false;
        return (await events(id, "lifecycle")).some(event => event.message === "task.run.measured" && event.payload?.outcome === status);
      }, STEP_MS).catch(async (error: Error) => {
        throw new Error(`${error.message}: ${JSON.stringify((await runs(issueId)).map(run => [run.status, run.errorCode, run.error?.slice(0, 200)]))}`);
      });
      expect(ends, row!.run.error ?? "run").toContain(row!.run.status);
      return row!.run;
    }
    const issue = async (body: object) => (await api("POST", `/companies/${companyId}/issues`, { title: "Check the bridge", description: "Look at the first span.",
      status: "todo", priority: "medium", workspaceSelection: { kind: "task_directory" }, ...body })).id;
    const comment = (issueId: string, body: string, key?: string) => api("POST", `/issues/${issueId}/comments`, { body, reopen: true }, key);
    /** A person of this company, with a key. */
    async function person(name: string) {
      const id = randomUUID(), key = createBoardApiToken(), now = new Date();
      await db.insert(authUsers).values({ id, name, email: `${id}@example.test`, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, membershipRole: "owner", status: "active" });
      await db.insert(boardApiKeys).values({ userId: id, name, keyHash: hashBearerToken(key) });
      return key;
    }
    /** A task whose first conversation is finished, with notes from it. Only the handoff puts the text of notes into an input. */
    async function finishedTurn() {
      const from = (await seen()).length, issueId = await issue({ assigneeAgentId: agentId }), first = await ended(issueId, 1), marker = `marker-${randomUUID()}`;
      await api("PUT", `/issues/${issueId}/documents/notes`, { title: "Notes", format: "markdown", body: `The first span: ${marker}` });
      return { issueId, first, threadId: inputs((await seen()).slice(from))[0]!.threadId, marker };
    }
    /** The same, and a person then starts a new conversation for the task. */
    async function beforeNewConversation() {
      const turn = await finishedTurn();
      await api("POST", `/agents/${agentId}/runtime-state/reset-session`, { taskKey: turn.issueId });
      return turn;
    }
    return { companyId, person, events, agent, agentId, ended, disposition, issue, comment, runs, finishedTurn, beforeNewConversation };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  /** The server waits in the database, at a lock which the case holds until it lets go. */
  type Held = { reached(): Promise<void>; release(): Promise<void> };
  let holds = 4711;
  /** `arm` says where the server does this wait, and gives back what ends that. Each hold has a lock of its own. */
  async function holdWhere(arm: (wait: string) => Promise<() => Promise<unknown>>): Promise<Held> {
    const holder = await db.$client.reserve(), lock = holds++;
    await holder.unsafe(`select pg_advisory_lock(${lock})`);
    const disarm = await arm(`perform pg_advisory_xact_lock(${lock});`);
    const waiting = () => db.$client.unsafe(`select pid from pg_locks where locktype = 'advisory' and objid = ${lock} and not granted`);
    const held = {
      reached: () => waitForCondition("the server waits in the database", async () => (await waiting()).length > 0, STEP_MS),
      release: async () => {
        left.delete(held.release);
        // A server that was stopped here never comes back for its answer: its transaction ends with it.
        if (!server) for (const { pid } of await waiting()) await db.$client.unsafe(`select pg_terminate_backend(${pid})`);
        await holder.unsafe(`select pg_advisory_unlock(${lock})`);
        holder.release();
        await disarm();
      },
    };
    left.add(held.release);
    return held;
  }
  /** The server waits at its next write to a run of this company that fits `when` (SQL about the row `old` and the row `new`). */
  const holdWrite = (c: Company, when: string) => holdWhere(async wait => {
    await db.$client.unsafe(`create or replace function wait_for_the_case() returns trigger language plpgsql as $$ begin ${wait} return new; end $$;
      create trigger wait_for_the_case before update on heartbeat_runs for each row
      when (new.company_id = '${c.companyId}' and ${when}) execute function wait_for_the_case()`);
    return () => db.$client.unsafe("drop trigger wait_for_the_case on heartbeat_runs");
  });
  /** What the database does (PL/pgSQL) when the one query comes that reads the task's documents for the handoff. It answers every other query as ever. */
  async function onHistoryRead(body: string) {
    await db.$client.unsafe(`create sequence history_reads;
      create function history_is_read(query text) returns boolean language plpgsql as $$ begin
        if query like '%case when "issue_documents"."key" = ''workflow''%' then ${body} end if; return true;
      end $$;
      alter table issue_documents rename to issue_documents_kept;
      create view issue_documents as select * from issue_documents_kept where history_is_read(current_query())`);
    return () => db.$client.unsafe(`drop view issue_documents; alter table issue_documents_kept rename to issue_documents;
      drop function history_is_read; drop sequence history_reads`);
  }
  /** The server waits in its read of the task's history. Unlike at a write, it holds nothing there that anybody else needs. */
  const holdHistory = () => holdWhere(onHistoryRead);
  /** The server has opened and saved the conversation, and waits before it reserves the first turn: for that it locks the task's row, which
   * the case shares. Call it before the message, and `opened` after it. */
  async function holdOpened(c: Company, issueId: string) {
    const conversationId = (row: string) => `${row}.runner_profile_json #>> '{sessionCheckpoint,providerSessionId}'`;
    const saves = await holdWrite(c, `${conversationId("new")} is not null and ${conversationId("old")} is null`);
    return { async opened() {
      await saves.reached();
      const holder = await db.$client.reserve(), [{ pid }] = await holder.unsafe("select pg_backend_pid() pid") as unknown as [{ pid: number }];
      await holder.unsafe("begin");
      let got = false;
      const row = holder.unsafe(`select id from issues where id = '${issueId}' for key share`).then(() => { got = true; });
      await waitForCondition("the case is next in line for the task's row", async () => got
        || (await db.$client.unsafe(`select 1 from pg_stat_activity where pid = ${pid} and wait_event_type = 'Lock'`)).length > 0, STEP_MS);
      await saves.release();
      await row;
      const waiting = () => db.$client.unsafe(`select pid from pg_stat_activity where ${pid} = any(pg_blocking_pids(pid))`);
      await waitForCondition("the server waits for the task's row", async () => (await waiting()).length > 0, STEP_MS);
      const release = async () => {
        left.delete(release);
        if (!server) for (const { pid: other } of await waiting()) await db.$client.unsafe(`select pg_terminate_backend(${other})`);
        await holder.unsafe("rollback");
        holder.release();
      };
      left.add(release);
      return release;
    } };
  }
  /** The history can't be read, the first `times` times or until the case ends it. */
  async function refuseHistory(times?: number) {
    const restore = await onHistoryRead(`${times ? `if nextval('history_reads') > ${times} then return true; end if;` : ""}
      raise exception 'canceling statement due to statement timeout' using errcode = '57014';`);
    const end = async () => { left.delete(end); await restore(); };
    left.add(end);
  }
  /** The server reserves a run's first turn right before it sends it, after everything that it reads for it. */
  const RESERVES_FIRST_TURN = "new.result_json ? 'firstTurnDispatchCommitted' and not coalesce(old.result_json, '{}') ? 'firstTurnDispatchCommitted'";
  /** The first checkpoint after that is the one that knows of the turn. */
  const SAVES_AFTER_FIRST_TURN = "old.result_json ? 'firstTurnDispatchCommitted' and new.runner_profile_json->'sessionCheckpoint' is distinct from old.runner_profile_json->'sessionCheckpoint'";

  /** The server's writes of this company that fit `when` fail, on this table: the first `times` of them, or all until the case ends it. */
  async function failWrite(c: Company, table: "heartbeat_runs" | "heartbeat_run_events", when: string, times?: number) {
    const name = `fail_${table}`;
    // A sequence counts also when the write that asked for its number is rolled back.
    await db.$client.unsafe(`create sequence ${name};
      create function ${name}() returns trigger language plpgsql as $$ begin ${times ? `if nextval('${name}') > ${times} then return new; end if;` : ""} raise exception 'The case refuses this write'; end $$;
      create trigger ${name} before ${table === "heartbeat_runs" ? "update" : "insert"} on ${table} for each row when (new.company_id = '${c.companyId}' and ${when}) execute function ${name}()`);
    const end = async () => { left.delete(end); await db.$client.unsafe(`drop trigger ${name} on ${table}; drop function ${name}; drop sequence ${name}`); };
    left.add(end);
    return end;
  }
  /** The text that the provider read as its task, or only the events, when it got no more than those. */
  const read = (entry: Seen) => { const message = JSON.parse(entry.text!); return (message.task?.prompt ?? message.events) as string; };
  /** What a first open gives a conversation: the guidance, the task and the handoff, with the marker that only the handoff carries. */
  const parts = (entry: Seen, marker: string, guidance: string) => { const text = read(entry); return { guidance: copies(text, guidance), task: Number(text.includes("Look at the first span.")),
    handoff: copies(text, HANDOFF), marker: copies(text, marker) }; };
  const FIRST_OPEN = { guidance: 1, task: 1, handoff: 1, marker: 1 };
  /** Two tasks of two companies differ only in their ids and times. */
  const withoutNames = (text: string) => text.replaceAll(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g, "<id>")
    .replaceAll(/\d{4}-\d\d-\d\dT[\d:.]+Z/g, "<time>").replaceAll(/\b[A-Z]+\d*-1\b/g, "<task>").replaceAll(/[0-9a-f]{64}/g, "<digest>");
  /** The guidance as the server saved it with the run's input. */
  const guidanceOf = (run: typeof heartbeatRuns.$inferSelect) => (run.runnerProfileJson as any).nativeExecutionInput.initialCommunicationGuidance as string;
  const conversation = (run: typeof heartbeatRuns.$inferSelect) => (run.runnerProfileJson as any)?.sessionCheckpoint?.providerSessionId as string | undefined;

  /** Ends the Runner of a local agent's run, by the process number that the server saved with the run. The provider ends with it. */
  function killRunnerOf(run: typeof heartbeatRuns.$inferSelect) {
    expect(run.processPid).toBeTruthy();
    expect(spawnSync("ps", ["-p", String(run.processPid), "-o", "args="], { encoding: "utf8" }).stdout).toContain("runnerd");
    process.kill(run.processPid!, "SIGKILL");
  }
  /** The server is stopped between the open of a conversation and its first turn: the conversation is saved, and the provider has had no input. */
  async function stopBeforeFirstTurn(c: Company, issueId: string, from: number, hold: Held) {
    await hold.reached();
    const cut = (await c.runs(issueId)).at(-1)!;
    expect(conversation(cut)).toBeTruthy();
    expect(inputs((await seen()).slice(from))).toEqual([]);
    await kill();
    await hold.release();
    return cut;
  }

  realRunnerIt.each(["pi_rpc", "codex"] as const)("the next server gives it the whole first message (%s)", async provider => {
    const c = await company(provider), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const hold = await holdWrite(c, RESERVES_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    const cut = await stopBeforeFirstTurn(c, issueId, from, hold);
    if (provider === "codex") {
      // The next server's read of the history takes long. It reserves the first turn all the same, so a Stop has no more time to land
      // before that than it had without the read. The message waits for the history.
      const slow = await holdHistory();
      await start();
      await slow.reached();
      await waitForCondition("the first turn is reserved", async () => (await c.runs(issueId))[1]!.resultJson?.firstTurnDispatchCommitted === true, STEP_MS);
      expect(inputs((await seen()).slice(from))).toEqual([]);
      await slow.release();
    } else await start();
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(await c.disposition(run.id)).toEqual(["reattach_remote_runner"]);
    // The Runner went on without the server, and the same conversation goes on in it.
    expect(opens(entries)).toEqual(["thread/start"]);
    expect(new Set(entries.map(entry => entry.threadId))).toEqual(new Set([conversation(cut)]));
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([FIRST_OPEN]);
    if (provider === "codex") return;

    // It has had a turn now. The next run finds nothing that says otherwise.
    const later = (await seen()).length;
    await c.comment(issueId, "Now the third span.");
    await c.ended(issueId, 3);
    const next = (await seen()).slice(later);
    expect(opens(next)).toEqual(["thread/resume"]);
    expect(new Set(next.map(entry => entry.threadId))).toEqual(new Set([conversation(cut)]));
    expect(inputs(next).map(entry => copies(entry.text!, HANDOFF))).toEqual([0]);
  }, CASE_MS);

  realRunnerIt("the third server gives it the whole first message, when the second one was stopped there too (pi_rpc)", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const first = await holdWrite(c, RESERVES_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    const cut = await stopBeforeFirstTurn(c, issueId, from, first);
    const second = await holdWrite(c, RESERVES_FIRST_TURN);
    await start();
    expect((await stopBeforeFirstTurn(c, issueId, from, second)).id).toBe(cut.id);
    await start();
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(opens(entries)).toEqual(["thread/start"]);
    expect(new Set(entries.map(entry => entry.threadId))).toEqual(new Set([conversation(cut)]));
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([FIRST_OPEN]);
    expect(inputs(entries).map(entry => copies(read(entry), "Now the second span."))).toEqual([1]);
  }, CASE_MS);

  realRunnerIt("a server that is told to stop there leaves the whole first message to the next one (pi_rpc)", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const hold = await holdOpened(c, issueId);
    await c.comment(issueId, "Now the second span.");
    const release = await hold.opened(), cut = (await c.runs(issueId)).at(-1)!, stopped = server!;
    expect(conversation(cut)).toBeTruthy();
    stopped.child.kill("SIGTERM");
    await waitForCondition("the server lets go of the run", async () =>
      (await c.events(cut.id, "native.recovery.transition")).some(event => event.payload?.restartKind === "graceful"), STEP_MS);
    // It goes on with the start that it was in, up to the message, and then ends.
    await release();
    await stopped.exited;
    server = undefined;
    expect(inputs((await seen()).slice(from))).toEqual([]);
    await start();
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([FIRST_OPEN]);
  }, CASE_MS);

  realRunnerIt("a person's Stop still ends it while the message waits for the history (codex)", async () => {
    const c = await company("codex"), { issueId } = await c.beforeNewConversation(), from = (await seen()).length;
    const hold = await holdWrite(c, RESERVES_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    const cut = await stopBeforeFirstTurn(c, issueId, from, hold), slow = await holdHistory();
    await start();
    await slow.reached();
    await waitForCondition("the first turn is reserved", async () => (await c.runs(issueId))[1]!.resultJson?.firstTurnDispatchCommitted === true, STEP_MS);
    await api("POST", `/heartbeat-runs/${cut.id}/cancel`, {});
    await slow.release();
    expect((await c.ended(issueId, 2, ["cancelled"])).id).toBe(cut.id);
    expect(inputs((await seen()).slice(from))).toEqual([]);
  }, CASE_MS);

  realRunnerIt("of two people who have written, the first message has the one whose turn it is, as on a first open (pi_rpc)", async () => {
    const firstMessage = async (stopped: boolean) => {
      const c = await company("pi_rpc"), { issueId } = await c.beforeNewConversation(), from = (await seen()).length;
      const [avery, robin] = [await c.person("Avery"), await c.person("Robin")], hold = await holdHistory();
      await c.comment(issueId, "Avery asks for the second span.", avery);
      await hold.reached();
      await c.comment(issueId, "Robin asks for the railing.", robin);
      const reserves = stopped ? await holdWrite(c, RESERVES_FIRST_TURN) : undefined;
      await hold.release();
      if (reserves) { await stopBeforeFirstTurn(c, issueId, from, reserves); await start(); }
      await c.ended(issueId, 2);
      // Robin's message comes later: into the running turn, or with a turn of its own.
      await waitForCondition("the provider has Robin's message", async () => (await seen()).slice(from).some(entry => entry.text?.includes("Robin asks")), STEP_MS);
      await c.ended(issueId, (await c.runs(issueId)).length);
      const first = inputs((await seen()).slice(from))[0]!.text!;
      expect(["Avery asks", "Robin asks"].map(part => first.includes(part))).toEqual([true, false]);
      expect(copies(first, HANDOFF)).toBe(1);
      return withoutNames(first);
    };
    const ordinary = await firstMessage(false);
    expect(await firstMessage(true)).toBe(ordinary);
  }, CASE_MS);

  realRunnerIt("the same server gives it the whole first message after its start fell (pi_rpc)", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    await failWrite(c, "heartbeat_runs", RESERVES_FIRST_TURN, 1);
    await c.comment(issueId, "Now the second span.");
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(await c.runs(issueId)).toHaveLength(2);
    expect(opens(entries)).toEqual(["thread/start", "thread/resume"]);
    expect(new Set(entries.map(entry => entry.threadId))).toEqual(new Set([conversation(run)]));
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([FIRST_OPEN]);
  }, CASE_MS);

  realRunnerIt("a new conversation that replaced a kept one gets the task and the handoff, not only the new events (pi_rpc)", async () => {
    const c = await company("pi_rpc"), { issueId, threadId, marker } = await c.finishedTurn(), from = (await seen()).length;
    await rm(join(root, "threads", `${threadId}.json`));
    const hold = await holdWrite(c, RESERVES_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    const cut = await stopBeforeFirstTurn(c, issueId, from, hold);
    // The run was prepared for the kept conversation: what it has for that one is the new events alone.
    expect((cut.runnerProfileJson as any).nativeExecutionInput.continuationPrompt).toContain("Now the second span.");
    expect(conversation(cut)).not.toBe(threadId);
    await start();
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(opens(entries)).toEqual(["thread/resume", "thread/start"]);
    expect(entries.at(-1)!.threadId).toBe(conversation(cut));
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([FIRST_OPEN]);
  }, CASE_MS);

  realRunnerIt("a kept conversation that gets replaced is not taken for one without a turn, so it brings no second handoff (codex)", async () => {
    const c = await company("codex", { local: true }), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    await c.comment(issueId, "Now the second span.");
    const kept = conversation(await c.ended(issueId, 2))!, thread = join(root, "threads", `${kept}.json`), saved = await readFile(thread);
    // The provider can't open the conversation, so the server opens another one. The case holds the first checkpoint that names that one.
    await rm(thread);
    const id = (row: string) => `${row}.runner_profile_json #>> '{sessionCheckpoint,providerSessionId}'`;
    const hold = await holdWrite(c, `${id("old")} = '${kept}' and ${id("new")} <> '${kept}'`);
    await c.comment(issueId, "Now the third span.");
    await hold.reached();
    const cut = (await c.runs(issueId)).at(-1)!;
    expect(opens((await seen()).slice(from)).slice(-2)).toEqual(["thread/resume", "thread/start"]);
    // What is saved names the kept conversation still, and that one has had its turns.
    expect(conversation(cut)).toBe(kept);
    expect((cut.runnerProfileJson as any).sessionCheckpoint).not.toHaveProperty("awaitingFirstTurn");
    await kill();
    killRunnerOf(cut);
    await hold.release();
    // The provider can open it again. The next server opens a conversation of its own all the same. The message goes there, once, as the
    // whole first message, and the kept conversation hears nothing more.
    await writeFile(thread, saved);
    const atCut = (await seen()).length;
    await start();
    const run = await c.ended(issueId, 3), later = inputs((await seen()).slice(atCut));
    expect(run.id).toBe(cut.id);
    expect(later.map(entry => ({ kept: entry.threadId === kept, here: entry.threadId === conversation(run), message: copies(read(entry), "Now the third span."),
      ...parts(entry, marker, guidanceOf(run)) }))).toEqual([{ kept: false, here: true, message: 1, ...FIRST_OPEN }]);
  }, CASE_MS);

  /** The whole first message, only without the history: nobody could read that. */
  const WITHOUT_HISTORY = { ...FIRST_OPEN, handoff: 0, marker: 0 };
  /** The log says once that this run's first message went out without the history, and nothing of the task. */
  const saidOnce = (runId: string) => {
    const lines = unread.filter(line => line.includes(runId) && /goes out without it|was left out/.test(line));
    expect(lines).toHaveLength(1);
    expect(lines[0]).not.toMatch(/span|bridge|Failed query/);
  };

  realRunnerIt("a history that can't be read stops no start of it on the same server, and the log says so (pi_rpc)", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    await refuseHistory();
    await c.comment(issueId, "Now the second span.");
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    // A start may fall on it. The message is answered all the same, in the conversation that was opened first.
    expect(opens(entries).filter(method => method === "thread/start")).toHaveLength(1);
    expect(new Set(entries.map(entry => entry.threadId))).toEqual(new Set([conversation(run)]));
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([WITHOUT_HISTORY]);
    saidOnce(run.id);
  }, CASE_MS);

  realRunnerIt("a history that can't be read stops no start of it on the next server, and the log says so (codex)", async () => {
    const c = await company("codex"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const hold = await holdWrite(c, RESERVES_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    const cut = await stopBeforeFirstTurn(c, issueId, from, hold);
    await refuseHistory();
    await start();
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(opens(entries)).toEqual(["thread/start"]);
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([WITHOUT_HISTORY]);
    saidOnce(run.id);
  }, CASE_MS);

  realRunnerIt("a read of the history that hangs holds the message up only for a while, and the log says so (codex)", async () => {
    const c = await company("codex"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const hold = await holdWrite(c, RESERVES_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    const cut = await stopBeforeFirstTurn(c, issueId, from, hold), slow = await holdHistory();
    await start();
    await slow.reached();
    // The read is let go only after the run has ended.
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    await slow.release();
    expect(run.id).toBe(cut.id);
    expect(inputs(entries).map(entry => parts(entry, marker, guidanceOf(run)))).toEqual([WITHOUT_HISTORY]);
    saidOnce(run.id);
  }, CASE_MS);

  // The provider is in the first turn, and only the checkpoint that would know of it can't be saved. The server starts the run again:
  // from the saved checkpoint, or, for a local agent whose session it keeps warm, from its own copy of that.
  realRunnerIt.each([["pi_rpc", {}], ["codex", { local: true, lifecycleMode: "warm" }]] as const)("a turn that only the checkpoint does not know brings no second handoff (%s, %j)", async (provider, how) => {
    const c = await company(provider, how), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const turn = await gate("turn"), save = await failWrite(c, "heartbeat_runs", SAVES_AFTER_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    await turn.reached();
    await waitForCondition("the start falls", async () => { const run = (await c.runs(issueId))[1]; return !!run && !["queued", "running"].includes(run.status); }, STEP_MS);
    const cut = (await c.runs(issueId))[1]!;
    expect((cut.runnerProfileJson as any).sessionCheckpoint).toMatchObject({ providerSessionId: expect.any(String), activeTurnId: null, terminalTurns: [] });
    await save();
    await turn.remove();
    const run = await c.ended(issueId, 2, ["succeeded", "failed"]), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(inputs(entries).map(entry => copies(entry.text!, HANDOFF)).filter(Boolean)).toEqual([1]);
    expect(inputs(entries).map(entry => copies(entry.text!, marker)).filter(Boolean)).toEqual([1]);
  }, CASE_MS);

  // The server and the Runner both die after the provider has the first message, and before the database has any sign of the turn.
  // A local agent, because its Runner dies with the machine that the server runs on.
  realRunnerIt("a server and a Runner that die right after the first message bring no second handoff (codex)", async () => {
    const c = await company("codex", { local: true }), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const turn = await gate("turn");
    const hold = await holdWhere(async wait => {
      await db.$client.unsafe(`create or replace function wait_for_the_case() returns trigger language plpgsql as $$ begin ${wait} return new; end $$;
        create trigger wait_for_the_case before update on heartbeat_runs for each row
        when (new.company_id = '${c.companyId}' and ${SAVES_AFTER_FIRST_TURN}) execute function wait_for_the_case();
        create trigger wait_for_the_event before insert on heartbeat_run_events for each row
        when (new.company_id = '${c.companyId}' and new.event_type like 'turn.%') execute function wait_for_the_case()`);
      return () => db.$client.unsafe("drop trigger wait_for_the_case on heartbeat_runs; drop trigger wait_for_the_event on heartbeat_run_events");
    });
    await c.comment(issueId, "Now the second span.");
    await turn.reached();
    await hold.reached();
    const cut = (await c.runs(issueId)).at(-1)!;
    expect(inputs((await seen()).slice(from)).map(entry => copies(entry.text!, HANDOFF))).toEqual([1]);
    expect(await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, cut.id), like(heartbeatRunEvents.eventType, "turn.%")))).toEqual([]);
    await kill();
    killRunnerOf(cut);
    await hold.release();
    await start();
    await turn.remove();
    expect((await c.ended(issueId, 2)).id).toBe(cut.id);
    const entries = (await seen()).slice(from);
    expect(new Set(entries.map(entry => entry.threadId)).size).toBe(1);
    // On a slow machine the next server now and then opens the conversation and sends the message once more. That is an older fault of its
    // own. However often something comes after the first message, the handoff must not be in it.
    const [opened, ...opensAfter] = opens(entries), [first, ...after] = inputs(entries).map(entry => `handoff ${copies(entry.text!, HANDOFF)}, marker ${copies(entry.text!, marker)}`);
    expect({ opened, opensAfter: [...new Set(opensAfter)], first, after: [...new Set(after)] })
      .toEqual({ opened: "thread/start", opensAfter: ["thread/resume"], first: "handoff 1, marker 1", after: ["handoff 0, marker 0"] });
  }, CASE_MS);

  realRunnerIt("control: the server is stopped after it sent the first turn, before a checkpoint knows of it", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const turn = await gate("turn"), hold = await holdWrite(c, SAVES_AFTER_FIRST_TURN);
    await c.comment(issueId, "Now the second span.");
    await turn.reached();
    await hold.reached();
    const cut = (await c.runs(issueId)).at(-1)!;
    expect((cut.runnerProfileJson as any).sessionCheckpoint).toMatchObject({ providerSessionId: expect.any(String), activeTurnId: null, terminalTurns: [] });
    // The recovery record still fits the saved conversation. Without that no other server could take the conversation over.
    expect(readNativeControllerRecovery(cut.runnerProfileJson!.nativeControllerRecovery, cut.runnerProfileJson!.sessionCheckpoint)).not.toBeNull();
    await kill();
    await hold.release();
    await start();
    await turn.remove();
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect(run.id).toBe(cut.id);
    expect(opens(entries)).toEqual(["thread/start"]);
    expect(inputs(entries).map(entry => [copies(entry.text!, HANDOFF), copies(entry.text!, marker)])).toEqual([[1, 1]]);
  }, CASE_MS);

  realRunnerIt("control: the first turn was sent, and neither its events nor a checkpoint could be saved", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const save = await failWrite(c, "heartbeat_runs", SAVES_AFTER_FIRST_TURN), events = await failWrite(c, "heartbeat_run_events", "new.event_type like 'turn.%'");
    await c.comment(issueId, "Now the second span.");
    await waitForCondition("the start falls", async () => { const run = (await c.runs(issueId))[1]; return !!run && !["queued", "running"].includes(run.status); }, STEP_MS);
    await save();
    await events();
    // The server can't always take up a run that lost this much. Either way the conversation has heard the handoff once.
    const run = await c.ended(issueId, 2, ["succeeded", "failed"]), entries = (await seen()).slice(from).filter(entry => entry.threadId === conversation(run));
    expect(inputs(entries).map(entry => copies(entry.text!, HANDOFF)).filter(Boolean)).toEqual([1]);
    expect(inputs(entries).map(entry => copies(entry.text!, marker)).filter(Boolean)).toEqual([1]);
  }, CASE_MS);

  realRunnerIt("control: nothing changes for a conversation that has had a turn", async () => {
    const secondInput = async (stopped: boolean) => {
      const c = await company("pi_rpc"), { issueId, threadId } = await c.finishedTurn(), from = (await seen()).length;
      const hold = stopped ? await holdWrite(c, RESERVES_FIRST_TURN) : undefined;
      await c.comment(issueId, "Now the second span.");
      if (hold) { await stopBeforeFirstTurn(c, issueId, from, hold); await start(); }
      await c.ended(issueId, 2);
      const entries = (await seen()).slice(from);
      expect(opens(entries)).toEqual(["thread/resume"]);
      expect(new Set(entries.map(entry => entry.threadId))).toEqual(new Set([threadId]));
      expect(inputs(entries)).toHaveLength(1);
      return withoutNames(inputs(entries)[0]!.text!);
    };
    const ordinary = await secondInput(false), stopped = await secondInput(true);
    expect(copies(ordinary, HANDOFF)).toBe(0);
    expect(stopped).toBe(ordinary);
  }, CASE_MS);

  realRunnerIt("control: a review gets no handoff text", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.finishedTurn(), reviewerId = await c.agent("Reviewer");
    const working = await gate("turn");
    await c.comment(issueId, `ASK-REVIEW ${reviewerId}`);
    await working.reached();
    const from = (await seen()).length, hold = await holdWrite(c, RESERVES_FIRST_TURN);
    await working.remove();
    await hold.reached();
    const cut = (await c.runs(issueId)).at(-1)!;
    expect(cut.agentId).toBe(reviewerId);
    expect(conversation(cut)).toBeTruthy();
    expect(inputs((await seen()).slice(from))).toEqual([]);
    await kill();
    await hold.release();
    await start();
    expect((await c.ended(issueId, 3)).id).toBe(cut.id);
    const entries = (await seen()).slice(from).filter(entry => entry.threadId === conversation(cut));
    expect(opens(entries)).toEqual(["thread/start"]);
    expect(inputs(entries).map(entry => [copies(entry.text!, HANDOFF), copies(entry.text!, marker)])).toEqual([[0, 0]]);
  }, CASE_MS);
});
