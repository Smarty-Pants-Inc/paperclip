// A run can be started again before its provider conversation has opened: by the next server after this one died, or by the same
// server after its Runner did not start. The new conversation then gets the handoff that a first start gives it.
// The product runs as its own server process, unmodified, on its own routes, with its own startup recovery and its real Runner. The
// scripted peers are outside it: the provider's program, which the server gets through its own settings, and a sandbox provider
// plugin whose sandboxes are directories here.
// Every case reads the first input which the provider received.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { constants, existsSync } from "node:fs";
import { mkdir, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect } from "vitest";
import { agents, authUsers, boardApiKeys, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { sha256DirectoryTree } from "../services/native-runtime/native-session-executor.js";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { writeLoopbackSandboxPlugin } from "./helpers/loopback-sandbox-plugin.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const HANDOFF = "## Fresh session handoff";
/** Hang guards, far above a normal case. */
const CASE_MS = 300_000, STEP_MS = 150_000, READY_MS = 180_000;
type Provider = "codex" | "pi_rpc";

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
const gate = name => existsSync(root + "/" + name) ? readFile(root + "/" + name) : undefined;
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
    await gate("open");
    if (method === "thread/start") writeFileSync(saved(), "null");
    else if (!existsSync(saved())) { send({ id, error: { code: -32600, message: "no rollout found for thread id " + threadId } }); return; }
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? "stand-in", modelProvider: "stand-in" } });
  } else if (method === "thread/read") {
    const before = last();
    send({ id, result: { thread: { id: threadId, sessionId: threadId, turns: [...(before && before.id !== turnId ? [before] : []),
      ...(turnId ? [{ id: turnId, status: "inProgress" }] : [])] } } });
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

type Seen = { kind: "open" | "input" | "finish" | "error"; method?: string; threadId: string; text?: string; result?: unknown };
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

describe("a run started again before its provider conversation opened", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root = "", origin = "", env: NodeJS.ProcessEnv;
  const storage = createMaintenanceS3Boundary();
  type Server = { child: ChildProcess; exited: Promise<void>; output: string[]; ready: boolean };
  let server: Server | undefined;

  async function start() {
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")],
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
    database = await startEmbeddedPostgresTestDatabase("handoff-after-restart-");
    db = createDb(database.connectionString);
    root = await mkdtemp(join(tmpdir(), "handoff-after-restart-"));
    await mkdir(join(root, "threads"));
    await writeFile(join(root, "provider.jsonl"), "");
    // The temporary directory can be under a package of ES modules, so the script's name says CommonJS. The server copies the
    // Codex command into the sandbox under a name of its own, so the command is a launcher.
    await writeFile(join(root, "provider.cjs"), standIn(root));
    await writeFile(join(root, "provider"), `#!/bin/sh\nexec '${process.execPath}' '${join(root, "provider.cjs")}' "$@"\n`, { mode: 0o755 });
    const [port, runnerPort] = await Promise.all([freePort(), freePort()]);
    const certificate = await writeLoopbackSandboxPlugin(join(root, "plugin"), join(root, "boxes"), runnerPort);
    // While the file "silent" is there, the provider gives no answer to the question for a Runner's address.
    const worker = join(root, "plugin", "worker.js"), asked = "onEnvironmentRunnerIngressEndpoint({ lease, path }) {", program = await readFile(worker, "utf8");
    expect(program).toContain(asked);
    const upload = "onEnvironmentSyncIn: sync,";
    expect(program).toContain(upload);
    await writeFile(worker, program.replace(asked, `${asked}
      const waiting = ${JSON.stringify(join(root, "address"))};
      if (existsSync(waiting)) await (await import("node:fs/promises")).readFile(waiting);
      if (existsSync(${JSON.stringify(join(root, "silent"))})) throw new Error("The command's result is unconfirmed (possibly ran).");`)
      .replace(upload, `async onEnvironmentSyncIn(input) {
        if (existsSync(${JSON.stringify(join(root, "refuse-upload"))}) && input.operations.some(op => op.files.some(file => file.targetPath.includes("/sessions/"))))
          throw new Error("Boat signed upload failed: the transfer was refused");
        return sync(input);
      },`));
    // The Runner of the sandbox, on a port that is free here. Its next start fails when the file "port-taken" is there: it gets the
    // port that the server already holds. Each start is counted.
    execFileSync("cc", ["-x", "c", "-o", join(root, "runnerd"), "-"], { input: `#include <stdio.h>\n#include <string.h>\n#include <unistd.h>
      int main(int argc, char **argv) {
        for (int i = 1; i + 1 < argc; i++) if (strcmp(argv[i], "--listen-port") == 0) {
          int taken = unlink(${JSON.stringify(join(root, "port-taken"))}) == 0;
          argv[i + 1] = taken ? "${port}" : "${runnerPort}";
          FILE *starts = fopen(${JSON.stringify(join(root, "runner-starts"))}, "a");
          if (!starts) return 126;
          fputs(taken ? "port taken\\n" : "started\\n", starts);
          fclose(starts);
        }
        execv(${JSON.stringify(defaultCapabilityRunnerdBinary())}, argv);
        return 127;
      }` });
    await writeFile(join(root, "runner-starts"), "");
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
      PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: "handoff-after-restart",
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
    // A case that stopped half way must not leave a gate or a failing Runner to the next one.
    await rm(join(root, "silent"), { force: true });
    await rm(join(root, "refuse-upload"), { force: true });
    for (const name of ["open", "turn", "address"]) {
      const path = join(root, name);
      if (!existsSync(path)) continue;
      const waiting = await open(path, constants.O_RDWR | constants.O_NONBLOCK);
      await rm(path);
      await waiting.close();
    }
    await rm(join(root, "port-taken"), { force: true });
  });

  afterAll(async () => {
    await kill();
    // A Runner outlives its server. Every one that is left has a sandbox of this file in its command.
    if (root) spawnSync("pkill", ["-KILL", "-f", root]);
    storage.server.closeAllConnections();
    storage.server.close();
    await db?.$client.end();
    await database?.cleanup();
    // The server keeps some of its files read-only.
    if (root) { execFileSync("chmod", ["-R", "u+w", root]); await rm(root, { recursive: true, force: true }); }
  }, 120_000);

  async function api<T = { id: string }>(method: string, path: string, body?: unknown, token?: string): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 400)}${response.status < 500 ? "" : `\n${server?.output.slice(-60).join("\n")}`}`).toBe(true);
    return (text ? JSON.parse(text) : null) as T;
  }
  const seen = async () => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").filter(Boolean).map(line => JSON.parse(line) as Seen);

  /** The provider waits where this gate is, until the case opens it or the provider dies. */
  async function gate(name: "open" | "turn" | "address") {
    const path = join(root, name);
    execFileSync("mkfifo", [path]);
    // The write end opens when the provider waits there.
    const reached = open(path, "w");
    reached.catch(() => undefined);
    return { reached, async remove() { await rm(path); await (await reached).close(); } };
  }

  /** A company with one agent on this provider. Each agent has its own sandbox environment. */
  async function company(provider: Provider, keepsSandbox = false) {
    const companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    // Inserted, because the route first checks a new agent's provider account, and the scripted provider has none.
    const agent = async (name: string) => {
      const environment = await api("POST", `/companies/${companyId}/environments`, { name: `${name} ${companyId}`, driver: "sandbox",
        config: { provider: "loopback", ...(keepsSandbox ? { reuseLease: true } : {}) } });
      const [row] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "active", adapterType: "paperclip_runner",
        defaultEnvironmentId: environment.id, adapterConfig: { provider, ...(keepsSandbox ? { lifecycleMode: "warm", idleTimeoutMs: 1_000 } : { lifecycleMode: "per_turn" }),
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
    /** The task's run number `count` ended well, and the server has settled it and let the task go. */
    async function ended(issueId: string, count: number) {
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
      }, STEP_MS);
      expect(row!.run.status, row!.run.error ?? "run").toBe("succeeded");
      return row!.run;
    }
    const issue = async (body: object) => (await api("POST", `/companies/${companyId}/issues`, { title: "Check the bridge", description: "Look at the first span.",
      status: "todo", priority: "medium", workspaceSelection: { kind: "task_directory" }, ...body })).id;
    const comment = (issueId: string, body: string) => api("POST", `/issues/${issueId}/comments`, { body, reopen: true });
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
    return { companyId, agent, agentId, events, ended, disposition, issue, comment, runs, finishedTurn, beforeNewConversation };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  /** The provider reaches this gate. */
  async function reaches(c: Company, issueId: string, stop: Awaited<ReturnType<typeof gate>>) {
    let timer: NodeJS.Timeout | undefined;
    const late = new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error("The provider did not reach the gate")), STEP_MS); });
    await Promise.race([stop.reached, late]).catch(async error => {
      throw new Error(`${error.message}: ${JSON.stringify((await c.runs(issueId)).map(run => [run.status, run.error]))}`);
    }).finally(() => clearTimeout(timer));
  }

  /**
   * The server dies while the provider waits at this gate, and the next server process takes the run over by itself. The Runner and
   * the provider are in the sandbox, so they go on without the server.
   */
  async function replaceServer(c: Company, issueId: string, stop: Awaited<ReturnType<typeof gate>>, between?: () => Promise<unknown>) {
    await reaches(c, issueId, stop);
    const count = (await c.runs(issueId)).length, cut = (await c.runs(issueId)).at(-1)!;
    // The next server finds the run's saved input. Without it the run would only be prepared again from the start.
    expect(cut).toMatchObject({ status: "running", runnerProfileJson: { nativeExecutionInput: { binding: { runId: cut.id } } } });
    await kill();
    await between?.();
    await stop.remove();
    await start();
    expect((await c.ended(issueId, count)).id).toBe(cut.id);
    return { run: cut, disposition: await c.disposition(cut.id) };
  }

  /** The new conversation's one input holds the handoff once, and with it the marker from the earlier conversation. */
  function expectHandoff(entries: Seen[], marker: string) {
    expect(inputs(entries)).toHaveLength(1);
    const text = inputs(entries)[0]!.text!;
    expect({ handoff: copies(text, HANDOFF), marker: copies(text, marker) }).toEqual({ handoff: 1, marker: 1 });
  }

  realProcessIt.each(["pi_rpc", "codex"] as const)("the next server gives the new conversation the handoff (%s)", async provider => {
    const c = await company(provider), { issueId, first, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const stop = await gate("open");
    await c.comment(issueId, "Now the second span.");
    const { run, disposition } = await replaceServer(c, issueId, stop), entries = (await seen()).slice(from);
    expect(disposition).toEqual(["bootstrap_incomplete"]);
    expect(run.nativeSessionId).not.toBe(first.nativeSessionId);
    // The same run went on: nothing started another one.
    expect(await c.runs(issueId)).toHaveLength(2);
    expect(opens(entries)).toEqual(["thread/start", "thread/start"]);
    expectHandoff(entries, marker);
  }, CASE_MS);

  // A start that breaks off before it launches a Runner touches nothing. The restore of saved files meets its folder before the
  // task goes on: it must hand that folder back, because the conversation can only be opened where it worked.
  realProcessIt.each([["the server is killed", "a new sandbox for each turn", false], ["the server is killed", "a kept sandbox", true],
    ["the provider doesn't answer once", "a kept sandbox", true]] as const)("a message is heard once, in its own conversation, when %s before a Runner is launched (pi_rpc, %s)", async (breaks, _, keeps) => {
    const c = await company("pi_rpc", keeps), { issueId, threadId } = await c.finishedTurn(), from = (await seen()).length, marker = `marker-${randomUUID()}`;
    // A kept sandbox: the idle session closes first, or its Runner takes the message without a start.
    if (keeps) await waitForCondition("the idle session is closed", async () => (await db.execute(sql`select 1 from environment_leases where issue_id = ${issueId}::uuid
      and status not in ('active', 'pending_cleanup')`)).length > 0, STEP_MS);
    const killed = breaks === "the server is killed";
    if (!killed) await writeFile(join(root, "silent"), "");
    await c.comment(issueId, marker);
    if (killed) {
      // Watched without a pause: the launch comes soon after.
      for (const until = Date.now() + STEP_MS; Date.now() < until;) if ((await db.execute(sql`select 1 from native_runner_checkpoints saved
        join heartbeat_runs run on run.id = saved.run_id where run.issue_id = ${issueId}::uuid and run.status = 'running'`)).length) break;
      await kill();
    } else {
      await waitForCondition("the start breaks off", async () => (await c.runs(issueId))[1]?.status === "failed", STEP_MS);
      await rm(join(root, "silent"));
    }
    const cut = (await c.runs(issueId))[1]!;
    expect(await c.events(cut.id, "native.runner_launch_sent"), "no Runner was launched").toEqual([]);
    if (killed) await start();
    // The same run can't go on, so the task's next one answers.
    expect((await c.ended(issueId, 3)).nativeSessionId).toBe(cut.nativeSessionId);
    const entries = (await seen()).slice(from);
    expect(inputs(entries).map(entry => [entry.threadId, copies(entry.text!, marker)])).toEqual([[threadId, 1]]);
    expect(opens(entries)).toEqual(["thread/resume"]);
    const folders = (await c.runs(issueId)).map(run => (run.runnerProfileJson as { remoteWorkspace?: { remoteCwd?: string } }).remoteWorkspace?.remoteCwd);
    expect(folders, "in the same folder").toEqual(Array(3).fill(expect.stringContaining("/work/")));
    expect(new Set(folders).size, "in the same folder").toBe(1);
    expect(await db.execute(sql`select 1 from issue_attachments where issue_id = ${issueId}::uuid`), "no files of a run that never worked").toHaveLength(0);
  }, 400_000);

  async function savedConversation(c: Company, where: "task" | "chat") {
    const from = (await seen()).length;
    const issueId = where === "chat" ? (await api("POST", `/companies/${c.companyId}/chats/${c.agentId}`, {})).id
      : await c.issue({ assigneeAgentId: c.agentId });
    const say = (body: string, token?: string) => api("POST", `/issues/${issueId}/comments`,
      { body, clientRequestId: randomUUID(), reopen: true }, token);
    if (where === "chat") await say("Check the first span.");
    const first = await c.ended(issueId, 1);
    // A kept but idle Runner would take the next message without a start.
    await waitForCondition("the first sandbox is released", async () => (await db.execute(sql`select 1 from environment_leases
      where heartbeat_run_id = ${first.id}::uuid and released_at is not null and status not in ('active', 'pending_cleanup')`)).length > 0, STEP_MS);
    const thread = inputs((await seen()).slice(from))[0]!.threadId;
    return { issueId, say, first, thread };
  }

  async function otherMember(companyId: string) {
    const id = randomUUID(), token = randomUUID();
    await db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, membershipRole: "member", status: "active" });
    await db.insert(boardApiKeys).values({ userId: id, name: "Test board", keyHash: createHash("sha256").update(token).digest("hex") });
    return { id, token };
  }

  const folder = (run: typeof heartbeatRuns.$inferSelect) => run.runnerProfileJson?.remoteWorkspace as { remoteCwd: string; providerLeaseId: string };

  realProcessIt.each([
    ["task", "kept", "same"], ["task", "per turn", "same"], ["chat", "kept", "same"], ["chat", "per turn", "same"],
    ["task", "kept", "other"],
  ] as const)("Stop while the sandbox is silent before launch: %s, %s sandbox, %s person writes next", async (where, mode, who) => {
    const c = await company("pi_rpc", mode === "kept"), { issueId, say, first, thread } = await savedConversation(c, where);
    const member = who === "other" ? await otherMember(c.companyId) : null;
    const from = (await seen()).length, waiting = await gate("address"), next = `new-${randomUUID()}`;
    await writeFile(join(root, "silent"), "");
    const original = await say(`stopped-${randomUUID()}`);
    await reaches(c, issueId, waiting);
    const cut = (await c.runs(issueId))[1]!;
    expect(cut).toMatchObject({ status: "running", nativeSessionId: first.nativeSessionId });
    // The provider's first refusal comes only after the server has recorded Stop. All its further calls fail too.
    const stopping = api("POST", `/heartbeat-runs/${cut.id}/cancel`, {});
    await Promise.race([stopping, waitForCondition("Stop reaches the starting run", async () =>
      Boolean((await c.runs(issueId))[1]?.resultJson?.nativeCancellation), STEP_MS)]);
    await waiting.remove();
    await stopping;
    await rm(join(root, "silent"));
    await waitForCondition("the stopped start releases the folder and the task", async () => (await db.execute(sql`
      select 1 from execution_workspaces w join issues i on i.id = w.source_issue_id
      where i.id = ${issueId}::uuid and i.execution_run_id is null and w.metadata#>>'{remoteWorkspace,writerRunId}' is null
        and not exists (select 1 from issue_recovery_actions where source_issue_id = i.id and status in ('active', 'escalated'))`)).length > 0, STEP_MS);
    const runs = await c.runs(issueId), stopped = runs[1]!;
    const [end] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, cut.id));
    expect({ status: stopped.status, phase: end?.phase, next: end?.nextAttemptAt, before: end?.failureDetail?.beforeFirstTurn,
      events: end?.failureDetail?.providerEventsExist }).toEqual({ status: "cancelled", phase: "terminal_failure", next: null, before: true, events: false });
    expect(stopped.resultJson?.cancelledByActorType).toBe("user");
    expect(stopped.resultJson?.personStop).toMatchObject({ returned: expect.arrayContaining([original.id]) });
    expect(stopped.resultJson?.nativeCancellation).toMatchObject({ dispatched: false, dispatchState: "acknowledged" });
    expect(await c.events(cut.id, "native.runner_launch_sent")).toEqual([]);
    expect(runs, "Stop did not restart the task").toHaveLength(2);
    expect(inputs((await seen()).slice(from)), "nothing delivered before another message").toHaveLength(0);
    const recovery = await api<{ actions: { nextAction: string }[] }>("GET", `/issues/${issueId}/recovery-actions?inspectSourceRunId=${cut.id}`);
    expect.soft(recovery.actions.map(action => action.nextAction).join(" ")).not.toMatch(/could not verify .*unsaved files|unsaved file changes could not be verified/i);
    await say(next, member?.token);
    const last = await c.ended(issueId, 3), entries = (await seen()).slice(from);
    expect(await c.runs(issueId)).toHaveLength(3);
    expect(inputs(entries).map(entry => copies(entry.text!, next))).toEqual([1]);
    expect(last.responsibleUserId).toBe(member?.id ?? first.responsibleUserId);
    expect.soft(opens(entries)).toEqual([member ? "thread/start" : "thread/resume"]);
    expect.soft(inputs(entries)[0]!.threadId === thread, "same provider conversation").toBe(!member);
    expect.soft(last.nativeSessionId === first.nativeSessionId, "same session").toBe(!member);
    if (!member) {
      expect.soft(folder(first).remoteCwd).toContain("/work/");
      expect.soft([folder(stopped).remoteCwd, folder(last).remoteCwd]).toEqual([folder(first).remoteCwd, folder(first).remoteCwd]);
      expect.soft(folder(last).providerLeaseId === folder(first).providerLeaseId, "same sandbox").toBe(mode === "kept");
    }
    expect(await db.execute(sql`select 1 from issue_attachments where issue_id = ${issueId}::uuid`)).toHaveLength(0);
  }, CASE_MS);

  realProcessIt("a refused upload without Stop still gets its automatic recovery", async () => {
    const c = await company("pi_rpc", true), { issueId, say, thread } = await savedConversation(c, "task");
    const from = (await seen()).length, message = `upload-${randomUUID()}`;
    await writeFile(join(root, "refuse-upload"), "");
    await say(message);
    await waitForCondition("the upload fails", async () => (await c.runs(issueId))[1]?.status === "failed", STEP_MS);
    await rm(join(root, "refuse-upload"));
    const failed = (await c.runs(issueId))[1]!;
    expect(failed.error).toContain("the transfer was refused");
    const [end] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed.id));
    expect(end?.failureDetail?.beforeFirstTurn).toBe(true);
    expect(await c.events(failed.id, "native.runner_launch_sent")).toEqual([]);
    await c.ended(issueId, 3);
    expect(inputs((await seen()).slice(from)).map(entry => [entry.threadId, copies(entry.text!, message)])).toEqual([[thread, 1]]);
  }, CASE_MS);

  // A set-up command has written in the folder, so nobody can say that it is unchanged, and it is set aside. Then the
  // conversation can't go on, but the message is answered all the same.
  realProcessIt.each([["a new sandbox for each turn", false], ["a kept sandbox", true]] as const)("a message is heard once when the server is killed after a set-up command and before a Runner is launched (pi_rpc, %s)", async (_, keeps) => {
    const c = await company("pi_rpc", keeps), { issueId } = await c.finishedTurn(), from = (await seen()).length, marker = `marker-${randomUUID()}`;
    if (keeps) await waitForCondition("the idle session is closed", async () => (await db.execute(sql`select 1 from environment_leases where issue_id = ${issueId}::uuid
      and status not in ('active', 'pending_cleanup')`)).length > 0, STEP_MS);
    await db.execute(sql`update execution_workspaces set metadata = jsonb_set(metadata, '{config}', coalesce(nullif(metadata->'config', 'null'::jsonb), '{}'::jsonb)
      || '{"runtimeProvisionCommand":"echo set up > set-up.txt"}'::jsonb) where source_issue_id = ${issueId}::uuid`);
    await c.comment(issueId, marker);
    for (const until = Date.now() + STEP_MS; Date.now() < until;) if ((await db.execute(sql`select 1 from native_runner_checkpoints saved
      join heartbeat_runs run on run.id = saved.run_id where run.issue_id = ${issueId}::uuid and run.status = 'running'`)).length) break;
    await kill();
    const cut = (await c.runs(issueId))[1]!;
    expect(await c.events(cut.id, "native.runner_launch_sent"), "no Runner was launched").toEqual([]);
    expect(await db.execute(sql`select 1 from workspace_operations where heartbeat_run_id = ${cut.id}::uuid and phase = 'remote_workspace_provision'`), "the command ran").not.toHaveLength(0);
    await start();
    await waitForCondition("the message is answered", async () => (await c.runs(issueId)).at(-1)!.status === "succeeded"
      && inputs((await seen()).slice(from)).length > 0, 2 * STEP_MS);
    expect(inputs((await seen()).slice(from)).map(entry => copies(entry.text!, marker)), "heard once").toEqual([1]);
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
    expect(task!.status).not.toBe("blocked");
  }, 500_000);

  realProcessIt("the same server gives the new conversation the handoff after the Runner did not start (codex)", async () => {
    const c = await company("codex"), { issueId, first, marker } = await c.beforeNewConversation(), from = (await seen()).length;
    const starts = async () => (await readFile(join(root, "runner-starts"), "utf8")).split("\n").filter(Boolean), before = (await starts()).length;
    const pid = server!.child.pid;
    await writeFile(join(root, "port-taken"), "");
    await c.comment(issueId, "Now the second span.");
    const run = await c.ended(issueId, 2), entries = (await seen()).slice(from);
    expect((await starts()).slice(before)).toEqual(["port taken", "started"]);
    expect(await c.disposition(run.id)).toEqual(["bootstrap_incomplete"]);
    expect(server!.child.pid).toBe(pid);
    expect(run.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await c.runs(issueId)).toHaveLength(2);
    expect(opens(entries)).toEqual(["thread/start"]);
    expectHandoff(entries, marker);
  }, CASE_MS);

  realProcessIt("a restart whose kept conversation is gone gives the new one the handoff (codex)", async () => {
    const c = await company("codex"), { issueId, threadId, marker } = await c.finishedTurn(), from = (await seen()).length;
    const stop = await gate("open");
    await c.comment(issueId, "Now the second span.");
    await replaceServer(c, issueId, stop, () => rm(join(root, "threads", `${threadId}.json`)));
    const entries = (await seen()).slice(from);
    expect(opens(entries)).toEqual(["thread/resume", "thread/resume", "thread/start"]);
    expectHandoff(entries, marker);
  }, CASE_MS);

  // What a person wrote last starts the turn and is its message. What she wrote before that is history, so it comes in the handoff.
  realProcessIt.each([[false, []], [true, ["The north side is closed.", "The south side is open."]], ["only the message that starts it", ["The south side is open."]]] as const)(
    "a task with no earlier turn gets what an ordinary first open gives it (a person wrote before: %s)", async (_wrote, notes) => {
    const firstInput = async (restarted: boolean) => {
      const c = await company("pi_rpc"), from = (await seen()).length, issueId = await c.issue({});
      for (const note of notes) await c.comment(issueId, note);
      const stop = restarted ? await gate("open") : undefined;
      await api("PATCH", `/issues/${issueId}`, { assigneeAgentId: c.agentId });
      if (stop) expect((await replaceServer(c, issueId, stop)).disposition).toEqual(["bootstrap_incomplete"]);
      else await c.ended(issueId, 1);
      const received = inputs((await seen()).slice(from));
      expect(received).toHaveLength(1);
      // The two tasks differ only in their ids and times.
      return received[0]!.text!.replaceAll(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g, "<id>")
        .replaceAll(/\d{4}-\d\d-\d\dT[\d:.]+Z/g, "<time>").replaceAll(/\b[A-Z]+\d*-1\b/g, "<task>").replaceAll(/[0-9a-f]{64}/g, "<digest>");
    };
    const ordinary = await firstInput(false), restarted = await firstInput(true);
    expect({ ordinary: copies(ordinary, HANDOFF), restarted: copies(restarted, HANDOFF) }).toEqual(notes.length > 1 ? { ordinary: 1, restarted: 1 } : { ordinary: 0, restarted: 0 });
    for (const note of notes) expect(ordinary).toContain(note);
    expect(restarted).toBe(ordinary);
  }, CASE_MS);

  realProcessIt("control: a restart that recovers its conversation gives it no handoff text", async () => {
    const c = await company("pi_rpc"), { issueId, threadId } = await c.finishedTurn();
    // Before the kept conversation has opened again. The next server connects to the Runner that is there.
    let from = (await seen()).length, stop = await gate("open");
    await c.comment(issueId, "Now the second span.");
    expect((await replaceServer(c, issueId, stop)).disposition).toEqual(["reattach_remote_runner"]);
    let entries = (await seen()).slice(from);
    expect(opens(entries)).toEqual(["thread/resume"]);
    expect(new Set(entries.map(entry => entry.threadId))).toEqual(new Set([threadId]));
    expect(inputs(entries).map(entry => copies(entry.text!, HANDOFF))).toEqual([0]);

    // In the first turn of a new conversation, which has the handoff already.
    await api("POST", `/agents/${c.agentId}/runtime-state/reset-session`, { taskKey: issueId });
    from = (await seen()).length;
    stop = await gate("turn");
    await c.comment(issueId, "Now the third span.");
    expect((await replaceServer(c, issueId, stop)).disposition).toEqual(["reattach_remote_runner"]);
    entries = (await seen()).slice(from);
    expect(opens(entries)).toEqual(["thread/start"]);
    expect(new Set(entries.map(entry => entry.threadId)).size).toBe(1);
    expect(inputs(entries).map(entry => copies(entry.text!, HANDOFF))).toEqual([1]);
  }, CASE_MS);

  realProcessIt("control: a review that is started again gets no handoff text", async () => {
    const c = await company("pi_rpc"), { issueId, marker } = await c.finishedTurn(), reviewerId = await c.agent("Reviewer");
    const working = await gate("turn");
    await c.comment(issueId, `ASK-REVIEW ${reviewerId}`);
    await reaches(c, issueId, working);
    const from = (await seen()).length, stop = await gate("open");
    await working.remove();
    const { run, disposition } = await replaceServer(c, issueId, stop), entries = (await seen()).slice(from);
    expect(run.agentId).toBe(reviewerId);
    expect(disposition).toEqual(["bootstrap_incomplete"]);
    expect(opens(entries)).toEqual(["thread/start", "thread/start"]);
    const [review, ...more] = inputs(entries);
    expect(more).toEqual([]);
    expect(copies(review!.text!, HANDOFF)).toBe(0);
    expect(review!.text).not.toContain(marker);
  }, CASE_MS);
});
