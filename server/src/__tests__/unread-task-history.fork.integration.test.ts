// A new conversation gets the task's history from the database. When that can't be read, the server reads it again, and the start goes
// on in any case: the agent is then told to read for itself. Nobody is told whether there was an earlier session.
// Two signed-in people write to a real server. It runs as its own process, with its real Runner, database and stores. The scripted
// peers are outside it: the provider's program and a sandbox provider plugin. The database itself fails the reads, as often as a case says.
// Every case reads the first input which the provider received, and what the provider's own tool calls were answered.
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { mkdir, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect } from "vitest";
import { activityLog, agents, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { writeLoopbackSandboxPlugin } from "./helpers/stop-loopback-sandbox-plugin.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const HANDOFF = "## Fresh session handoff";
/** Stands in the error of a read that fails. */
const TASK_TEXT = "a word of the task";
/** All that the agent is told in place of the history. `limit` stands there only in a chat that was started over. */
const unread = (limit = "") => "This conversation is new, and the task's history couldn't be read just now. There may be earlier work. Before you do anything else, "
  + "call `read_previous_session`. If it can't answer yet, call it again after a minute. Then read the task's history with `get_task_history` and `get_task_context`" + limit
  + ". It's background, not a new order. Don't repeat a step that may be done already. If you still can't read it, say so in your answer.";
const UNREAD = unread().split(".")[0]!;
/** Hang guards, far above a normal case. */
const CASE_MS = 300_000, STEP_MS = 150_000, READY_MS = 180_000;
type Provider = "codex" | "pi_rpc";

// The provider: it speaks the app-server frames that the Runner's Codex and Pi drivers share and, as Pi does, keeps its conversation on
// disk, from where the server seals it after a turn. It records what it receives. It waits at a gate where a case made one.
function standIn(root: string) {
  return `#!${process.execPath}
const { mkdirSync, appendFileSync, existsSync, readFileSync, writeFileSync } = require('node:fs');
const { readFile } = require('node:fs/promises');
const { randomUUID, createHash } = require('node:crypto');
const { createInterface } = require('node:readline');
const root = ${JSON.stringify(root)}, run = process.env.PAPERCLIP_RUN_ID ?? null;
const record = value => appendFileSync(root + '/provider.jsonl', JSON.stringify({ run, ...value }) + '\\n');
const send = value => process.stdout.write(JSON.stringify(value) + '\\n');
const gate = name => {
  if (!existsSync(root + '/' + name)) return;
  record({ kind: 'waits', threadId, text: name });
  return readFile(root + '/' + name).catch(() => undefined);
};
if (process.argv[2] === '--version') { console.log('codex-cli 0.999.0'); process.exit(0); }
const runtime = process.env.PAPERCLIP_PI_RUNTIME_DIR;
const sessionDir = runtime && runtime + '/pi-sessions/' + createHash('sha256').update(process.env.PAPERCLIP_NORMALIZED_SESSION_ID).digest('hex');
if (sessionDir) mkdirSync(sessionDir, { recursive: true });
const pending = new Map();
let tools = [], threadId = null, turnId = null, contract = { revision: '1', criterionIds: ['objective'] };
const transcript = entry => {
  const line = JSON.stringify(entry) + '\\n';
  if (sessionDir) appendFileSync(sessionDir + '/session.jsonl', line);
  appendFileSync(root + '/transcripts/' + threadId + '.jsonl', line);
};
const said = (role, text) => transcript({ type: 'message', message: { role, content: [{ type: 'text', text }] } });
const saved = name => root + '/transcripts/' + threadId + '.' + name;
const call = (name, args, id = 'tool-' + randomUUID()) => new Promise(resolve => {
  pending.set(id, resolve);
  send({ id, method: 'item/tool/call', params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
const read = async () => {
  const result = await call('read_previous_session', { limit: 25 });
  let answer = result;
  for (const item of result?.contentItems ?? result?.content ?? []) try { const parsed = JSON.parse(item.text); answer = parsed.value ?? parsed; } catch {}
  record({ kind: 'read', threadId, answer });
};
function prompt(input) {
  for (const part of input ?? []) {
    try {
      const outer = JSON.parse(part.text);
      const envelope = typeof outer.message === 'string' ? JSON.parse(outer.message) : outer;
      const found = envelope.task?.completionContract ?? envelope.completionContract;
      if (found?.revision && Array.isArray(found.criteria)) contract = { revision: found.revision, criterionIds: found.criteria.map(c => c.id) };
      if (outer.completion?.revision) contract = outer.completion;
      const text = envelope.task?.task?.prompt ?? envelope.task?.prompt;
      if (typeof text === 'string') return text;
    } catch {}
  }
  return (input ?? []).map(part => part.text ?? '').join('\\n');
}
async function turn(input) {
  const raw = JSON.stringify(input);
  record({ kind: 'input', threadId, text: prompt(input) });
  said('user', raw);
  // Only this conversation holds it. No answer, comment or summary takes it to a later input.
  const remark = 'remark-' + randomUUID();
  record({ kind: 'remark', threadId, text: remark });
  said('assistant', remark);
  await gate('answer');
  if (raw.includes('READ-TWICE')) {
    await read();
    await gate('again');
    await read();
  }
  const replies = ['The span is checked.'];
  record({ kind: 'finish', result: await call('paperclip_finish', { schema: 'paperclip.run_result.v1',
    reportedWorkDisposition: 'done', summary: replies.join(' '), evidence: [], verification: [], artifacts: [], attentionRequests: [],
    completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
      criteria: contract.criterionIds.map(criterionId => ({ criterionId, status: 'satisfied', evidenceRefs: [] })) } }) });
  for (const reply of replies) {
    said('assistant', reply);
    send({ method: 'item/completed', params: { threadId, turnId, item: { id: 'answer-' + randomUUID(), type: 'agentMessage', text: reply } } });
  }
  settle('completed');
}
function settle(status, error) {
  writeFileSync(saved('turn'), JSON.stringify({ id: turnId, status, items: [] }));
  send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status, ...(error ? { error } : {}) } } });
  turnId = null;
}
createInterface({ input: process.stdin }).on('line', async line => {
  const message = JSON.parse(line);
  if (!message.method) {
    const resolve = pending.get(message.id);
    pending.delete(message.id);
    if (resolve) resolve(message.error ? { error: message.error } : message.result);
    else record({ kind: 'unexpected', message });
    return;
  }
  const { id, method, params } = message;
  if (method === 'initialize') send({ id, result: { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'stand-in' } } });
  else if (method === 'thread/start' || method === 'thread/resume') {
    threadId = method === 'thread/resume' && params?.threadId ? params.threadId : randomUUID();
    tools = (params?.dynamicTools ?? []).map(tool => tool.name);
    record({ kind: 'open', method, threadId, offered: tools.includes('read_previous_session') });
    if (!existsSync(root + '/transcripts/' + threadId + '.jsonl')) transcript({ type: 'session', id: threadId });
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? 'stand-in', modelProvider: 'stand-in' } });
  } else if (method === 'thread/read') {
    let last = existsSync(saved('turn')) ? JSON.parse(readFileSync(saved('turn'), 'utf8')) : null;
    if (last?.status === 'inProgress' && last.id !== turnId) last = { ...last, status: 'failed',
      error: { code: 'provider_turn_lost_on_restore', recoverable: true, message: 'The previous Pi turn was lost when its process stopped.' } };
    send({ id, result: { thread: { id: threadId, sessionId: threadId,
      turns: [...(last && last.id !== turnId ? [last] : []), ...(turnId ? [{ id: turnId, status: 'inProgress' }] : [])] } } });
  } else if (method === 'turn/start') {
    turnId = randomUUID();
    writeFileSync(saved('turn'), JSON.stringify({ id: turnId, status: 'inProgress', items: [] }));
    send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } });
    // Answer after runnerd has the turn/start response, as a provider does.
    setImmediate(() => turn(params?.input).catch(error => {
      record({ kind: 'error', message: String(error && error.message || error) });
      settle('failed', { message: String(error) });
    }));
  } else if (id !== undefined) send({ id, result: {} });
}).on('close', () => process.kill(process.pid, 'SIGKILL')); // Pi ends with its Runner, also while it waits at a gate.
`;
}

/** A sealed provider pack that serves Pi only. Its Pi driver is this program. */
async function sealPiPack(root: string, driver: string) {
  const sha256 = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
  const file = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o755 });
    return { path, sha256: sha256(text) };
  };
  const tree = (path: string, entries: string[]) => ({ path, sha256: sha256(entries.join("")) });
  const member = (path: string, digest: string) => "file\0" + path + "\0" + digest + "\n";
  const command = await file("dist/cli/pi-rpc-command.sh", `#!/bin/sh\nexec '${driver}'\n`);
  const resources = await file("pi-resources/README.md", "No resources.\n");
  const artifacts = { nodeCommand: await file("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`),
    productionLock: await file("pnpm-lock.yaml", "lockfileVersion: '9.0'\n"),
    piProxy: await file("dist/cli/pi-app-server-proxy.cjs", "// The driver above has its own.\n"),
    piExecutable: await file("pi-runtime/cli.js", "// The driver above has its own.\n") };
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" }, runnerSourceRevision: "a".repeat(40),
    target: { platform: process.platform, architecture: process.arch }, distDigest: tree("dist", ["directory\0cli\n", member("cli/pi-app-server-proxy.cjs", artifacts.piProxy.sha256), member("cli/pi-rpc-command.sh", command.sha256)]).sha256, artifacts,
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime", [member("cli.js", artifacts.piExecutable.sha256)]), resources: tree("pi-resources", [member("README.md", resources.sha256)]) } };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: sha256(JSON.stringify(payload, (_, value) => value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b))) : value)) }));
  return root;
}

type Seen = { run: string | null; kind: string; method?: string; threadId: string; offered?: boolean; text?: string; answer?: unknown };
const copies = (text: string, part: string) => text.split(part).length - 1;
async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  return port;
}

describe("the task's history can't be read for a new conversation", () => {
  let firstUser: Person, secondUser: Person;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root = "", origin = "", env: NodeJS.ProcessEnv;
  const storage = createMaintenanceS3Boundary();
  type Server = { child: ChildProcess; exited: Promise<void>; output: string[]; ready: boolean };
  let server: Server | undefined;

  async function start() {
    const port = await freePort();
    origin = "http://127.0.0.1:" + port;
    env.PORT = String(port);
    env.PAPERCLIP_PUBLIC_URL = origin;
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
    database = await startEmbeddedPostgresTestDatabase("unread-history-");
    db = createDb(database.connectionString);
    root = await mkdtemp(join(tmpdir(), "unread-history-"));
    await mkdir(join(root, "transcripts"));
    await writeFile(join(root, "provider.jsonl"), "");
    await writeFile(join(root, "provider"), standIn(root), { mode: 0o755 });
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
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    // The next server process gets the same secrets, home and port, as the same installation does.
    env = {
      PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host,
      PATH: process.env.PATH, NODE_EXTRA_CA_CERTS: certificate, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test",
      PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: "unread-history",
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
    firstUser = await signUp("First");
    secondUser = await signUp("Second");
    const bootstrap = execFileSync(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"),
      join(serverRoot, "../packages/db/scripts/create-auth-bootstrap-invite.ts"), "--config", join(root, "config.json"), "--base-url", origin],
      { encoding: "utf8", env });
    await accept(bootstrap.split(/\s+/).find(part => part.startsWith("http"))!, firstUser);
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    await api("POST", "/plugins/install", { packageName: join(root, "plugin"), isLocalPath: true });
  }, 300_000);

  // A case that stopped between the two servers leaves none, or one that is not ready.
  beforeEach(async () => { if (!server?.ready) { await kill(); await start(); } }, 240_000);

  afterEach(async context => {
    // A case that stopped half way must not leave anything to the next one.
    for (const end of [...left]) await end();
    // Every sandbox has the same port, so a Runner that a failed case left would fail the next one too.
    if (context.task.result?.state !== "fail") return;
    await kill();
    endOwned();
  });

  afterAll(async () => {
    await kill();
    // A Runner outlives its server. Every one that is left has a sandbox of this file in its command.
    if (root) endOwned();
    storage.server.closeAllConnections();
    storage.server.close();
    await db?.$client.end();
    await database?.cleanup();
    // The server keeps some of its files read-only.
    if (root) { execFileSync("chmod", ["-R", "u+w", root]); await rm(root, { recursive: true, force: true }); }
  }, 120_000);

  /** The Runners and providers that are left, also a Runner that never came to its provider. Each has this file's own directory in its command. */
  function endOwned() {
    for (const line of execFileSync("ps", ["-eo", "pid=,args="], { encoding: "utf8" }).split("\n")) {
      if (line.includes(root)) try { process.kill(Number.parseInt(line, 10), "SIGKILL"); } catch { /* It has just ended. */ }
    }
  }

  async function signUp(name: string) {
    const response = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", redirect: "manual",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({ name, email: `${name.toLowerCase()}-${randomUUID().slice(0, 6)}@example.test`, password: randomUUID() }) });
    expect(response.status).toBe(200);
    const body = await response.json() as { user: { id: string } };
    return { id: body.user.id, cookie: response.headers.getSetCookie().map(value => value.split(";")[0]).join("; ") };
  }
  type Person = Awaited<ReturnType<typeof signUp>>;
  async function api<T = { id: string }>(method: string, path: string, body?: unknown, person = firstUser): Promise<T> {
    const response = await fetch(origin + "/api" + path, { method, headers: { origin, cookie: person.cookie, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 400)}`).toBe(true);
    return (text ? JSON.parse(text) : null) as T;
  }
  async function accept(url: string, person: Person) {
    const path = "/invites/" + new URL(url, origin).pathname.split("/").at(-1) + "/accept";
    const response = await fetch(origin + "/api" + path, { method: "POST", headers: { cookie: person.cookie, origin, "content-type": "application/json" },
      body: JSON.stringify({ requestType: "human" }) });
    expect(response.ok, "accept invitation").toBe(true);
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

  /** What the server's log has about this run's history. */
  const logged = (runId: string) => server!.output.filter(line => line.includes("The task's history") && line.includes(runId));

  /** This table has another name until the case gives it back, so every read of it fails. */
  async function away(table: string) {
    await db.$client.unsafe(`alter table ${table} rename to ${table}_away`);
    const back = async () => { left.delete(back); await db.$client.unsafe(`alter table ${table}_away rename to ${table}`); };
    left.add(back);
    return back;
  }

  async function company(provider: Provider = "pi_rpc", chat = false) {
    const companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    const invite = await api<{ inviteUrl: string }>("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await accept(invite.inviteUrl, secondUser);
    const environment = await api("POST", `/companies/${companyId}/environments`, { name: `Sandbox ${companyId}`, driver: "sandbox", config: { provider: "loopback" } });
    // The company's own AI account, for every person's runs. Nothing calls its address: the provider is the program above. An earlier
    // session is offered only to a run on the same account.
    const runtimeConfig = async (name: string) => {
      const { connectionId, grantId } = await api<{ connectionId: string; grantId: string }>("POST", `/companies/${companyId}/ai-connections`, {
        provider: "openai", method: "api_key", ownership: "shared", name, apiKey: `key-of-${name}`, allAgents: true,
        routing: { kind: "local", protocol: "responses", baseUrl: "http://127.0.0.1:9/v1" } });
      return { heartbeat: { enabled: false, wakeOnDemand: true }, aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId, grantId } };
    };
    const adapterConfig = { provider, lifecycleMode: "per_turn", ...(provider === "codex" ? { model: "gpt-sample" } : { model: "example/gpt-sample", piRpcThinkingLevel: "low" }) };
    // Inserted, because the route first checks a new agent's provider account, and the scripted provider has none.
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      defaultEnvironmentId: environment.id, adapterConfig, runtimeConfig: await runtimeConfig("company-account"), permissions: {} });
    /** The agent goes to another provider, on another account. */
    const move = async () => api("PATCH", `/agents/${agentId}`, { adapterConfig: { ...adapterConfig, model: "example/claude-sample" }, runtimeConfig: await runtimeConfig("other-account") });
    const task = async () => (await api("POST", `/companies/${companyId}/issues`, { title: "Check the bridge", status: "done", priority: "medium",
      assigneeAgentId: agentId, workspaceSelection: { kind: "task_directory" } })).id;
    const issueId = chat ? (await api("POST", `/companies/${companyId}/chats/${agentId}`, {})).id : await task();
    const events = (runId: string, eventType: string) => db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, eventType)));
    /** The task's run number `count` ended well, and the server has settled it and let the task go. */
    async function ended(issueId: string, count: number) {
      // One query, because the server moves these three together when it starts the run again itself.
      const read = async () => (await db.select({ run: heartbeatRuns, next: nativeRunFinalizations.nextAttemptAt, holder: issues.executionRunId }).from(heartbeatRuns)
        .innerJoin(issues, eq(issues.id, heartbeatRuns.issueId)).leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt)).offset(count - 1).limit(1))[0];
      let row = await read();
      await waitForCondition(`run ${count} ends`, async () => {
        row = await read();
        if (row && ["failed", "cancelled", "timed_out"].includes(row.run.status)) return true;
        if (!row || row.next || ["queued", "running", "scheduled_retry"].includes(row.run.status)) return false;
        const { id, status } = row.run;
        if (status === "succeeded" && row.holder === id) return false;
        return (await events(id, "lifecycle")).some(event => event.message === "task.run.measured" && event.payload?.outcome === status);
      }, STEP_MS);
      expect(row!.run.status, row!.run.error ?? "run").toBe("succeeded");
      return row!.run;
    }

    const comment = (body: string, person = firstUser, to = issueId) => api("POST", `/issues/${to}/comments`,
      { body, ...(chat ? { clientRequestId: randomUUID() } : { reopen: true }) }, person);
    /** The task's first conversation, with notes from it. Only the handoff puts the text of notes into an input. */
    async function firstTurn() {
      const from = (await seen()).length;
      await comment("Check the first span.");
      const first = await ended(issueId, 1), entries = (await seen()).slice(from), marker = `marker-${randomUUID()}`;
      await api("PUT", `/issues/${issueId}/documents/notes`, { title: "Notes", format: "markdown", body: `The first span: ${marker}` });
      if (!chat) await api("POST", `/agents/${agentId}/runtime-state/reset-session`, { taskKey: issueId });
      return { first, marker, remark: entries.find(entry => entry.kind === "remark")!.text! };
    }
    const audits = (runId: string) => db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.runId, runId),
      eq(activityLog.action, "previous_session.redacted_viewed")));
    return { companyId, issueId, task, move, ended, comment, firstTurn, audits };
  }

  /** The next message comes to a new conversation. The server has all that it needs for the start, and is held at the write that saves it with
   * the run. From then on the history's read of the task's documents fails `fails` times, each time after `seconds`. The case goes on when
   * the provider has the message. It waits with its answer until `goOn`, when the documents can be read again. */
  async function newConversation(c: Awaited<ReturnType<typeof company>>, send: () => Promise<unknown>, fails: number, seconds = 0) {
    const from = (await seen()).length, answer = await gate("answer"), holder = await db.$client.reserve();
    await holder.unsafe("select pg_advisory_lock(4711)");
    await db.$client.unsafe(`create or replace function wait_for_the_case() returns trigger language plpgsql as
      $$ begin perform pg_advisory_xact_lock(4711); return new; end $$;
      create trigger wait_for_the_case before update on heartbeat_runs for each row when (new.company_id = '${c.companyId}'
      and new.runner_profile_json ? 'nativeExecutionInput' and not coalesce(old.runner_profile_json, '{}') ? 'nativeExecutionInput') execute function wait_for_the_case()`);
    const release = async () => {
      left.delete(release);
      await holder.unsafe("select pg_advisory_unlock(4711)");
      holder.release();
      await db.$client.unsafe("drop trigger wait_for_the_case on heartbeat_runs");
    };
    left.add(release);
    await send();
    await waitForCondition("the server saves the run's input", async () =>
      (await db.$client.unsafe("select 1 from pg_locks where locktype = 'advisory' and objid = 4711 and not granted")).length > 0, STEP_MS);
    // A sequence also counts a read that failed. Only the history's read asks for the key "workflow"; every other one works.
    await db.$client.unsafe(`create sequence history_reads; alter table issue_documents rename to issue_documents_away;
      create function read_issue_documents() returns setof issue_documents_away language plpgsql as $$ begin
        if current_query() like '%''workflow''%' and nextval('history_reads') <= ${fails} then
          perform pg_sleep(${seconds}); raise exception 'This read fails: ${TASK_TEXT}';
        end if;
        return query select * from issue_documents_away; end $$;
      create view issue_documents as select * from read_issue_documents()`);
    const back = async () => {
      left.delete(back);
      await db.$client.unsafe("drop view issue_documents; drop function read_issue_documents; alter table issue_documents_away rename to issue_documents; drop sequence history_reads");
    };
    left.add(back);
    await release();
    const entries = async () => (await seen()).slice(from);
    await answer.reached();
    const inputs = (await entries()).filter(entry => entry.kind === "input");
    expect(inputs).toHaveLength(1);
    const [{ reads }] = await db.$client.unsafe("select coalesce(pg_sequence_last_value('history_reads'), 0)::int reads") as unknown as [{ reads: number }];
    return { text: inputs[0]!.text!, reads, entries, goOn: async () => { await back(); await answer.remove(); } };
  }

  realProcessIt.each([["pi_rpc", 1, 0], ["codex", 1, 0], ["pi_rpc", 2, 0], ["pi_rpc", 3, 0], ["pi_rpc", 1, 3]] as const)("%s: %i failed reads, each after %i s, and then one that works: the handoff arrives and the message is answered", async (provider, fails, seconds) => {
    const c = await company(provider), { marker } = await c.firstTurn();
    const { text, reads, entries, goOn } = await newConversation(c, () => c.comment("Check the second span."), fails, seconds);
    await goOn();
    await c.ended(c.issueId, 2);
    expect({ reads, message: copies(text, "Check the second span."), handoff: copies(text, HANDOFF), marker: copies(text, marker), unread: copies(text, UNREAD) })
      .toEqual({ reads: fails + 1, message: 1, handoff: 1, marker: 1, unread: 0 });
    expect((await entries()).filter(entry => entry.kind === "open").map(entry => entry.method)).toEqual(["thread/start"]);
  }, CASE_MS);

  realProcessIt("a history that is empty on purpose is no failed read: it is read once, and nobody is told that it failed", async () => {
    // The first task has a document, so the database looks at the second one's documents too.
    const c = await company();
    await c.firstTurn();
    const task = await c.task(), { text, reads, entries, goOn } = await newConversation(c, () => c.comment("Check the only span.", firstUser, task), 0);
    await goOn();
    const run = await c.ended(task, 1);
    expect({ reads, message: copies(text, "Check the only span."), handoff: copies(text, HANDOFF), unread: copies(text, UNREAD) }).toEqual({ reads: 1, message: 1, handoff: 0, unread: 0 });
    expect((await entries()).filter(entry => entry.kind === "open").map(entry => entry.offered)).toEqual([false]);
    expect(logged(run.id)).toEqual([]);
  }, CASE_MS);

  // No try begins later than five seconds after the first one, so there are only two when each takes three seconds.
  realProcessIt.each([["pi_rpc", 0, 4], ["pi_rpc", 3, 2], ["codex", 0, 4]] as const)("%s: a history that stays away stops no start, also when each read takes %i s to fail: the agent is told to read for itself", async (provider, seconds, tries) => {
    const c = await company(provider), { first, marker } = await c.firstTurn();
    const { text, reads, entries, goOn } = await newConversation(c, () => c.comment("Check the second span."), 99, seconds);
    await goOn();
    const run = await c.ended(c.issueId, 2);
    expect({ reads, message: copies(text, "Check the second span."), unread: copies(text, unread()), handoff: copies(text, HANDOFF), marker: copies(text, marker), run: copies(text, first.id),
      error: /This read fails|Failed query/.test(text) }).toEqual({ reads: tries, message: 1, unread: 1, handoff: 0, marker: 0, run: 0, error: false });
    expect((await entries()).filter(entry => entry.kind === "open").map(entry => [entry.method, entry.offered])).toEqual([["thread/start", true]]);
    // The log says it once for this start, and it has nothing of the task.
    expect(logged(run.id).map(line => line.includes("was left out"))).toEqual([...Array(tries - 1).fill(false), true]);
    expect(server!.output.join("\n")).not.toContain(TASK_TEXT);
  }, CASE_MS);

  /** What the agent reads of its earlier session: right away, while the server still can't look, and again when it can. */
  async function readsTwice(c: Awaited<ReturnType<typeof company>>, count: number, person = firstUser, issueId = c.issueId) {
    const again = await gate("again"), { text, entries, goOn } = await newConversation(c, () => c.comment("READ-TWICE, then check the next span.", person, issueId), 99);
    // What the tool itself has to look up is away too.
    const lookedUp = [await away("native_harness_backups"), await away("run_identity_contexts")];
    await goOn();
    await again.reached();
    for (const back of lookedUp) await back();
    await again.remove();
    const run = await c.ended(issueId, count);
    expect(run.responsibleUserId).toBe(person.id);
    expect((await entries()).filter(entry => entry.kind === "open").map(entry => entry.offered)).toEqual([true]);
    // Everything up to the task's own text.
    return { run, told: text.slice(0, text.indexOf("\n\n")), answers: (await entries()).filter(entry => entry.kind === "read").map(entry => entry.answer), audits: (await c.audits(run.id)).length };
  }
  const NOT_NOW = { outcome: "failed", code: "read_unavailable", message: "The server cannot check this now; call this tool again in a minute." };
  /** What everybody gets who has no earlier session, or may not read it. */
  const NOTHING = { outcome: "failed", code: "not_yours", message: "No previous session is available to this run. Continue from the task's current state." };

  realProcessIt("when the history is back, the agent reads its own earlier session", async () => {
    const c = await company(), { remark } = await c.firstTurn(), { told, answers, audits } = await readsTwice(c, 2);
    expect({ told, first: answers[0], audits }).toEqual({ told: unread(), first: NOT_NOW, audits: 1 });
    expect(answers).toHaveLength(2);
    expect(copies(JSON.stringify(answers[1]), remark)).toBe(1);
  }, CASE_MS);

  realProcessIt.each(["another person", "another provider", "a task without an earlier session"] as const)("%s: the same words, and nothing to read", async who => {
    const c = await company();
    await c.firstTurn();
    if (who === "another provider") await c.move();
    const task = who === "a task without an earlier session" ? await c.task() : c.issueId;
    const { told, answers, audits } = await readsTwice(c, task === c.issueId ? 2 : 1, who === "another person" ? secondUser : firstUser, task);
    expect({ told, answers, audits }).toEqual({ told: unread(), answers: [NOT_NOW, NOTHING], audits: 0 });
  }, CASE_MS);

  realProcessIt("after a chat was started over, the agent is told where its history begins, and gets nothing from before", async () => {
    const c = await company("pi_rpc", true);
    await c.firstTurn();
    const boundary = await c.comment("/new");
    await c.ended(c.issueId, 2); // The command itself has no provider input.
    const { run, told, answers, audits } = await readsTwice(c, 3);
    expect(run.contextSnapshot?.conversationSessionGeneration).toBe(1);
    expect({ told, answers, audits }).toEqual({ told: unread(`, but only what was written after the comment ${boundary.id}. Nothing before it belongs to this conversation, and if you can't find that comment, leave the history alone`),
      answers: [NOT_NOW, NOTHING], audits: 0 });
  }, CASE_MS);
});
