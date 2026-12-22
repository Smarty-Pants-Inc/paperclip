// A signed-in person's comment starts a native turn. Only the scripted provider sees the
// assembled first input, the actual list of tools, and which pages reached its conversation.
// The normal server, its startup sweep, runnerd and the stores run outside this process.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { constants, existsSync } from "node:fs";
import { mkdir, mkdtemp, open, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { activityLog, agents, companyMemberships, createDb, instanceUserRoles, nativeHarnessBackups, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { waitForCondition } from "./helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { writeLoopbackSandboxPlugin } from "./helpers/loopback-sandbox-plugin.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const tool = "read_previous_session";
/** Hang guards, far above a normal case. */
const CASE_MS = 300_000, STEP_MS = 150_000, READY_MS = 180_000;
type Provider = "codex" | "pi_rpc";

// The provider: it speaks the Pi driver's frames and, as Pi does, keeps its conversation and last turn on disk. After a
// restart it reports that turn as lost. It reads page by page. A page counts once it is in the conversation, so a
// provider that died before that asks for it again, as a model would. It waits at a gate where a test made one.
function standIn(root: string) {
  return `#!${process.execPath}
const { mkdirSync, appendFileSync, existsSync, readFileSync, writeFileSync } = require('node:fs');
const { readFile } = require('node:fs/promises');
const { randomUUID, createHash } = require('node:crypto');
const { createInterface } = require('node:readline');
const root = ${JSON.stringify(root)}, run = process.env.PAPERCLIP_RUN_ID ?? null;
const record = value => appendFileSync(root + '/provider.jsonl', JSON.stringify({ run, ...value }) + '\\n');
const send = value => process.stdout.write(JSON.stringify(value) + '\\n');
const gate = name => existsSync(root + '/' + name) ? readFile(root + '/' + name) : undefined;
if (process.argv[2] === '--version') { console.log('codex-cli 0.999.0'); process.exit(0); }
record({ kind: 'process', pid: process.pid, runner: process.ppid });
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
const read = async args => {
  const callId = 'tool-' + randomUUID();
  record({ kind: 'request', callId, args });
  const result = await call('read_previous_session', args, callId);
  record({ kind: 'read', callId, args, result });
  for (const item of result?.contentItems ?? result?.content ?? []) {
    try { const parsed = JSON.parse(item.text); return parsed.value ?? parsed; } catch {}
  }
  return {};
};
async function readPages() {
  writeFileSync(saved('asked'), '');
  let at = existsSync(saved('next')) ? JSON.parse(readFileSync(saved('next'), 'utf8')) : 0;
  while (typeof at === 'number') {
    await gate('ask-' + at);
    const page = await read(at ? { offset: at } : { limit: 2 });
    await gate('got-' + at);
    said('toolResult', JSON.stringify(page));
    at = typeof page.nextOffset === 'number' ? page.nextOffset : null;
    writeFileSync(saved('next'), JSON.stringify(at));
  }
}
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
  const raw = JSON.stringify(input), offered = tools.includes('read_previous_session');
  record({ kind: 'input', threadId, text: prompt(input), raw, offered });
  said('user', raw);
  const replies = [];
  // A resumed turn can carry the task's earlier comments too, so the newest instruction comes first.
  if (raw.includes('READ-ANYWAY')) await read({ limit: 2 });
  else if (raw.includes('CHOOSE-MARKERS') && !offered && !existsSync(saved('asked'))) {
    // Only this conversation's transcript gets the markers: no reply, comment or summary carries them to a later input.
    const first = 'first-' + randomUUID(), second = 'second-' + randomUUID();
    record({ kind: 'markers', first, second });
    said('assistant', first);
    said('assistant', second);
    replies.push('Span inspected.');
  } else if (offered || existsSync(saved('asked')) && !existsSync(saved('next'))) await readPages();
  if (!replies.length) replies.push('Read done.');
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
    record({ kind: 'open', method, threadId, tools, offered: tools.includes('read_previous_session') });
    await gate('open');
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

function value(result: unknown): Record<string, unknown> {
  const items = (result as { contentItems?: { text?: string }[]; content?: { text?: string }[] } | null)?.contentItems
    ?? (result as { content?: { text?: string }[] } | null)?.content ?? [];
  for (const item of items) {
    try {
      const parsed = JSON.parse(item.text ?? "") as Record<string, unknown>;
      return (parsed.value ?? parsed) as Record<string, unknown>;
    } catch { /* not JSON */ }
  }
  return (result ?? {}) as Record<string, unknown>;
}

type ProviderRecord = { run: string | null; kind: string; method?: string; threadId?: string; offered?: boolean; text?: string; raw?: string;
  pid?: number; runner?: number; tools?: string[]; callId?: string; args?: unknown; result?: unknown; first?: string; second?: string };

async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  return port;
}
describe("previous session on a fresh native turn", () => {
  let firstUser: Person, secondUser: Person;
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
    database = await startEmbeddedPostgresTestDatabase("previous-session-");
    db = createDb(database.connectionString);
    root = await mkdtemp(join(tmpdir(), "previous-session-"));
    await mkdir(join(root, "transcripts"));
    await writeFile(join(root, "provider.jsonl"), "");
    await writeFile(join(root, "provider"), standIn(root), { mode: 0o755 });
    const [port, runnerPort] = await Promise.all([freePort(), freePort()]);
    const certificate = await writeLoopbackSandboxPlugin(join(root, "plugin"), join(root, "boxes"), runnerPort);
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
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    // The next server process gets the same secrets, home and port, as the same installation does.
    env = {
      PATH: process.env.PATH, NODE_EXTRA_CA_CERTS: certificate, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test",
      PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: "previous-session",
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
    await db.insert(instanceUserRoles).values({ userId: firstUser.id, role: "instance_admin" }).onConflictDoNothing();
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    await api("POST", "/plugins/install", { packageName: join(root, "plugin"), isLocalPath: true });
  }, 300_000);

  // A case that stopped between the two servers leaves none, or one that is not ready.
  beforeEach(async () => { if (!server?.ready) { await kill(); await start(); } }, 240_000);

  afterEach(async () => {
    // A case that stopped half way must not leave a gate or a failing Runner to the next one.
    for (const name of ["open", "ask-0", "got-0", "ask-2"]) {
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
    expect(response.status, method + " " + path).toBeLessThan(300);
    return response.json() as Promise<T>;
  }
  const seen = async () => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").filter(Boolean).map(line => JSON.parse(line) as ProviderRecord);
  const records = async (id: string) => {
    const own = (await seen()).filter(record => record.run === id);
    const kind = (name: string) => own.filter(record => record.kind === name);
    return { opens: kind("open"), inputs: kind("input"), requests: kind("request"), finishes: kind("finish"), unexpected: kind("unexpected"),
      processes: kind("process"), markers: kind("markers")[0], reads: kind("read").map(record => ({ callId: record.callId, args: record.args, result: value(record.result) })) };
  };

  /** The provider waits where this gate is, until the case opens it or the provider dies. */
  async function gate(name: string) {
    const path = join(root, name);
    execFileSync("mkfifo", [path]);
    // The write end opens when the provider waits there.
    const reached = open(path, "w");
    reached.catch(() => undefined);
    return { reached, async remove() { await rm(path); await (await reached).close(); } };
  }


  async function company(provider: Provider | "legacy" = "pi_rpc") {
    const companyId = (await api("POST", "/companies", { name: "Bridge inspection" })).id;
    await db.insert(companyMemberships).values({ companyId, principalId: secondUser.id, principalType: "user", status: "active", membershipRole: "member" });
    const environment = await api("POST", "/companies/" + companyId + "/environments", { name: "Inspection " + companyId, driver: "sandbox", config: { provider: "loopback" } });
    const native = (provider: Provider) => ({ adapterType: "paperclip_runner", defaultEnvironmentId: environment.id,
      adapterConfig: { provider, lifecycleMode: "per_turn", ...(provider === "codex" ? { model: "test-model" } : { model: "example/model", piRpcThinkingLevel: "low" }) } });
    // There is no live account to enroll. The direct command emits the CLI's session receipt, not a native record.
    const command = join(root, "legacy");
    await writeFile(command, `#!${process.execPath}
console.log(JSON.stringify({ role: "meta", type: "session.resume_hint", session_id: require("node:crypto").randomUUID() }));
console.log(JSON.stringify({ role: "assistant", content: "Inspection complete." }));\n`, { mode: 0o755 });
    const agentId = randomUUID(), issueId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active",
      ...(provider === "legacy" ? { adapterType: "kimi_local", adapterConfig: { command, cwd: root, engine: "cli" } } : native(provider)),
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Inspect the bridge", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: firstUser.id, createdByUserId: firstUser.id });
    const runs = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const events = (runId: string, eventType: string) => db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, eventType)));
    /** How the server started this run again. */
    const disposition = async (runId: string) => (await events(runId, "native.recovery.transition")).map(event => event.payload?.runnerDisposition);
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
        if (row?.run.runtimeMode === "legacy" && row.run.status === "succeeded") return true;
        if (!row || row.next || ["queued", "running", "scheduled_retry"].includes(row.run.status)) return false;
        const { id, status } = row.run;
        if (status === "succeeded" && row.holder === id) return false;
        return (await events(id, "lifecycle")).some(event => event.message === "task.run.measured" && event.payload?.outcome === status);
      }, STEP_MS);
      expect(row!.run.status, row!.run.error ?? "run").toBe("succeeded");
      return row!.run;
    }

    const comment = (body: string, person = firstUser) => api("POST", "/issues/" + issueId + "/comments", { body, reopen: true }, person);
    const audits = (runId: string) => db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.runId, runId),
      eq(activityLog.action, "previous_session.redacted_viewed")));
    const backups = (runId: string) => db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.runId, runId)));
    const reset = () => api("POST", "/agents/" + agentId + "/runtime-state/reset-session", { taskKey: issueId });
    async function firstTurn() {
      await comment("CHOOSE-MARKERS for the first span.");
      const first = await ended(issueId, 1);
      expect(first.responsibleUserId).toBe(firstUser.id);
      if (provider === "legacy") {
        expect(first.nativeSessionId).toBeNull();
        expect(first.sessionIdAfter).toBeTruthy();
      } else {
        expect(await backups(first.id)).toMatchObject([{ status: "current" }]);
        expect(first.nativeSessionId).toBeTruthy();
      }
      await reset();
      if (provider !== "pi_rpc") await db.update(agents).set(native("pi_rpc")).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
      return first;
    }
    return { companyId, agentId, issueId, audits, backups, firstTurn, runs, events, disposition, comment, reset, ended };
  }

  it.each(["pi_rpc", "legacy"] as const)("another person's first input after %s", async provider => {
    const c = await company(provider), first = await c.firstTurn();
    await c.comment("Check the second span.", secondUser);
    const next = await c.ended(c.issueId, 2), before = await records(first.id), after = await records(next.id);
    expect(next.responsibleUserId).toBe(secondUser.id);
    expect(after.inputs).toHaveLength(1);
    expect(after.opens.map(open => open.method)).toEqual(["thread/start"]);
    const input = after.inputs[0]!.raw!;
    const ids = [first.id, first.nativeSessionId, first.sessionIdAfter, before.opens[0]?.threadId, before.markers?.first, before.markers?.second];
    const observed = { previousRun: input.includes(first.id), otherValues: ids.slice(1).filter(v => v && input.includes(v)).length,
      reader: after.opens[0]!.tools!.includes(tool), instruction: input.includes(tool), offer: !!next.runnerProfileJson?.previousSessionRead,
      audits: (await c.audits(next.id)).length };
    console.info("fresh input", { provider, first: first.id, next: next.id, ...observed });
    expect(observed).toEqual({ previousRun: false, otherValues: 0, reader: false, instruction: false, offer: false, audits: 0 });
  }, CASE_MS);

  it("reads two pages of its own sealed session", async () => {
    const c = await company(), first = await c.firstTurn();
    await c.comment("Check the second span.");
    const next = await c.ended(c.issueId, 2), after = await records(next.id);
    console.info("control", { first: first.id, next: next.id, opens: after.opens.length, reader: after.opens[0]?.offered,
      results: after.reads.map(item => item.result.code ?? item.result.nextOffset), audits: (await c.audits(next.id)).length });
    expect(after.reads.map(item => item.result.nextOffset)).toEqual([2, null]);
  }, CASE_MS);
});
