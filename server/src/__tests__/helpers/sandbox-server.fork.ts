// Fork. The real server as its own process (signed-in people, its own database and object store), with the real Runner in a
// sandbox that is a directory of this machine, and a scripted Pi as the provider. Tests drive it through its HTTP routes.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomInt, randomUUID } from "node:crypto";
import { constants, existsSync } from "node:fs";
import { mkdir, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo, type Server } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { asc, eq, sql } from "drizzle-orm";
import { agents, createDb, heartbeatRuns } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./embedded-postgres.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { waitForCondition } from "./native-restart.js";
import { writeLoopbackSandboxPlugin } from "./stop-loopback-sandbox-plugin.js";

const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));
/** Hang guard of one step, far above a normal one. */
export const STEP_MS = 90_000;
const GATES = ["look", "launch", "reopen", "retire", "turn", "other"] as const;
const MARKS = ["fail", "beside", "break", "lose"] as const;

/** Pi's side of the Runner's protocol. It keeps its conversations on disk, as Pi does, and records what it is given. */
function scriptedPi(root: string) {
  return `#!${process.execPath}
const { mkdirSync, appendFileSync, existsSync, readFileSync, writeFileSync } = require('node:fs');
const { open } = require('node:fs/promises');
const { randomUUID, createHash } = require('node:crypto');
const { createInterface } = require('node:readline');
const root = ${JSON.stringify(root)}, run = process.env.PAPERCLIP_RUN_ID ?? null;
const record = value => appendFileSync(root + '/provider.jsonl', JSON.stringify({ run, ...value }) + '\\n');
const send = value => process.stdout.write(JSON.stringify(value) + '\\n');
async function gate(name) {
  if (!existsSync(root + '/' + name)) return;
  const pipe = await open(root + '/' + name);
  writeFileSync(root + '/' + name + '.reached', '');
  try { await pipe.readFile(); } finally { await pipe.close(); }
}
if (process.argv[2] === '--version') { console.log('codex-cli 0.999.0'); process.exit(0); }
writeFileSync(root + '/boxes/owned-' + run, JSON.stringify([process.ppid, process.pid]));
const runtime = process.env.PAPERCLIP_PI_RUNTIME_DIR;
const sessionDir = runtime && runtime + '/pi-sessions/' + createHash('sha256').update(process.env.PAPERCLIP_NORMALIZED_SESSION_ID).digest('hex');
if (sessionDir) mkdirSync(sessionDir, { recursive: true });
const pending = new Map();
let threadId = null, turnId = null, steerable = true, contract = { revision: '1', criterionIds: ['objective'] };
const saved = name => root + '/conversations/' + threadId + '.' + name;
const say = (role, text) => {
  const line = JSON.stringify({ type: 'message', message: { role, content: [{ type: 'text', text }] } }) + '\\n';
  if (sessionDir) appendFileSync(sessionDir + '/session.jsonl', line);
  appendFileSync(saved('jsonl'), line);
};
const call = (tool, args) => new Promise(resolve => {
  const id = 'tool-' + randomUUID();
  pending.set(id, resolve);
  send({ id, method: 'item/tool/call', params: { threadId, turnId, callId: id, tool, arguments: args } });
});
function readContract(input) {
  for (const part of input ?? []) try {
    const outer = JSON.parse(part.text), envelope = typeof outer.message === 'string' ? JSON.parse(outer.message) : outer;
    const found = envelope.task?.completionContract ?? envelope.completionContract;
    if (found?.revision && Array.isArray(found.criteria)) contract = { revision: found.revision, criterionIds: found.criteria.map(c => c.id) };
    if (outer.completion?.revision) contract = outer.completion;
  } catch {}
}
async function turn(input) {
  const raw = JSON.stringify(input), mine = turnId;
  record({ kind: 'input', threadId, text: raw });
  say('user', raw);
  readContract(input);
  if (raw.includes('HOLD-OTHER')) await gate('other');
  else if (raw.includes('HOLD-TURN')) { steerable = !raw.includes('NO-STEER'); await gate('turn'); }
  if (raw.includes('FAIL-TURN') && existsSync(root + '/fail')) return settle('failed', { message: 'The scripted Pi could not answer.' });
  if (turnId !== mine) return; // Interrupted while it waited.
  // The sandbox loses its Runner and the provider together, in the middle of the turn.
  if (raw.includes('LOSE-RUNNER') && existsSync(root + '/lose')) { process.kill(process.ppid, 'SIGKILL'); return process.kill(process.pid, 'SIGKILL'); }
  // A question to the person, once: the turn with the answer has the options in it.
  if (raw.includes('ASK-FIRST') && !raw.includes('Steel')) {
    await call('request_human_input', { idempotencyKey: 'beam', interactionKind: 'questions', title: 'The beam', prompt: 'Which beam?', continuationPolicy: 'wake_assignee',
      payload: { version: 1, questions: [{ id: 'beam', prompt: 'Which beam?', selectionMode: 'single', options: [{ id: 'a', label: 'Oak' }, { id: 'b', label: 'Steel' }] }] } });
  }
  await call('paperclip_finish', { schema: 'paperclip.run_result.v1', reportedWorkDisposition: 'done', summary: 'Inspected.', evidence: [], verification: [],
    artifacts: [], attentionRequests: [], completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
      criteria: contract.criterionIds.map(criterionId => ({ criterionId, status: 'satisfied', evidenceRefs: [] })) } });
  say('assistant', 'Inspected.');
  send({ method: 'item/completed', params: { threadId, turnId, item: { id: 'answer-' + randomUUID(), type: 'agentMessage', text: 'Inspected.' } } });
  settle('completed');
}
function settle(status, error) {
  writeFileSync(saved('turn'), JSON.stringify({ id: turnId, status, items: [] }));
  send({ method: 'turn/completed', params: { threadId, turn: { id: turnId, status, ...(error ? { error } : {}) } } });
  turnId = null;
}
createInterface({ input: process.stdin }).on('line', line => {
  const message = JSON.parse(line), { id, method, params } = message;
  if (!method) {
    pending.get(id)?.(message.result);
    pending.delete(id);
  } else if (method === 'initialize') send({ id, result: { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'scripted' } } });
  else if (method === 'thread/start' || method === 'thread/resume') {
    threadId = method === 'thread/resume' && params?.threadId ? params.threadId : randomUUID();
    if (!existsSync(saved('jsonl'))) writeFileSync(saved('jsonl'), JSON.stringify({ type: 'session', id: threadId }) + '\\n');
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? 'scripted', modelProvider: 'scripted' } });
  } else if (method === 'thread/read') {
    const last = existsSync(saved('turn')) ? JSON.parse(readFileSync(saved('turn'), 'utf8')) : null;
    send({ id, result: { thread: { id: threadId, sessionId: threadId, turns: [...(last && last.id !== turnId ? [last] : []), ...(turnId ? [{ id: turnId, status: 'inProgress' }] : [])] } } });
  } else if (method === 'turn/steer') {
    if (steerable) send({ id, result: { turnId } });
    else send({ id, error: { code: -32000, message: 'The scripted Pi takes no message during this turn.' } });
  } else if (method === 'turn/interrupt') {
    send({ id, result: {} });
    if (turnId) settle('interrupted');
  } else if (method === 'turn/start') {
    turnId = randomUUID();
    writeFileSync(saved('turn'), JSON.stringify({ id: turnId, status: 'inProgress', items: [] }));
    send({ id, result: { turn: { id: turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { threadId, turn: { id: turnId, status: 'inProgress' } } });
    // Answer after the Runner has the turn/start response, as a provider does.
    setImmediate(() => turn(params?.input).catch(error => settle('failed', { message: String(error) })));
  } else if (id !== undefined) send({ id, result: {} });
}).on('close', () => process.kill(process.pid, 'SIGKILL')); // Pi ends with its Runner, also while it waits.
`;
}

/** A sealed provider pack that serves Pi only. Its Pi driver is the scripted one. */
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
    target: { platform: process.platform, architecture: process.arch }, artifacts,
    distDigest: tree("dist", ["directory\0cli\n", member("cli/pi-app-server-proxy.cjs", artifacts.piProxy.sha256), member("cli/pi-rpc-command.sh", command.sha256)]).sha256,
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime", [member("cli.js", artifacts.piExecutable.sha256)]), resources: tree("pi-resources", [member("README.md", resources.sha256)]) } };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: sha256(JSON.stringify(payload, (_, value) => value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b))) : value)) }));
  return root;
}

/**
 * A port for this test alone, though the server or the Runner takes it only later. The system hands out none of this range by itself, so no
 * other program gets it by chance. And the test keeps the port 5,000 above it taken until its server stops: another test that picks the same
 * one finds that and picks again. With a port that somebody else has, no Runner would start on that server.
 */
async function ownPort(kept: Server[]): Promise<number> {
  const port = randomInt(20_000, 25_000);
  const listen = (at: number) => new Promise<Server | null>(resolve => {
    const listener = createNetServer();
    listener.once("error", () => resolve(null)).listen(at, "127.0.0.1", () => resolve(listener));
  });
  const sign = await listen(port + 5_000), trial = sign && await listen(port);
  if (!trial) {
    sign?.close();
    return ownPort(kept);
  }
  kept.push(sign);
  await new Promise<void>(resolve => trial.close(() => resolve()));
  return port;
}

/** Who sends a request: a signed-in person, or an agent with a key of its own. */
export type Person = { id: string; cookie: string };
export type Sender = Person | { id: string; token: string; runId: string };

export async function startSandboxServer() {
  const root = await mkdtemp(join(tmpdir(), "sandbox-server-"));
  const database = await startEmbeddedPostgresTestDatabase("sandbox-server-");
  const db = createDb(database.connectionString), storage = createMaintenanceS3Boundary();
  const name = "sandbox-server-" + randomUUID();
  let child: ChildProcess | undefined, exited = Promise.resolve();
  const kept: Server[] = [];
  async function stop() {
    for (const at of GATES) { // Nobody may wait at a gate of a case that broke off, the test's own end included.
      if (!existsSync(join(root, at))) continue;
      const waiting = await open(join(root, at), constants.O_RDWR | constants.O_NONBLOCK);
      await rm(join(root, at));
      await waiting.close();
    }
    if (child) spawnSync("pkill", ["-KILL", "-f", name]);
    await exited;
    spawnSync("pkill", ["-KILL", "-f", root]); // A Runner outlives its server. Its command names this directory.
    for (const sign of kept) sign.close();
    storage.server.closeAllConnections();
    storage.server.close();
    await db.$client.end();
    await database.cleanup();
    execFileSync("chmod", ["-R", "u+w", root]); // The server keeps some of its files read-only.
    await rm(root, { recursive: true, force: true });
  }
  try {
    await mkdir(join(root, "conversations"));
    await writeFile(join(root, "provider.jsonl"), "");
    await writeFile(join(root, "pi"), scriptedPi(root), { mode: 0o755 });
    const [port, runnerPort] = await Promise.all([ownPort(kept), ownPort(kept)]);
    const certificate = await writeLoopbackSandboxPlugin(join(root, "plugin"), join(root, "boxes"), runnerPort);
    // Every sandbox has the same port of this machine, so one Runner runs at a time.
    execFileSync("cc", ["-x", "c", "-o", join(root, "runnerd"), "-"], { input: `#include <string.h>\n#include <unistd.h>
      int main(int argc, char **argv) {
        for (int i = 1; i + 1 < argc; i++) if (strcmp(argv[i], "--listen-port") == 0) argv[i + 1] = "${runnerPort}";
        execv(${JSON.stringify(defaultCapabilityRunnerdBinary())}, argv);
        return 127;
      }` });
    await writeFile(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    const origin = `http://127.0.0.1:${port}`, config = join(root, "config.json"), secret = () => randomBytes(32).toString("hex");
    await writeFile(config, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(root, "backups") } },
      logging: { mode: "file", logDir: join(root, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    const env: NodeJS.ProcessEnv = {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test", NODE_EXTRA_CA_CERTS: certificate, PORT: String(port),
      PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: config, PAPERCLIP_INSTANCE_ID: "sandbox-server", PAPERCLIP_PUBLIC_URL: origin, DATABASE_URL: database.connectionString,
      PAPERCLIP_RUNNER_STATE_DIR: join(root, "state"), PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(root, "runnerd"), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: join(root, "pi"),
      PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: await sealPiPack(join(root, "pack"), join(root, "pi")), CODEX_HOME: join(root, "codex"), OPENAI_API_KEY: "fixture-key",
      PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(storage.server.address() as AddressInfo).port}`,
      AWS_EC2_METADATA_DISABLED: "true", AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture",
      PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), BETTER_AUTH_SECRET: secret(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
    };
    const tsx = ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs")], output: string[] = [];
    let ready = false, ended = false;
    child = spawn(process.execPath, ["--title=" + name, ...tsx, join(serverRoot, "src/index.ts")], { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env });
    exited = new Promise<void>(resolve => child!.once("exit", () => { ended = true; resolve(); }).once("error", () => { ended = true; resolve(); }));
    for (const stream of [child.stdout!, child.stderr!]) createInterface({ input: stream }).on("line", line => {
      if (output.push(line.slice(0, 300)) > 40) output.shift();
      if (line.includes("Server startup recovery complete")) ready = true;
    });
    await waitForCondition("the server to be ready", () => { if (ended) throw new Error("The server ended"); return ready; }, 180_000)
      .catch(error => { throw new Error(`${String(error)}\n${output.join("\n")}`); });

    async function signUp(who: string): Promise<Person> {
      const response = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", redirect: "manual", headers: { "content-type": "application/json", origin },
        body: JSON.stringify({ name: who, email: `${who.toLowerCase()}@example.test`, password: randomUUID() }) });
      const body = await response.json() as { user: { id: string } };
      return { id: body.user.id, cookie: response.headers.getSetCookie().map(value => value.split(";")[0]).join("; ") };
    }
    const avery = await signUp("Avery"), blake = await signUp("Blake");
    async function api<T = { id: string }>(method: string, path: string, body?: unknown, sender: Sender = avery): Promise<T> {
      const who: Record<string, string> = "token" in sender ? { authorization: "Bearer " + sender.token, "x-paperclip-run-id": sender.runId } : { origin, cookie: sender.cookie };
      const response = await fetch(origin + "/api" + path, { method, headers: { ...who, "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body) });
      const text = await response.text();
      // An invitation's path is the invitation itself, and an answer can repeat it, so neither goes into the log.
      if (!response.ok) throw new Error(path.startsWith("/invites/") ? `${method} /invites/… answered ${response.status}`
        : `${method} ${path} answered ${response.status}: ${text.slice(0, 300)}`);
      return JSON.parse(text) as T;
    }
    const accept = (url: string, person: Person) => api("POST", "/invites/" + new URL(url, origin).pathname.split("/").at(-1) + "/accept", { requestType: "human" }, person);
    const invite = execFileSync(process.execPath, [...tsx, join(serverRoot, "../packages/db/scripts/create-auth-bootstrap-invite.ts"), "--config", config, "--base-url", origin],
      { encoding: "utf8", env });
    await accept(invite.split(/\s+/).find(part => part.startsWith("http"))!, avery);
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    await api("POST", "/plugins/install", { packageName: join(root, "plugin"), isLocalPath: true });

    /** A company with Blake as a member, unless a case says otherwise, and one Pi agent that works on one task at a time. */
    async function company({ withBlake = true } = {}) {
      const companyId = (await api("POST", "/companies", { name: "Bridge inspection" })).id;
      if (withBlake) {
        const { inviteUrl } = await api<{ inviteUrl: string }>("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
        await accept(inviteUrl, blake);
      }
      const environment = await api("POST", `/companies/${companyId}/environments`, { name: "Inspection " + companyId, driver: "sandbox", config: { provider: "loopback" } });
      // Written, not created: the route's setup of an agent signs in to a live provider account.
      const agent = async (agentName: string) => (await db.insert(agents).values({ companyId, name: agentName, role: "engineer", status: "active",
        adapterType: "paperclip_runner", defaultEnvironmentId: environment.id, permissions: {},
        adapterConfig: { provider: "pi_rpc", lifecycleMode: "per_turn", model: "example/model", piRpcThinkingLevel: "low" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning())[0]!.id;
      return { companyId, agent, agentId: await agent("Worker") };
    }
    /** The agent that has this run, as it calls the server itself. */
    const as = async ({ id: runId, agentId }: { id: string; agentId: string }): Promise<Sender> => ({ id: agentId, runId, token: (await api<{ token: string }>("POST", `/agents/${agentId}/keys`, { name: "Test" })).token });
    const runsOf = (issueId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.createdAt));
    /** What the provider was given for this run: one entry for each turn. The last line can still be being written. */
    const given = async (runId: string) => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").slice(0, -1)
      .map(line => JSON.parse(line) as { run: string; kind: string; threadId: string; text: string }).filter(row => row.run === runId);
    /** Whoever reaches this gate says so in a file and waits there until the test opens it. That the pipe opens is no sign: a backup of the
     * machine opens it too. */
    async function gate(at: typeof GATES[number]) {
      const path = join(root, at);
      await rm(path + ".reached", { force: true });
      execFileSync("mkfifo", [path]);
      const writer = open(path, "w");
      writer.catch(() => undefined);
      return { reached: () => waitForCondition("someone at the gate " + at, () => existsSync(path + ".reached"), STEP_MS), async open() { await rm(path); await (await writer).close(); } };
    }
    const mark = { set: (file: typeof MARKS[number]) => writeFile(join(root, file), ""), clear: (file: typeof MARKS[number]) => rm(join(root, file), { force: true }) };
    /** Whether a case left nothing behind: no gate, no mark, no run and no request that still waits. */
    async function quiet() {
      const [left] = await db.execute(sql`select 1 from heartbeat_runs where status in ('queued', 'running', 'scheduled_retry')
        union all select 1 from agent_wakeup_requests where status in ('queued', 'claimed', 'deferred_issue_execution') limit 1`);
      return !left && ![...GATES, ...MARKS].some(file => existsSync(join(root, file)));
    }
    return { db, api, as, avery, blake, company, runsOf, given, gate, mark, quiet, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

export type SandboxServer = Awaited<ReturnType<typeof startSandboxServer>>;
