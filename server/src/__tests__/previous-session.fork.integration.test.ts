// A signed-in person's comment starts a native turn. Only the scripted provider sees the
// assembled first input, the actual list of tools, and which pages reached its conversation.
// The normal server, its startup sweep, runnerd and the stores run outside this process.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { constants, existsSync } from "node:fs";
import { mkdir, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it as test } from "vitest";
import { activityLog, agentWakeupRequests, agents, approvals, createDb, decisions, nativeHarnessBackups, heartbeatRunEvents, heartbeatRuns, issueApprovals, issueComments, issues, issueThreadInteractions, nativeRunFinalizations, runIdentityContexts, toolActionDeliveries, toolActionRequests, toolInvocations } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { waitForCondition } from "./helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";
import { writeLoopbackSandboxPlugin } from "./helpers/stop-loopback-sandbox-plugin.js";
import { failHandoffReads } from "./helpers/fail-handoff-reads.fork.js";
import { inParts } from "./helpers/test-parts.fork.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const tool = "read_previous_session";
// Each case starts servers and runs turns. In one piece the file is too long for a CI lane.
const it = inParts(test, 8);
/** Hang guards, far above a normal case. */
const CASE_MS = 300_000, STEP_MS = 150_000, READY_MS = 180_000;
type Provider = "codex" | "pi_rpc";

// The provider: it speaks the Pi driver's frames and, as Pi does, keeps its conversation and last turn on disk. After a
// restart it reports that turn as lost. It reads page by page. A page counts once it is in the conversation, so a
// provider that died before that asks for it again, as a model would. It waits at a gate where a test made one.
function standIn(root: string) {
  return `#!${process.execPath}
const { mkdirSync, appendFileSync, existsSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { readFile } = require('node:fs/promises');
const { randomUUID, createHash } = require('node:crypto');
const { createInterface } = require('node:readline');
const root = ${JSON.stringify(root)}, run = process.env.PAPERCLIP_RUN_ID ?? null;
const record = value => appendFileSync(root + '/provider.jsonl', JSON.stringify({ run, ...value }) + '\\n');
const send = value => process.stdout.write(JSON.stringify(value) + '\\n');
const gate = name => existsSync(root + '/' + name) ? readFile(root + '/' + name) : undefined;
if (process.argv[2] === '--version') { console.log('codex-cli 0.999.0'); process.exit(0); }
record({ kind: 'process', pid: process.pid, runner: process.ppid });
writeFileSync(root + "/boxes/owned-" + run, JSON.stringify([process.ppid, process.pid]));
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
// Something to say or to ask that a test left here, once.
const left = name => {
  if (!existsSync(root + '/' + name)) return undefined;
  const text = readFileSync(root + '/' + name, 'utf8');
  rmSync(root + '/' + name);
  return JSON.parse(text);
};
/** A card, by the server's own tool, or a question that this turn itself waits for. */
const raise = ({ name, args }) => name !== 'question-in-turn' ? call(name, args) : new Promise(resolve => {
  const id = 'question-' + randomUUID();
  pending.set(id, resolve);
  send({ id, method: 'item/tool/requestUserInput', params: { threadId, turnId, itemId: id, ...args } });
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
    const ask = () => read(at ? { offset: at } : { limit: 2 });
    let page = await ask();
    if (page.code === 'read_unavailable') page = await ask(); // As that answer says.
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
  // The server can also bring the earlier conversation as a file, and names its path.
  const copy = /The earlier conversation in (\\S+[.]jsonl)/.exec(raw);
  if (copy) record({ kind: 'file', path: copy[1], text: existsSync(copy[1]) ? readFileSync(copy[1], 'utf8') : '' });
  said('user', raw);
  const replies = [], card = left('raises');
  // A resumed turn can carry the task's earlier comments too, so the newest instruction comes first.
  if (existsSync(root + '/refuses')) {
    // A policy that declines, as the Pi driver types it.
    const message = 'Provider declined this request.', code = 'provider_policy_refusal';
    return settle('failed', { code, message, providerFailure: { schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'turn',
      category: 'invalid_request', message, providerCode: code, retryability: 'requires_action' } });
  }
  const answering = left('answering');
  if (answering) {
    const usage = { requests: 1, inputTokens: 10, outputTokens: 1 };
    send({ method: 'thread/tokenUsage/updated', params: { threadId, turnId, model: answering,
      tokenUsage: { total: usage, last: usage, runDelta: usage, runDeltaAvailable: true } } });
  }
  // A card or a button can start the turn without a comment. Ask even if the catalog omits the tool.
  if (left('read-once')) {
    await gate('before-read');
    said('toolResult', JSON.stringify(await read({})));
  } else if (left('measure')) {
    for (let i = 0; i < 3; i++) {
      await gate('page-' + i);
      said('toolResult', JSON.stringify(await read({})));
    }
    await gate('page-3');
  } else if (raw.includes('READ-ANYWAY')) await read({ limit: 2 });
  else if (raw.includes('CHOOSE-MARKERS') && !offered && !existsSync(saved('asked'))) {
    // Only this conversation's transcript gets the markers: no reply, comment or summary carries them to a later input.
    const [first, second, ...more] = left('says') ?? ['first-' + randomUUID(), 'second-' + randomUUID()];
    record({ kind: 'markers', first, second });
    for (const text of [first, second, ...more]) said('assistant', text);
    await gate('review');
    replies.push('Span inspected.');
  } else if (raw.includes('HOLD-TURN') && existsSync(root + '/turn')) {
    // Work that no sealed copy has: this turn ends with its Runner.
    const lost = 'lost-' + randomUUID();
    record({ kind: 'lost', first: lost });
    said('assistant', lost);
    await gate('turn');
  } else if (offered && raw.includes('LEAVE-UNREAD')) replies.push('I will leave that session unopened.');
  else if (offered || existsSync(saved('asked')) && !existsSync(saved('next'))) await readPages();
  if (left('whole-page')) said('toolResult', JSON.stringify(await read({})));
  if (raw.includes('TRY-SELECT') && offered) await read({ runId: randomUUID() });
  if (!replies.length) replies.push('Read done.');
  if (card && card.name) record({ kind: 'raised', result: await raise(card) });
  const waits = card && card.waits;
  if (waits !== 'without a report') record({ kind: 'finish', result: await call('paperclip_finish', { schema: 'paperclip.run_result.v1',
    reportedWorkDisposition: waits ? 'yielded' : 'done', summary: replies.join(' '), evidence: [], verification: [], artifacts: [], attentionRequests: [],
    ...(waits ? { continuation: { kind: 'response_wake', summary: 'The answer decides what comes next.', idempotencyKey: 'wait-' + randomUUID() } } : {}),
    completionClaim: { contractRevision: contract.revision, objectiveSatisfied: !waits, remainingWork: waits ? [{ description: 'Go on after the answer.', blocksCompletion: true }] : [],
      criteria: contract.criterionIds.map(criterionId => ({ criterionId, status: waits ? 'not_satisfied' : 'satisfied', evidenceRefs: [] })) } }) });
  await gate('ending');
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
    const restored = method === 'thread/resume' && sessionDir && existsSync(sessionDir + '/session.jsonl')
      ? readFileSync(sessionDir + '/session.jsonl', 'utf8') : undefined;
    const settingMatches = existsSync(root + '/expected-setting') && process.env.DEPLOY_TOKEN === readFileSync(root + '/expected-setting', 'utf8');
    record({ kind: 'open', method, threadId, tools, offered: tools.includes('read_previous_session'), restored, settingMatches });
    await gate('open');
    if (method === 'thread/resume' && existsSync(root + '/forgets')) {
      // The Pi driver's word for a conversation that it can't open.
      const message = 'pi_startup_refused: Pi requires a settled, complete owned session identity';
      return send({ id, error: { code: -32000, message, data: { providerFailure: { schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'startup',
        category: 'unknown', retryability: 'unknown', message } } } });
    }
    if (!existsSync(root + '/transcripts/' + threadId + '.jsonl')) transcript({ type: 'session', id: threadId });
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? 'stand-in', modelProvider: 'stand-in' } });
  } else if (method === 'thread/read') {
    let last = existsSync(saved('turn')) ? JSON.parse(readFileSync(saved('turn'), 'utf8')) : null;
    if (last?.status === 'inProgress' && last.id !== turnId) last = { ...last, status: 'failed',
      error: { code: 'provider_turn_lost_on_restore', recoverable: true, message: 'The previous Pi turn was lost when its process stopped.' } };
    send({ id, result: { thread: { id: threadId, sessionId: threadId,
      turns: [...(last && last.id !== turnId ? [last] : []), ...(turnId ? [{ id: turnId, status: 'inProgress' }] : [])] } } });
  } else if (method === 'turn/steer') {
    record({ kind: 'steer', threadId, raw: JSON.stringify(params) });
    // As the Pi driver says it when a turn is about to end.
    if (existsSync(root + '/unwilling')) send({ id, error: { code: -32000, message: 'pi_steer_not_delivered: the turn is ending' } });
    // The message is in the turn, and nobody hears of that.
    else if (!existsSync(root + '/unheard')) send({ id, result: { turnId } });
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

type ProviderRecord = { run: string | null; kind: string; path?: string; method?: string; threadId?: string; offered?: boolean; text?: string; raw?: string; restored?: string;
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
  // Each store takes as many objects as one ordinary suite needs. This one is longer, so each company's objects go to one of several.
  const stores = Array.from({ length: 8 }, () => createMaintenanceS3Boundary());
  const storeOf = (url: URL) => {
    const company = /[0-9a-f]{8}-[0-9a-f]{4}-/i.exec(decodeURIComponent(url.pathname + url.search))?.[0];
    return stores[company ? Number.parseInt(company.slice(0, 8), 16) % stores.length : 0]!;
  };
  // Faults at the object store boundary only. Damage bytes in transit, never the sealed object.
  let fault: "refuse" | "away" | "damage" | "unconfirmed" | undefined, faultCount = 0;
  let targetObject: string | undefined;
  // A store with versions names the version of each copy that it took, and answers a HEAD with the sum that came with it. Before the
  // sandbox goes, the server opens such a copy by itself and notes that on the copy's row.
  let versioned = false;
  const taken = new Map<string, { version: string; sum: string }>();
  const endpoint = createServer((req, res) => {
    const url = new URL(req.url!, "http://store.invalid"), sum = req.headers["x-amz-checksum-sha256"];
    if (versioned && req.method === "PUT" && typeof sum === "string") taken.set(url.pathname, { version: randomUUID(), sum });
    const copy = taken.get(url.pathname);
    if (copy && url.searchParams.get("versionId") === copy.version) url.searchParams.delete("versionId");
    const backup = req.url?.includes("/native-harness-backups/");
    const action = backup && targetObject && req.url?.includes(targetObject) && req.method === "GET" ? fault : undefined;
    if (backup && ((fault === "refuse" && req.method === "PUT") || action === "away")) {
      faultCount++;
      req.resume();
      res.writeHead(403).end();
      return;
    }
    const upstream = request({ host: "127.0.0.1", port: (storeOf(url).server.address() as AddressInfo).port,
      path: url.pathname + url.search, method: req.method, headers: req.headers }, reply => {
      // The store has the copy, and the server never hears of it.
      if (backup && fault === "unconfirmed" && req.method === "PUT") { faultCount++; reply.resume(); return; }
      res.writeHead(reply.statusCode!, { ...reply.headers, ...(copy ? { "x-amz-version-id": copy.version } : {}),
        ...(copy && req.method !== "GET" ? { "x-amz-checksum-sha256": copy.sum, "x-amz-checksum-type": "FULL_OBJECT" } : {}) });
      if (action !== "damage") return void reply.pipe(res);
      faultCount++;
      let changed = false;
      reply.on("data", (bytes: Buffer) => {
        if (!changed && bytes.length) { bytes[0] = bytes[0]! ^ 1; changed = true; }
        res.write(bytes);
      });
      reply.on("end", () => res.end());
    });
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  });
  type Server = { child: ChildProcess; name: string; exited: Promise<void>; output: string[]; ready: boolean };
  let server: Server | undefined;

  const running = new Set<Server>();
  /** Runs a server as if on another host: in a PID namespace of its own, so no server can look the other's process up. */
  function anotherHost() {
    const ids = ["--reuid", String(process.getuid!()), "--regid", String(process.getgid!()), "--clear-groups"];
    const found = [["bwrap", "--die-with-parent", "--unshare-pid", "--bind", "/", "/", "--dev-bind", "/dev", "/dev", "--proc", "/proc", "--"],
      ["sudo", "-n", "-E", "unshare", "--pid", "--fork", "--kill-child", "--mount-proc", "setpriv", ...ids, "env", "PATH=" + process.env.PATH, "HOME=" + root],
    ].find(([command, ...args]) => spawnSync(command!, [...args, "true"], { stdio: "ignore" }).status === 0);
    if (!found) throw new Error("This case needs a PID namespace: bubblewrap, or sudo without a password");
    return found;
  }
  async function start(host: string[] = []) {
    const port = await freePort();
    origin = "http://127.0.0.1:" + port;
    env.PORT = String(port);
    env.PAPERCLIP_PUBLIC_URL = origin;
    const name = "previous-session-" + randomUUID(); // The namespace's launcher can outlive a kill, so the server has a name.
    const [command, ...args] = [...host, process.execPath, "--title=" + name, "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"),
      join(serverRoot, "src/index.ts")];
    const child = spawn(command!, args, { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env });
    const output: string[] = [];
    const exited = new Promise<void>(resolve => { child.once("exit", () => resolve()).once("error", () => resolve()); });
    // Owned from here on. A start that fails ends its server before the test goes on.
    const started: Server = server = { child, name, exited, output, ready: false };
    running.add(started);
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
    if (target) spawnSync("pkill", ["-KILL", "-f", target.name]);
    await target?.exited;
    if (target) running.delete(target);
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
    // Each sandbox can use the same real loopback port, one run at a time. Record the
    // pid before exec so the test can distinguish loss of the controller from loss of runnerd.
    execFileSync("cc", ["-x", "c", "-o", join(root, "runnerd"), "-"], { input: `#include <stdio.h>\n#include <string.h>\n#include <unistd.h>
      int main(int argc, char **argv) {
        for (int i = 1; i + 1 < argc; i++) if (strcmp(argv[i], "--listen-port") == 0) {
          argv[i + 1] = "${runnerPort}";
          FILE *pid = fopen(${JSON.stringify(join(root, "runner-pid"))}, "w");
          if (!pid) return 126;
          fprintf(pid, "%d", getpid());
          fclose(pid);
        }
        execv(${JSON.stringify(defaultCapabilityRunnerdBinary())}, argv);
        return 127;
      }` });
    await writeFile(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    // A sandbox's task directory is saved to object storage.
    for (const store of stores) await new Promise<void>(resolve => store.server.listen(0, "127.0.0.1", resolve));
    await new Promise<void>(resolve => endpoint.listen(0, "127.0.0.1", resolve));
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
      PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: "previous-session",
      PAPERCLIP_RUNNER_STATE_DIR: join(root, "state"), CODEX_HOME: join(root, "codex"), OPENAI_API_KEY: "fixture-key",
      PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(root, "runnerd"), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: join(root, "provider"),
      PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: await sealPiPack(join(root, "pack"), join(root, "provider")),
      PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
      PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}`, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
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
    fault = undefined;
    faultCount = 0;
    targetObject = undefined;
    versioned = false;
    for (const name of ["silent", "full", "away"]) await rm(join(root, "boxes", name), { force: true });
    for (const name of ["refuses", "raises", "says", "unheard", "unwilling", "answering", "expected-setting", "read-once", "measure", "whole-page", "forgets"]) await rm(join(root, name), { force: true });
    // A case that stopped half way must not leave a gate to the next one.
    for (const name of ["open", "ask-0", "got-0", "ask-2", "acquire", "look", "turn", "review", "ending",
      "before-read", "page-0", "page-1", "page-2", "page-3"]) {
      const path = join(root, name);
      if (!existsSync(path)) continue;
      const waiting = await open(path, constants.O_RDWR | constants.O_NONBLOCK);
      await rm(path);
      await waiting.close();
    }
    // Every sandbox has the same port, so a Runner that a failed case left would fail the next one too.
    if (context.task.result?.state !== "fail") return;
    for (const child of running) await kill(child);
    spawnSync("pkill", ["-KILL", "-f", join(root, "boxes")]);
  });

  afterAll(async () => {
    const held = stores.map(store => store.snapshot().objects), objects = held.flat();
    console.info("the stores at the end", { each: held.map(store => store.length), objects: objects.length, bytes: objects.reduce((sum, object) => sum + object.bytes, 0) });
    for (const child of running) await kill(child);
    // A Runner outlives its server. Every one that is left has a sandbox of this file in its command.
    if (root) spawnSync("pkill", ["-KILL", "-f", root]);
    endpoint.closeAllConnections();
    endpoint.close();
    for (const store of stores) { store.server.closeAllConnections(); store.server.close(); }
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
  async function accept(url: string, person: Person) {
    const path = "/invites/" + new URL(url, origin).pathname.split("/").at(-1) + "/accept";
    const response = await fetch(origin + "/api" + path, { method: "POST", headers: { cookie: person.cookie, origin, "content-type": "application/json" },
      body: JSON.stringify({ requestType: "human" }) });
    expect(response.ok, "accept invitation").toBe(true);
  }
  const seen = async () => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").filter(Boolean).map(line => JSON.parse(line) as ProviderRecord);
  const records = async (id: string) => {
    const own = (await seen()).filter(record => record.run === id);
    const kind = (name: string) => own.filter(record => record.kind === name);
    return { opens: kind("open"), inputs: kind("input"), requests: kind("request"), finishes: kind("finish"), unexpected: kind("unexpected"),
      files: kind("file"), processes: kind("process"), steers: kind("steer"), raised: kind("raised").map(record => record.result), markers: kind("markers")[0], lost: kind("lost")[0]?.first, reads: kind("read").map(record => ({ callId: record.callId, args: record.args, result: value(record.result) })) };
  };

  /** The provider waits where this gate is, until the case opens it or the provider dies. */
  async function gate(name: string) {
    const path = join(root, name);
    execFileSync("mkfifo", [path]);
    // The write end opens when the provider waits there.
    const writer = open(path, "w");
    let timer: NodeJS.Timeout | undefined;
    const reached = Promise.race([writer, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error("Provider did not reach " + name)), STEP_MS);
    })]).finally(() => clearTimeout(timer));
    reached.catch(() => undefined);
    return { reached, async remove() { await rm(path); await (await reached).close(); } };
  }

  async function company(provider: Provider | "legacy" = "pi_rpc", chat = false, warm = false) {
    const companyId = (await api("POST", "/companies", { name: "Bridge inspection" })).id;
    // The company's own AI account, for every person's runs. Nothing calls its address: the provider is the program above. Every connection
    // says "openai", as a gateway's does, whatever model runs on it.
    const connect = async (name: string) => {
      const { connectionId, grantId } = await api<{ connectionId: string; grantId: string }>("POST", "/companies/" + companyId + "/ai-connections", {
        provider: "openai", method: "api_key", ownership: "shared", name, apiKey: "key-of-" + name, allAgents: true,
        routing: { kind: "local", protocol: "responses", baseUrl: "http://127.0.0.1:9/v1" } });
      return { aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId, grantId } };
    };
    // A program from before the Runner has its own login.
    const account = provider === "legacy" ? {} : await connect("company-account");
    const heartbeat = { enabled: false, wakeOnDemand: true };
    const invite = await api<{ inviteUrl: string }>("POST", "/companies/" + companyId + "/invites", { allowedJoinTypes: "human", humanRole: "operator" });
    await accept(invite.inviteUrl, secondUser);
    const environment = await api("POST", "/companies/" + companyId + "/environments", { name: "Inspection " + companyId, driver: "sandbox", config: { provider: "loopback" } });
    const native = (provider: Provider) => ({ adapterType: "paperclip_runner", defaultEnvironmentId: environment.id,
      adapterConfig: { provider, ...(warm ? { lifecycleMode: "warm", idleTimeoutMs: 600_000 } : { lifecycleMode: "per_turn" }), ...(provider === "codex" ? { model: "gpt-sample" } : { model: "example/gpt-sample", piRpcThinkingLevel: "low" }) } });
    /** An administrator changes the agent's model, or its AI connection, or both. */
    const move = (change: { model?: string; connection?: object }) => api("PATCH", "/agents/" + agentId, {
      ...(change.model ? { adapterConfig: { ...native("pi_rpc").adapterConfig, model: change.model } } : {}),
      ...(change.connection ? { runtimeConfig: { heartbeat, ...change.connection } } : {}) });
    // There is no live account to enroll. The direct command emits the CLI's session receipt, not a native record. Like a
    // real agent it says that the task is done, with its own key.
    const command = join(root, "legacy");
    await writeFile(command, `#!${process.execPath}
const { PAPERCLIP_API_URL: url, PAPERCLIP_API_KEY: key, PAPERCLIP_TASK_ID: task, PAPERCLIP_RUN_ID: run } = process.env;
console.log(JSON.stringify({ role: "meta", type: "session.resume_hint", session_id: require("node:crypto").randomUUID() }));
fetch(url.replace(/\\/api$/, "") + "/api/issues/" + task, { method: "PATCH", body: JSON.stringify({ status: "done" }),
  headers: { authorization: "Bearer " + key, "content-type": "application/json", "x-paperclip-run-id": run } }).then(response => {
  if (!response.ok) throw new Error("The task was not updated: " + response.status);
  console.log(JSON.stringify({ role: "assistant", content: "Inspection complete." }));
});\n`, { mode: 0o755 });
    const agent = async (name: string) => {
      const id = randomUUID();
      await db.insert(agents).values({ id, companyId, name, role: "engineer", status: "active",
        ...(provider === "legacy" ? { adapterType: "kimi_local", adapterConfig: { command, cwd: root, engine: "cli" } } : native(provider)),
        runtimeConfig: { heartbeat, ...account }, permissions: {} });
      return id;
    };
    const agentId = await agent("Worker");
    const issueId = chat ? (await api("POST", "/companies/" + companyId + "/chats/" + agentId, {})).id
      : (await api("POST", "/companies/" + companyId + "/issues", { title: "Inspect the bridge", status: "done", priority: "medium",
        assigneeAgentId: agentId, workspaceSelection: { kind: "task_directory" } })).id;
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
        if (!row || row.next || ["queued", "running", "scheduled_retry"].includes(row.run.status)) return false;
        const { id, status } = row.run;
        if (status === "succeeded" && row.holder === id) return false;
        // A run whose copy the store refused is accepted, and the server lets it go without the last measure.
        if (fault === "refuse" && status === "succeeded") return true;
        return (await events(id, "lifecycle")).some(event => event.message === "task.run.measured" && event.payload?.outcome === status);
      }, STEP_MS).catch(error => {
        console.info("state at deadline", { count, status: row?.run.status, phase: row?.run.nativePhase, code: row?.run.errorCode,
          next: !!row?.next, held: !!row?.holder, fault, faultCount });
        throw error;
      });
      if (row!.run.status !== "succeeded") console.info("ended", { status: row!.run.status, phase: row!.run.nativePhase, code: row!.run.errorCode,
        disposition: await disposition(row!.run.id), reason: (row!.run.resultJson?.remoteRunnerRecovery as { reason?: string } | undefined)?.reason });
      expect(row!.run.status, row!.run.error ?? "run").toBe("succeeded");
      const run = await api<{ status: string }>("GET", "/heartbeat-runs/" + row!.run.id);
      expect(run.status).toBe("succeeded");
      return row!.run;
    }

    const comment = (body: string, person = firstUser) => api("POST", "/issues/" + issueId + "/comments", { body, ...(chat ? { clientRequestId: randomUUID() } : { reopen: true }) }, person);
    const audits = (runId: string) => db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.runId, runId),
      eq(activityLog.action, "previous_session.redacted_viewed")));
    const backups = (runId: string) => db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.runId, runId)));
    const reset = () => api("POST", "/agents/" + agentId + "/runtime-state/reset-session", { taskKey: issueId });
    async function firstTurn() {
      await comment("CHOOSE-MARKERS for the first span.");
      const first = await ended(issueId, 1);
      expect(first.responsibleUserId).toBe(firstUser.id);
      if (provider === "legacy") {
        expect((await api<{ status: string }>("GET", "/issues/" + issueId)).status).toBe("done");
        // The person wants to look at it first. The next message comes to a task in review.
        await api("PATCH", "/issues/" + issueId, { status: "in_review" });
        expect(first.nativeSessionId).toBeNull();
        expect(first.sessionIdAfter).toBeTruthy();
      } else {
        expect(await backups(first.id)).toMatchObject([{ status: "current" }]);
        expect(first.nativeSessionId).toBeTruthy();
      }
      await reset();
      if (provider !== "pi_rpc") await api("PATCH", "/agents/" + agentId, native("pi_rpc"));
      return first;
    }
    return { companyId, agentId, issueId, agent, native, connect, move, environment, audits, backups, firstTurn, runs, events, disposition, comment, reset, ended };
  }

  const refusal = "No previous session is available to this run. Continue from the task's current state.";
  const instruction = "Read your previous session with read_previous_session to pick up where you left off.";
  function expectHandoff(input: string, ids: string[], sentence = instruction) {
    for (const id of ids) expect(input.includes(id), "earlier run ID in provider input").toBe(false);
    expect(input.includes("Previous runs:")).toBe(false);
    expect(input.includes(sentence), sentence).toBe(true);
  }
  /** What a run gets of a conversation that it may not see: one sentence. Its first input has no run ID, session ID or start time of the
   * earlier runs, and none of the text that only the earlier conversation holds. There is no file of it, no reader, no offer and no audit
   * row. The task's own messages and summary stay. */
  async function verifyRefused(c: Company, next: Run, earlier: Run[]) {
    const { inputs, opens, files } = await records(next.id);
    expect(inputs).toHaveLength(1);
    expect(opens.map(open => open.method)).toEqual(["thread/start"]);
    const input = inputs[0]!.raw!, found: string[] = [];
    for (const run of earlier) {
      const before = await records(run.id), finished = run.finishedAt!.toISOString();
      const values = { run: run.id, nativeSession: run.nativeSessionId, session: run.sessionIdAfter, runner: run.runnerInstanceId,
        thread: before.opens[0]?.threadId, started: run.startedAt?.toISOString(), first: before.markers?.first, second: before.markers?.second };
      found.push(...Object.entries(values).filter(([, value]) => value && input.includes(value)).map(([name]) => name));
      // The task's own summary dates its last run.
      if (input.replaceAll(" at " + finished, "").includes(finished)) found.push("finished");
    }
    const observed = { found, file: files.length, reader: opens[0]!.tools!.includes(tool), instruction: input.includes(tool), offer: !!next.runnerProfileJson?.previousSessionRead,
      explained: /Previous runs:|different person|does not have access|there is no|cannot be opened|Why this conversation is new/.test(input.slice(0, input.indexOf("native-session-handoff.v1"))),
      sentence: input.split(refusal).length - 1, audits: (await c.audits(next.id)).length };
    console.info("may not see it", { earlier: earlier.map(run => run.id), next: next.id, ...observed });
    expect(observed).toEqual({ found: [], file: 0, reader: false, instruction: false, offer: false, explained: false, sentence: 1, audits: 0 });
  }
  const histories = ["normal", "unread"] as const;
  type History = typeof histories[number];
  const withHistories = <const T extends readonly [string, ...unknown[]]>(rows: readonly T[]) =>
    rows.flatMap(row => histories.map(history => ({ name: row[0], history, row })));
  const notYours = { outcome: "failed", code: "not_yours", message: refusal };

  const noBackup = { outcome: "failed", code: "no_backup", message: "Your previous session exists but cannot be opened because there is no sealed backup." };
  const responseModel = (run: Run) => (run.runnerProfileJson?.providerResponseModel as { name: string } | undefined)?.name ?? null;

  // Repeat refusals on independent tasks. Normally the catalog stops Pi. If the handoff can't load
  // history the server offers the reader, so the same facts have to stop the call inside the reader.
  // Restore the database before the call: a failed lookup there must never pass for a refusal.
  async function askInTurn(c: Company, history: History | undefined, startTurn: () => Promise<unknown>, answering: string | null = null) {
    if (!history) return startTurn(); // The first person's control reads the ordinary two pages.
    const ask = await gate("before-read");
    await writeFile(join(root, "read-once"), "true");
    if (answering) await writeFile(join(root, "answering"), JSON.stringify(answering));
    const restore = history === "unread" ? await failHandoffReads(db, 99) : undefined;
    try {
      await startTurn();
      await ask.reached;
      const live = async () => (await c.runs(c.issueId)).at(-1)!;
      if (answering) await waitForCondition("the server records Pi's response model", async () => responseModel(await live()) === answering, STEP_MS);
      expect((await live()).status).toBe("running");
    } finally {
      await restore?.();
    }
    await ask.remove();
  }

  async function verifyRead(c: Company, next: Run, expected: typeof notYours | typeof noBackup | null) {
    const offered = expected !== null;
    const { opens, inputs, requests, reads } = await records(next.id);
    expect(opens.map(open => [open.method, open.tools!.includes(tool)])).toEqual([["thread/start", offered]]);
    expect(inputs.map(input => input.offered)).toEqual([offered]);
    expect(requests.map(request => request.args)).toEqual([{}]);
    expect(reads.map(read => read.callId)).toEqual([requests[0]!.callId]);
    if (offered) {
      expect(next.runnerProfileJson?.previousSessionRead).toEqual({ schema: "paperclip.previous-session-read.v1", runId: next.id });
      expect(reads[0]!.result).toEqual(expected);
    } else {
      expect(next.runnerProfileJson).not.toHaveProperty("previousSessionRead");
      expect(reads[0]!.result).toMatchObject({ success: false });
      expect(JSON.stringify(reads[0]!.result)).toContain("Paperclip did not authorize tool " + tool + " for this run");
    }
    expect(await c.audits(next.id)).toEqual([]);
  }

  async function verifyDenied(c: Company, next: Run, earlier: Run[], history: History) {
    if (history === "normal") await verifyRefused(c, next, earlier);
    // Only the fallback text here: the wake itself can carry a decision's originRunId.
    else expectHandoff(handoffOf((await records(next.id)).inputs[0]!.text!), earlier.map(run => run.id), "the task's history couldn't be read just now");
    await verifyRead(c, next, history === "unread" ? notYours : null);
  }

  it.each(["pi_rpc", "legacy"] as const)("another person's first input after %s", async provider => {
    const c = await company(provider), first = await c.firstTurn();
    await c.comment("Check the second span.", secondUser);
    const next = await c.ended(c.issueId, 2);
    expect(next.responsibleUserId).toBe(secondUser.id);
    await verifyRefused(c, next, [first]);
  }, CASE_MS);

  /** A person sets the agent's trust, as on its page. */
  const trust = (c: Company, trustPreset: "standard" | "low_trust_review") => api("PATCH", "/agents/" + c.agentId + "/permissions", { canCreateAgents: false,
    canAssignTasks: false, trustPreset, authorizationPolicy: { trustPreset, ...(trustPreset === "low_trust_review"
      ? { trustBoundary: { mode: trustPreset, companyId: c.companyId, rootIssueId: c.issueId, issueIds: [c.issueId] } } : {}) } });
  const trustOf = (run: Run) => (run.contextSnapshot?.executionPolicy as { trustPreset?: string } | undefined)?.trustPreset;

  it.each(histories)("an earlier run with low trust is not named to a run with standard trust (%s history)", async history => {
    const c = await company();
    await trust(c, "low_trust_review");
    const first = await c.firstTurn();
    await trust(c, "standard");
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 2);
    expect(next.responsibleUserId).toBe(first.responsibleUserId);
    expect(trustOf(first)).toBe("low_trust_review");
    expect(next.contextSnapshot).not.toHaveProperty("executionPolicy");
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  it.each(histories)("an earlier run with standard trust is not named to a run with low trust (%s history)", async history => {
    const c = await company();
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    // Nobody resets the session. The change of trust starts the new conversation.
    await trust(c, "low_trust_review");
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 2);
    expect(next.responsibleUserId).toBe(first.responsibleUserId);
    expect(first.contextSnapshot).not.toHaveProperty("executionPolicy");
    expect(trustOf(next)).toBe("low_trust_review");
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  /** The tool results that the provider's saved conversation holds. */
  const conversation = async (threadId: string) => (await readFile(join(root, "transcripts", `${threadId}.jsonl`), "utf8")).split("\n")
    .filter(line => line.includes('"role":"toolResult"')).join("\n");
  const lastTurnMissing = "The last turn of this session is not in this copy. The task's history has what was kept of it.";
  /** `note`: the copy lacks the newest turn, and each page says so. `refused`: what the first read got before it was made again. */
  async function verifyPages(c: Company, firstId: string, runId: string, earlier = [firstId], { note, refused = [], whole = false }: { note?: string; refused?: unknown[]; whole?: boolean } = {}) {
    const { inputs, opens, reads, requests, unexpected, finishes } = await records(runId);
    const { markers } = await records(firstId);
    expect(opens.map(row => [row.method, row.offered])).toEqual([["thread/start", true]]);
    expect(inputs).toHaveLength(1);
    expectHandoff(inputs[0]!.raw!, earlier);
    expect(unexpected).toHaveLength(0);
    expect(finishes).toHaveLength(1);
    expect(requests.map(row => row.args)).toEqual([...refused.map(() => ({ limit: 2 })), { limit: 2 }, { offset: 2 }, ...(whole ? [{}] : [])]);
    expect(new Set(requests.map(row => row.callId)).size).toBe(requests.length);
    expect(reads.map(row => row.callId)).toEqual(requests.map(row => row.callId));
    expect(reads.slice(0, refused.length).map(row => row.result)).toEqual(refused);
    const pages = reads.slice(refused.length, refused.length + 2).map(row => row.result);
    expect(pages.map(page => page.note)).toEqual([note, note]);
    expect(inputs[0]!.raw!.includes(lastTurnMissing), "only the reader says it").toBe(false);
    expect(pages[0]).toMatchObject({ entries: [{ role: "user" }, { role: "assistant", text: markers!.first }], nextOffset: 2 });
    expect(pages[1]).toEqual({ ...(note ? { note } : {}), entries: [{ role: "assistant", text: markers!.second }, { role: "assistant", text: "Span inspected." }], nextOffset: null });
    if (whole) expect(reads.at(-1)!.result).toEqual({ entries: pages.flatMap(page => page.entries), nextOffset: null });
    const saved = await conversation(opens[0]!.threadId!);
    const audit = await c.audits(runId);
    expect(audit).toHaveLength(whole ? 3 : 2);
    for (const row of audit) {
      expect(row).toMatchObject({ actorType: "agent", actorId: c.agentId, entityId: firstId, runId });
      expect(row.details).toEqual({ rawPayloadRevealed: false });
    }
    for (const marker of [markers!.first!, markers!.second!]) {
      expect(inputs[0]!.raw!.includes(marker)).toBe(false);
      expect(saved.split(marker)).toHaveLength(whole ? 3 : 2);
      expect(JSON.stringify(audit).includes(marker)).toBe(false);
    }
    return opens[0]!.threadId;
  }

  // The next server has completed its startup sweep while the first still owns this turn.
  // PostgreSQL stops the read after admission, before any page can be returned.
  async function holdBackups() {
    let release!: () => void, locked!: () => void;
    const until = new Promise<void>(resolve => { release = resolve; });
    const ready = new Promise<void>(resolve => { locked = resolve; });
    const held = db.transaction(async tx => {
      await tx.execute(sql`lock table native_harness_backups in access exclusive mode`);
      locked();
      await until;
    });
    await Promise.race([ready, held]);
    return {
      waiting: () => waitForCondition("the backup query to block", async () => (await db.execute(sql`select 1 from pg_locks
        where not granted and relation = 'native_harness_backups'::regclass and mode = 'AccessShareLock'`)).length > 0, STEP_MS),
      async release() { release(); await held; },
    };
  }

  /** The Runner and its provider are not there any more. */
  const gone = (pids: number[]) => waitForCondition("Runner and provider exit", () => pids.every(pid => {
    try { process.kill(pid, 0); return false; } catch (error) { return (error as NodeJS.ErrnoException).code === "ESRCH"; }
  }), STEP_MS);

  type Company = Awaited<ReturnType<typeof company>>;
  type Run = Awaited<ReturnType<Company["ended"]>>;
  const owner = async (c: Company) => (await db.select().from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, c.companyId), eq(nativeRunFinalizations.issueId, c.issueId)))
    .orderBy(asc(nativeRunFinalizations.createdAt))).at(-1)!;

  async function takeover(c: Company, stop: "pending" | "received" | "between", loss: "alive" | "gone" | "restart" = "alive", change = false) {
    const first = await c.firstTurn(), a = server!;
    const ask = await gate("ask-0"), later = stop === "pending" ? undefined : await gate(stop === "received" ? "got-0" : "ask-2");
    const acquire = change ? await gate("acquire") : null;
    await c.comment("Check the second span.");
    if (acquire) {
      await acquire.reached;
      await api("PATCH", "/agents/" + c.agentId, { adapterConfig: { ...c.native("pi_rpc").adapterConfig, env: { BRIDGE_SPAN: "second" } } });
      await acquire.remove();
    }
    await ask.reached;
    const rows = await c.runs(c.issueId), run = rows.at(-1)!, before = await owner(c);
    if (change) {
      // The run that was prepared with the old settings opened nothing and was offered nothing. The server prepares it
      // again. In a sandbox it then finds the first box's workspace, gives this run up and starts one retry.
      const parked = rows[1]!;
      console.info("settings changed", { parked: parked.status, error: parked.error, again: parked.id === run.id, retry: run.retryOfRunId === parked.id });
      expect(parked.resultJson?.configurationSupersession).toMatchObject({ attempt: 1 });
      expect(rows).toHaveLength(parked.id === run.id ? 2 : 3);
      if (parked.id !== run.id) {
        expect(run.retryOfRunId).toBe(parked.id);
        expect(parked.runnerProfileJson).not.toHaveProperty("previousSessionRead");
        expect((await records(parked.id)).processes).toHaveLength(0);
      }
    }
    expect(before.runId).toBe(run.id);
    expect(before.controllerPid).toBe(a.child.pid);
    await start();
    const b = server!;
    const lock = later ? undefined : await holdBackups();
    try {
      await ask.remove();
      if (later) await later.reached;
      else await lock!.waiting();
      const prior = await records(run.id);
      expect(prior.requests).toHaveLength(1);
      expect(prior.reads).toHaveLength(later ? 1 : 0);
      expectHandoff(prior.inputs[0]!.raw!, [first.id]);
      expect((await owner(c)).controllerBootId).toBe(before.controllerBootId);
      const runner = Number(await readFile(join(root, "runner-pid"), "utf8"));
      expect(runner).toBeGreaterThan(1);
      expect(prior.processes[0]!.runner).toBe(runner);
      expect(a.child.exitCode).toBeNull();
      expect(b.child.exitCode).toBeNull();
      await kill(a);
      process.kill(runner, 0);
      process.kill(prior.processes[0]!.pid!, 0);
      console.info("at cut", { stop, run: run.id, a: a.child.pid, b: b.child.pid, runner, parent: prior.processes[0]!.runner, generation: before.controllerGeneration });
      if (loss !== "alive") {
        process.kill(runner, "SIGKILL");
        await gone([runner, prior.processes[0]!.pid!]);
        if (loss === "restart") await writeFile(join(root, "boxes", c.environment.id, "rebooted"), new Date().toISOString());
      }
    } finally {
      await lock?.release();
      await later?.remove();
    }
    if (loss !== "alive") {
      // A remote Runner is not a local checkpoint. Its loss ends this run, and the server starts one new run by itself: at
      // once when the sandbox was stopped, and after it has settled the task when the sandbox says that it was restarted.
      await waitForCondition("the failed run and the one that follows", async () => {
        const runs = await c.runs(c.issueId);
        return runs[1]?.status === "failed" && runs.length > 2;
      }, 2 * STEP_MS);
      const failed = (await c.runs(c.issueId))[1]!;
      expect(run.runnerProfileJson?.previousSessionRead).toMatchObject({ runId: run.id });
      expect(failed.id).toBe(run.id);
      expect(failed.error).toBe(loss === "restart" ? "runner_state_identity_mismatch: authority_indeterminate" : "runner_remote_process_identity_unavailable");
      expect((await records(run.id)).inputs).toHaveLength(1);
      expect(await c.audits(run.id)).toHaveLength(later ? 1 : 0);
      const markers = (await records(first.id)).markers!;
      const kept = await conversation((await records(run.id)).opens[0]!.threadId!);
      expect(kept.split(markers.first!).length - 1).toBe(stop === "between" ? 1 : 0);
      expect(kept.includes(markers.second!)).toBe(false);
      expect((await c.events(run.id, "native.interrupted_turn_outcome_unknown")).map(event => event.payload?.replayed)).toEqual(loss === "restart" ? [] : [false]);
      const retry = await c.ended(c.issueId, 3), follow = await records(retry.id);
      expect((await c.runs(c.issueId)).map(item => item.id)).toEqual([first.id, run.id, retry.id]);
      expect(retry.nativeSessionId).not.toBe(run.nativeSessionId);
      expect(follow.opens.map(entry => entry.method)).toEqual(["thread/start"]);
      expect(follow.opens[0]!.threadId).not.toBe((await records(run.id)).opens[0]!.threadId);
      expect(follow.inputs).toHaveLength(1);
      const input = follow.inputs[0]!.raw!;
      console.info("retry", { stop, loss, failed: run.id, retry: retry.id, reader: follow.opens[0]!.offered, namesFirst: input.includes(first.id),
        results: follow.reads.map(entry => entry.result.code), audits: (await c.audits(retry.id)).length });
      expect(follow.opens[0]!.offered).toBe(true);
      // Selection policy: the interrupted conversation wins, not the older sealed one.
      const message = "Your previous session exists but cannot be opened because there is no sealed backup.";
      const ids = [run.id, first.id];
      expectHandoff(handoffOf(follow.inputs[0]!.text!), ids, message);
      expect(input.includes(first.id)).toBe(false);
      expect(follow.reads.map(entry => entry.result)).toEqual([{ outcome: "failed", code: "no_backup", message }]);
      expect(await c.audits(retry.id)).toHaveLength(0);
      for (const marker of [markers.first!, markers.second!]) {
        expect(input.includes(marker)).toBe(false);
        expect(JSON.stringify(follow.reads).includes(marker)).toBe(false);
      }
      return { input, ids, message };
    }
    const finished = await c.ended(c.issueId, rows.length);
    const after = await records(run.id), now = await owner(c);
    console.info("takeover", { run: finished.id, generation: now.controllerGeneration, disposition: await c.disposition(run.id),
      opens: after.opens.map(entry => entry.method), results: after.reads.map(entry => entry.result.nextOffset ?? entry.result.code ?? "end"),
      audits: (await c.audits(run.id)).length });
    expect(b.child.exitCode).toBeNull();
    expect(run.runnerProfileJson?.previousSessionRead).toMatchObject({ runId: run.id });
    expect(finished.id).toBe(run.id);
    expect(now.controllerGeneration).toBeGreaterThan(before.controllerGeneration);
    expect(now.controllerPid).toBe(b.child.pid);
    expect(now.controllerBootId).not.toBe(before.controllerBootId);
    expect((await c.runs(c.issueId)).map(row => row.id)).toEqual(rows.map(row => row.id));
    const thread = await verifyPages(c, first.id, run.id);
    await c.comment("READ-ANYWAY, then go on.");
    const ordinary = await c.ended(c.issueId, rows.length + 1);
    expect(ordinary.nativeSessionId).toBe(finished.nativeSessionId);
    expect(ordinary.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    const resumed = await records(ordinary.id);
    expect(resumed.opens.map(row => [row.method, row.threadId, row.offered])).toEqual([["thread/resume", thread, false]]);
    expect(resumed.reads.map(row => row.result)).toMatchObject([{ success: false }]);
    expect(JSON.stringify(resumed.reads)).toContain("Paperclip did not authorize tool " + tool + " for this run");
    expect(await c.audits(ordinary.id)).toHaveLength(0);
  }
  it.each(["pending", "received", "between"] as const)(
    "a running peer takes over: %s", async stop => { await takeover(await company(), stop); }, CASE_MS);

  it.each(["pending", "received", "between"] as const)(
    "remote Runner lost: %s", async stop => {
      const { input, ids, message } = (await takeover(await company(), stop, "gone"))!;
      expectHandoff(input, ids, message);
    }, CASE_MS);
  it("sandbox restarted during a pending read", async () => { await takeover(await company(), "pending", "restart"); }, 2 * CASE_MS);

  it("a later turn dies: the retry reads only the last sealed turn", async () => {
    const c = await company(), a = server!;
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    expect(await c.backups(first.id)).toMatchObject([{ status: "current" }]);
    const turn = await gate("turn");
    await c.comment("HOLD-TURN at the second span.");
    await turn.reached;
    const lost = (await c.runs(c.issueId)).at(-1)!, during = await records(lost.id), [provider] = during.processes;
    expect(during.opens.map(entry => [entry.method, entry.offered])).toEqual([["thread/resume", false]]);
    expect(lost.nativeSessionId).toBe(first.nativeSessionId);
    await start(); // This peer runs before the stop. Nothing tells it which run to take.
    await kill(a);
    process.kill(provider!.runner!, "SIGKILL");
    await gone([provider!.runner!, provider!.pid!]);
    await turn.remove();
    const retry = await c.ended(c.issueId, 3), follow = await records(retry.id);
    const [, failed] = await c.runs(c.issueId);
    expect((await c.runs(c.issueId)).map(run => run.id)).toEqual([first.id, lost.id, retry.id]);
    expect(failed).toMatchObject({ status: "failed", error: "runner_remote_process_identity_unavailable" });
    expect((await c.events(lost.id, "native.interrupted_turn_outcome_unknown")).map(event => event.payload?.replayed)).toEqual([false]);
    const input = follow.inputs[0]!.raw!;
    console.info("retry after a later turn", { lost: lost.id, retry: retry.id, reader: follow.opens[0]!.offered, namesFirst: input.includes(first.id),
      results: follow.reads.map(row => row.result.nextOffset ?? row.result.code ?? "end"), audits: (await c.audits(retry.id)).length,
      lostTurn: (await c.backups(lost.id)).map(row => row.status) });
    // The lost turn is not sent again, and the conversation that it was in gets no more input.
    expect((await records(lost.id)).inputs).toHaveLength(1);
    expect(retry.nativeSessionId).not.toBe(lost.nativeSessionId);
    expect(await verifyPages(c, first.id, retry.id, [lost.id, first.id], { note: lastTurnMissing })).not.toBe(during.opens[0]!.threadId);
    // The lost turn is in no sealed copy. The server can keep a record of it, which no conversation goes on from, and nothing of it comes back.
    expect((await c.backups(lost.id)).filter(row => ["current", "superseded"].includes(row.status))).toHaveLength(0);
    expect(during.lost).toBeTruthy();
    expect(input.includes(during.lost!) || JSON.stringify(follow.reads).includes(during.lost!)).toBe(false);
  }, CASE_MS);

  it("a succeeded turn whose save was never confirmed: the reader gives the last confirmed copy and says that a turn is missing", async () => {
    const c = await company(), a = server!;
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    fault = "unconfirmed";
    await c.comment("CHOOSE-MARKERS for the second span.");
    await waitForCondition("the store to have the second copy", () => faultCount > 0, STEP_MS);
    await kill(a);
    fault = undefined;
    await start();
    // The next server settles the run on its answer. It does not save the turn again.
    await waitForCondition("the second run to be settled", async () => (await c.runs(c.issueId))[1]?.status === "succeeded"
      && !(await db.select({ holder: issues.executionRunId }).from(issues).where(eq(issues.id, c.issueId)))[0]!.holder, STEP_MS);
    const second = (await c.runs(c.issueId))[1]!;
    expect(second.nativeSessionId).toBe(first.nativeSessionId);
    await c.comment("Check the third span.");
    // The sandbox is a new one. A start that opens nothing can come before the run that begins the new conversation.
    await waitForCondition("a new conversation", async () => {
      const { nativeSessionId } = (await c.runs(c.issueId)).at(-1)!;
      return !!nativeSessionId && nativeSessionId !== first.nativeSessionId;
    }, 2 * STEP_MS);
    const runs = await c.runs(c.issueId), next = await c.ended(c.issueId, runs.length), before = runs.slice(0, -1), { markers } = await records(second.id);
    const { inputs, reads } = await records(next.id), handoff = handoffOf(inputs[0]!.text!);
    console.info("after a save that was never confirmed", { next: next.id, before: before.map(run => [run.id, run.status, run.error]), why: handoff.includes(anyReason) });
    for (const run of before.slice(2)) expect((await records(run.id)).processes).toHaveLength(0);
    expect((await c.backups(first.id)).map(row => row.status)).toEqual(["current"]);
    expect((await c.backups(second.id)).map(row => row.status)).toEqual(["pending"]);
    await verifyPages(c, first.id, next.id, [first.id, second.id], { note: lastTurnMissing });
    expect(before.filter(run => handoff.includes(run.id))).toHaveLength(0);
    for (const marker of [markers!.first!, markers!.second!]) expect(inputs[0]!.raw!.includes(marker) || JSON.stringify(reads).includes(marker)).toBe(false);
  }, 2 * CASE_MS);

  it("a run that was stopped before its turn is no missing turn", async () => {
    const c = await company();
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1), opening = await gate("open");
    await c.comment("Inspect the second span.");
    await opening.reached;
    const stopped = (await c.runs(c.issueId)).at(-1)!;
    await api("POST", "/heartbeat-runs/" + stopped.id + "/cancel", {});
    await opening.remove();
    await waitForCondition("the stop to settle", async () => (await c.runs(c.issueId))[1]?.status === "cancelled", STEP_MS);
    expect((await c.runs(c.issueId))[1]!.nativeSessionId).toBe(first.nativeSessionId);
    expect((await records(stopped.id)).inputs).toHaveLength(0);
    await c.reset();
    await c.comment("Check the third span.");
    await verifyPages(c, first.id, (await c.ended(c.issueId, 3)).id, [first.id, stopped.id]);
  }, CASE_MS);

  it("another person's handoff after a lost Runner", async () => {
    const c = await company(), a = server!, turn = await gate("turn");
    await c.comment("HOLD-TURN at the first span.");
    await turn.reached;
    const lost = (await c.runs(c.issueId)).at(-1)!, during = await records(lost.id), [provider] = during.processes;
    await start();
    await kill(a);
    process.kill(provider!.runner!, "SIGKILL");
    await gone([provider!.runner!, provider!.pid!]);
    await turn.remove();
    const retry = await c.ended(c.issueId, 2);
    await c.reset();
    await c.comment("Check the second span.", secondUser);
    const next = await c.ended(c.issueId, 3), { inputs, opens } = await records(next.id), input = inputs[0]!.raw!, text = inputs[0]!.text!;
    expect(next.responsibleUserId).toBe(secondUser.id);
    const handoff = handoffOf(text);
    expect(handoff.startsWith("## Fresh session handoff")).toBe(true);
    expect(handoff.split(refusal)).toHaveLength(2);
    for (const run of [lost, retry]) expect(handoff.includes(run.id) || handoff.includes(run.nativeSessionId!)).toBe(false);
    expect(opens.map(open => open.offered)).toEqual([false]);
    expect(input.includes(tool) || input.includes(during.lost!)).toBe(false);
    expect(next.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    expect(await c.audits(next.id)).toHaveLength(0);
    console.info("another person after a lost Runner", { lost: lost.id, next: next.id, reader: opens[0]!.offered, inHandoff: handoff.split(lost.id).length - 1 });
  }, CASE_MS);

  it.each([["checks the whole conversation after a second person joined it", false], ["checks the whole conversation for the person who joined it", true]] as const)("%s", async (_, joined) => {
    const c = await company(), person = joined ? secondUser : firstUser;
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    await c.comment("Here is the inspection sheet.", secondUser);
    const mixed = await c.ended(c.issueId, 2);
    expect(mixed.responsibleUserId).toBe(secondUser.id);
    expect(mixed.nativeSessionId).toBe(first.nativeSessionId);
    await c.reset();
    await c.comment("Look at the sheet.", person);
    const current = await c.ended(c.issueId, 3);
    expect(current.responsibleUserId).toBe(person.id);
    await verifyRefused(c, current, [first, mixed]);
  }, CASE_MS);

  it("offers a person's own session when another person's run came before it", async () => {
    const c = await company(), other = await c.firstTurn();
    // This conversation is the second person's alone. Only the run before it was somebody else's.
    await c.comment("CHOOSE-MARKERS for the second span.", secondUser);
    const own = await c.ended(c.issueId, 2);
    expect(own.responsibleUserId).toBe(secondUser.id);
    expect(own.nativeSessionId).not.toBe(other.nativeSessionId);
    expect(await c.backups(own.id)).toMatchObject([{ status: "current" }]);
    await c.reset();
    await c.comment("Check the third span.", secondUser);
    const next = await c.ended(c.issueId, 3), { inputs } = await records(next.id);
    expect(next.responsibleUserId).toBe(secondUser.id);
    console.info("own session after another person's", { other: other.id, own: own.id, next: next.id, namesOwn: inputs[0]!.raw!.includes(own.id),
      namesOther: inputs[0]!.raw!.includes(other.id), sentence: inputs[0]!.raw!.includes(refusal) });
    expect(inputs[0]!.raw!.includes(other.id)).toBe(false);
    await verifyPages(c, own.id, next.id);
  }, CASE_MS);

  it.each([["goes on in a conversation that read nothing", false], ["starts a new conversation after the earlier session was read", true]] as const)(
    "on a shared AI account another person's message %s", async (_, reads) => {
      const c = await company(), first = reads ? await c.firstTurn() : undefined;
      await c.comment(reads ? "Check the second span." : "CHOOSE-MARKERS for the first span.");
      const before = await c.ended(c.issueId, reads ? 2 : 1);
      if (first) await verifyPages(c, first.id, before.id);
      await c.comment("What did you find?", secondUser);
      const next = await c.ended(c.issueId, reads ? 3 : 2), { opens } = await records(next.id);
      console.info("another person on a shared AI account", { reads, before: before.id, next: next.id, sameConversation: next.nativeSessionId === before.nativeSessionId,
        opens: opens.map(open => [open.method, open.offered]) });
      expect([before, next].map(run => run.responsibleUserId)).toEqual([firstUser.id, secondUser.id]);
      expect(next.nativeSessionId === before.nativeSessionId).toBe(!reads);
      if (first) await verifyRefused(c, next, [first, before]);
      else expect(opens.map(open => [open.method, open.offered])).toEqual([["thread/resume", false]]);
    }, CASE_MS);

  it("takes the reader off the list again on the same server, for the next message and for another person", async () => {
    const c = await company(), first = await c.firstTurn(), a = server!;
    await c.comment("Check the second span.");
    const read = await c.ended(c.issueId, 2), thread = await verifyPages(c, first.id, read.id);
    await c.comment("Go on with the third span.");
    const later = await c.ended(c.issueId, 3), { opens } = await records(later.id);
    expect(opens.map(open => [open.method, open.threadId, open.offered])).toEqual([["thread/resume", thread, false]]);
    expect(later.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    await c.reset();
    await c.comment("Check the fourth span.", secondUser);
    await verifyRefused(c, await c.ended(c.issueId, 4), [first, read, later]);
    expect(server).toBe(a);
  }, CASE_MS);

  it("resumes an unused offer on a shared account without the earlier run ID", async () => {
    const c = await company(), first = await c.firstTurn();
    await c.comment("LEAVE-UNREAD for now.");
    const before = await c.ended(c.issueId, 2), offered = await records(before.id);
    expect(before.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(offered.opens.map(row => [row.method, row.offered])).toEqual([["thread/start", true]]);
    expect(offered.requests).toHaveLength(0);
    expect(await c.audits(before.id)).toHaveLength(0);

    await c.comment("What did you find?", secondUser);
    const next = await c.ended(c.issueId, 3), resumed = await records(next.id);
    expect([before, next].map(run => run.responsibleUserId)).toEqual([firstUser.id, secondUser.id]);
    expect(next.nativeSessionId).toBe(before.nativeSessionId);
    expect(resumed.opens.map(row => [row.method, row.threadId, row.offered])).toEqual([["thread/resume", offered.opens[0]!.threadId, false]]);
    expect(resumed.requests).toHaveLength(0);
    expect(await c.audits(next.id)).toHaveLength(0);
    expect(resumed.inputs).toHaveLength(1);
    expect(resumed.inputs[0]!.raw!.includes(first.id)).toBe(false);
    const restored = resumed.opens[0]!.restored!;
    expect(restored.includes("LEAVE-UNREAD")).toBe(true);
    expectHandoff(restored, [first.id]);
    expectHandoff(offered.inputs[0]!.raw!, [first.id]);
  }, CASE_MS);

  it.each([
    ["rechecks the person if a second person's comment joins before the first read", false],
    ["refuses a mixed run even after the original person writes again", true],
  ] as const)("%s", async (_, returns) => {
    const c = await company(), first = await c.firstTurn(), ask = await gate("ask-0");
    await c.comment("Check the second span.");
    await ask.reached;
    const live = (await c.runs(c.issueId)).at(-1)!;
    expect(live.responsibleUserId).toBe(firstUser.id);
    expect(live.runnerProfileJson?.previousSessionRead).toMatchObject({ runId: live.id });
    await c.comment("Here is the inspection sheet.", secondUser);
    await waitForCondition("the second person's accepted steer", async () =>
      (await c.runs(c.issueId)).find(row => row.id === live.id)?.responsibleUserId === secondUser.id, STEP_MS);
    if (returns) {
      await c.comment("Please go on with the inspection.", firstUser);
      await waitForCondition("the original person's accepted steer", async () =>
        (await c.runs(c.issueId)).find(row => row.id === live.id)?.responsibleUserId === firstUser.id, STEP_MS);
    }
    await ask.remove();
    const finished = await c.ended(c.issueId, 2), after = await records(finished.id);
    expect(finished.id).toBe(live.id);
    expect(finished.responsibleUserId).toBe(returns ? firstUser.id : secondUser.id);
    expect(after.reads.map(row => row.result)).toEqual([{ outcome: "failed", code: "not_yours", message: refusal }]);
    expect(await c.audits(finished.id)).toHaveLength(0);
    expectHandoff(after.inputs[0]!.raw!, [first.id]);
  }, CASE_MS);

  it.each(histories)("another person's message that the turn may have got, although nobody confirmed it, takes part in that turn (%s history)", async history => {
    const c = await company(), turn = await gate("turn");
    await writeFile(join(root, "unheard"), "");
    await c.comment("HOLD-TURN at the first span.");
    await turn.reached;
    const held = (await c.runs(c.issueId))[0]!;
    await c.comment("Here is the inspection sheet.", secondUser);
    await waitForCondition("the message in the turn", async () => (await records(held.id)).steers.length === 1, STEP_MS);
    const acquire = await gate("acquire");
    await turn.remove();
    const first = await c.ended(c.issueId, 1);
    expect(first.responsibleUserId).toBe(firstUser.id);
    expect(await db.select({ person: runIdentityContexts.responsibleUserId, status: runIdentityContexts.status }).from(runIdentityContexts)
      .where(and(eq(runIdentityContexts.runId, first.id), eq(runIdentityContexts.cause, "steering")))).toEqual([{ person: secondUser.id, status: "pending" }]);
    // The message comes again in a turn of its own. That one is stopped before it opens anything, so only the first turn can have the message.
    await acquire.reached;
    const again = (await c.runs(c.issueId))[1]!;
    await api("POST", "/heartbeat-runs/" + again.id + "/cancel", {});
    await acquire.remove();
    await waitForCondition("the stop to settle", async () => (await c.runs(c.issueId))[1]?.status === "cancelled", STEP_MS);
    expect((await records(again.id)).processes).toHaveLength(0);
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 3);
    expect(next.responsibleUserId).toBe(firstUser.id);
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  it("a run from before the Runner names no model and no account, so it is not offered", async () => {
    const c = await company("legacy"), first = await c.firstTurn();
    await c.comment("Inspect the second span.");
    const next = await c.ended(c.issueId, 2), after = await records(next.id);
    expect(after.inputs).toHaveLength(1);
    await verifyRefused(c, next, [first]);
  }, CASE_MS);

  it.each(["agent", "task", "generation"] as const)("no reader across a different %s", async boundary => {
    const c = await company("pi_rpc", boundary === "generation");
    const first = await c.firstTurn();
    let target = c.issueId;
    if (boundary === "agent") {
      const other = await c.agent("Second worker");
      await api("PATCH", "/issues/" + target, { assigneeAgentId: other, status: "todo" });
    } else if (boundary === "task") {
      target = (await api("POST", "/companies/" + c.companyId + "/issues", {
        title: "Inspect another bridge", status: "todo", assigneeAgentId: c.agentId, workspaceSelection: { kind: "task_directory" },
      })).id;
    } else {
      await c.comment("/new");
      await c.ended(target, 2); // The reset command itself has no provider input.
      await c.comment("Inspect a different span.");
    }
    const next = await c.ended(target, boundary === "task" ? 1 : boundary === "generation" ? 3 : 2);
    if (boundary === "generation") expect(next.contextSnapshot?.conversationSessionGeneration).toBe(1);
    if (boundary === "agent") expect(next.agentId).not.toBe(first.agentId);
    if (boundary === "task") expect(next.issueId).not.toBe(first.issueId);
    const seen = await records(next.id);
    expect(seen.inputs).toHaveLength(1);
    expect(seen.opens.map(item => item.offered)).toEqual([false]);
    expect(seen.inputs[0]!.raw!.includes(first.id)).toBe(false);
    expect(/previous session|read_previous_session/i.test(seen.inputs[0]!.raw!)).toBe(false);
    expect(next.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    expect(await c.audits(next.id)).toHaveLength(0);
  }, CASE_MS);

  it("withholds a registered value, keeping the adjacent clean message", async () => {
    const c = await company(), first = await c.firstTurn();
    const markers = (await records(first.id)).markers!;
    // Register a synthetic marker only after it reached the original transcript. The next
    // launch resolves the reference and populates the server's own output registry.
    const secret = await api("POST", "/companies/" + c.companyId + "/secrets", { name: "Sample marker", key: "BRIDGE_MARKER", value: markers.first });
    await api("PATCH", "/agents/" + c.agentId, { adapterConfig: { ...c.native("pi_rpc").adapterConfig, env: {
      BRIDGE_MARKER: { type: "secret_ref", secretId: secret.id, version: "latest" },
    } } });
    await c.comment("Check the second span. TRY-SELECT");
    const next = await c.ended(c.issueId, 2), { reads } = await records(next.id);
    expect(JSON.stringify(reads).includes(markers.first!)).toBe(false);
    expect(JSON.stringify(reads).includes(markers.second!)).toBe(true);
    expect(reads.at(-1)!.result).toMatchObject({ error: { code: "invalid_tool_call", retryable: false } });
    expect(await c.audits(next.id)).toHaveLength(reads.length - 1);
    const events = await api("GET", "/heartbeat-runs/" + next.id + "/events?limit=500");
    expect(JSON.stringify(events).includes(markers.first!)).toBe(false);
    expect(JSON.stringify(events).includes(markers.second!)).toBe(true);
  }, CASE_MS);

  it("withholds a message that holds a token which nobody registered, and masks the name of the server's own user", async () => {
    await api("PATCH", "/instance/settings/general", { censorUsernameInLogs: true });
    try {
      const c = await company(), first = "first-" + randomUUID(), second = "second-" + randomUUID();
      // Put together here, so that no scanner takes this file for a leak.
      const token = ["gh", "p_"].join("") + randomBytes(18).toString("hex");
      await writeFile(join(root, "says"), JSON.stringify([first, second, `The sheet opens with ${token}.`, `The sheet is in ${root}/sheets.`]));
      const run = await c.firstTurn();
      await c.comment("Check the second span.");
      const next = await c.ended(c.issueId, 2), { reads, opens } = await records(next.id);
      const [, page] = reads.map(row => row.result as { entries: { text: string }[]; nextOffset: number | null });
      expect(reads).toHaveLength(2);
      expect(page!.entries.map(entry => entry.text.replace(/in \S+\.$/, "in …."))).toEqual([second, "The sheet is in ….", "Span inspected."]);
      expect(page!.nextOffset).toBeNull();
      const kept = JSON.stringify(reads) + await conversation(opens[0]!.threadId!);
      expect(kept.includes(first), "the page did reach the conversation").toBe(true);
      expect(kept.includes(token)).toBe(false);
      expect(page!.entries[1]!.text.includes(root)).toBe(false);
      expect(await c.audits(next.id)).toMatchObject([{ entityId: run.id }, { entityId: run.id }]);
    } finally { await api("PATCH", "/instance/settings/general", { censorUsernameInLogs: false }); }
  }, CASE_MS);

  /** Another person's run on the task comes first, in a conversation of its own. Then the first person's agent says these things in another one. */
  async function afterAnotherPersonsRun(c: Company, more: string[] = []) {
    await c.comment("Inspect the pier.", secondUser);
    const other = await c.ended(c.issueId, 1);
    await c.reset();
    await writeFile(join(root, "says"), JSON.stringify(["first-" + randomUUID(), "second-" + randomUUID(), ...more]));
    await c.comment("CHOOSE-MARKERS for the first span.");
    const own = await c.ended(c.issueId, 2);
    expect(own.nativeSessionId).not.toBe(other.nativeSessionId);
    await c.reset();
    return { other, own };
  }

  it("withholds a value that only another run of the task has on record, plain, encoded and short", async () => {
    // Words, so that nothing but a record tells that they are to be kept back. The second one is too short for any filter by form.
    const long = "seven grey herons at pier " + (1_000 + randomBytes(2).readUInt16BE()), short = "Zq" + randomBytes(1).toString("hex"), encoded = Buffer.from(long).toString("base64");
    const c = await company(), { other, own } = await afterAnotherPersonsRun(c, ["Look for " + long + ".", "It is written " + encoded + ".", "The mark is " + short + "."]), ask = await gate("ask-0");
    await c.comment("Check the second span.");
    await ask.reached;
    // Each start puts the values of the task's earlier runs on its own record too. So these come onto the other run only now, one in each list, by the server's own registries.
    await inServer(`const store = createRunOutputSecretStore(db), registry = createRunSecretRedactionRegistry(db);
await store.registerAll(input.companyId, input.runId, [input.long]);
await registry.registerToolValues(input.companyId, input.runId, [input.short]);
return true;`, { companyId: c.companyId, runId: other.id, long, short });
    await ask.remove();
    const next = await c.ended(c.issueId, 3), runs = await c.runs(c.issueId), kept = await conversation((await records(next.id)).opens[0]!.threadId!);
    for (const value of [long, short]) expect(runs.map(run => JSON.stringify(run.contextSnapshot).includes(createHash("sha256").update(value).digest("hex")))).toEqual([true, false, false]);
    await verifyPages(c, own.id, next.id);
    for (const value of [long, encoded, short]) expect(kept.includes(value)).toBe(false);
  }, CASE_MS);

  it.each(["paperclipSecretRedactions", "paperclipOutputSecretRedactions"])("gives no text while another run of the task has a list of values that cannot be read: %s", async key => {
    const c = await company(), { other } = await afterAnotherPersonsRun(c), ask = await gate("ask-0"), got = await gate("got-0");
    await c.comment("Check the second span.");
    await ask.reached;
    const list = (value: object) => db.update(heartbeatRuns).set({ contextSnapshot: sql`(${heartbeatRuns.contextSnapshot} - ${key}::text) || ${JSON.stringify(value)}::jsonb` }).where(eq(heartbeatRuns.id, other.id));
    const before = other.contextSnapshot?.[key];
    await list({ [key]: [{ fingerprintSha256: "without its material" }] });
    try {
      await ask.remove();
      await got.reached;
    } finally { await list(before === undefined ? {} : { [key]: before }); }
    await got.remove();
    const next = await c.ended(c.issueId, 3), { reads } = await records(next.id);
    const unavailable = { outcome: "failed", code: "read_unavailable", message: "The server cannot check this now; call this tool again in a minute." };
    expect(reads.map(row => row.result)).toEqual([unavailable, unavailable]);
    expect(await c.audits(next.id)).toHaveLength(0);
  }, CASE_MS);

  it("opens no saved record of another task's runs or cards for a page", async () => {
    const c = await company(), first = await c.firstTurn();
    const { id: other } = await api("POST", "/companies/" + c.companyId + "/issues", { title: "Inspect the pier", status: "done" });
    type Blocks = { runs: number; cards: number };
    const blocks = async () => {
      const rows = await db.execute<{ relname: string; blocks: string }>(sql`select relname, toast_blks_hit + toast_blks_read as blocks from pg_statio_all_tables
        where relname in ('heartbeat_runs', 'issue_thread_interactions')`);
      const of = (name: string) => Number(rows.find(row => row.relname === name)!.blocks);
      return { runs: of("heartbeat_runs"), cards: of("issue_thread_interactions") } satisfies Blocks;
    };
    /** How much of the saved records of runs and cards this opens, in blocks. A connection reports its reads when it ends. */
    const opened = async (read: () => Promise<unknown>) => {
      await db.execute(sql`select pg_stat_force_next_flush()`);
      const before = await blocks();
      await read();
      let now = await blocks(), last: Blocks | undefined;
      await waitForCondition("the reads to be counted", async () => { last = now; now = await blocks(); return now.runs === last.runs && now.cards === last.cards && now.runs > before.runs; }, STEP_MS);
      return { runs: now.runs - before.runs, cards: now.cards - before.cards };
    };
    let waiting = await gate("page-0");
    await writeFile(join(root, "measure"), "true");
    await c.comment("Check the second span.");
    await waiting.reached;
    const live = (await c.runs(c.issueId))[1]!;
    expect(live.status).toBe("running");
    expect(live.runnerProfileJson?.previousSessionRead).toMatchObject({ runId: live.id });
    const { opens, inputs } = await records(live.id);
    expect(opens.map(open => [open.method, open.tools!.includes(tool)])).toEqual([["thread/start", true]]);
    expectHandoff(inputs[0]!.raw!, [first.id]);
    const { markers } = await records(first.id);
    let count = 0;
    const page = async () => {
      const reached = await gate("page-" + ++count);
      await waiting.remove();
      await reached.reached;
      waiting = reached;
      const { reads } = await records(live.id);
      expect(reads).toHaveLength(count);
      expect(reads.at(-1)).toMatchObject({ args: {}, result: { entries: [{ role: "user" }, { role: "assistant", text: markers!.first },
        { role: "assistant", text: markers!.second }, { role: "assistant", text: "Span inspected." }], nextOffset: null } });
      const audit = await c.audits(live.id);
      expect(audit).toHaveLength(count);
      for (const row of audit) {
        expect(row).toMatchObject({ actorType: "agent", actorId: c.agentId, entityId: first.id, runId: live.id });
        expect(row.details).toEqual({ rawPayloadRevealed: false });
      }
    };
    await opened(page); // Let the launch's own reads reach the counters before measuring a page.
    const alone = await opened(page);
    // Six hundred runs and as many answered cards of other tasks, with text that does not compress away.
    await db.execute(sql`with pad as materialized (select string_agg(md5(n::text), '') as text from generate_series(1, 4000) n)
      insert into heartbeat_runs (company_id, agent_id, status, invocation_source, created_at, context_snapshot)
      select ${c.companyId}::uuid, ${c.agentId}::uuid, 'succeeded', 'automation', now() - make_interval(mins => n), jsonb_build_object('issueId', md5((n % 20)::text), 'saved', pad.text)
      from generate_series(1, 600) n, pad`);
    await db.execute(sql`with pad as materialized (select string_agg(md5(n::text), '') as text from generate_series(1, 4000) n)
      insert into issue_thread_interactions (company_id, issue_id, kind, status, payload, result, resolved_by_user_id, resolved_at)
      select ${c.companyId}::uuid, ${other}::uuid, 'ask_user_questions', 'answered', '{}'::jsonb, jsonb_build_object('saved', pad.text), ${secondUser.id}, now()
      from generate_series(1, 600) n, pad`);
    // Now, or the database does it by itself while the case measures, and that counts as well.
    await db.execute(sql`vacuum (analyze) heartbeat_runs`);
    await db.execute(sql`vacuum (analyze) issue_thread_interactions`);
    const all = await opened(() => db.transaction(async tx => {
      await tx.execute(sql`select count(context_snapshot->>'none') from heartbeat_runs where company_id = ${c.companyId}::uuid`);
      await tx.execute(sql`select count(result->>'none') from issue_thread_interactions where company_id = ${c.companyId}::uuid`);
      await tx.execute(sql`select pg_stat_force_next_flush()`);
    }));
    const among = await opened(page);
    await waiting.remove();
    expect((await c.ended(c.issueId, 2)).id).toBe(live.id);
    expect(await c.audits(live.id)).toHaveLength(3);
    console.info("blocks of saved records", { alone, all, among });
    expect(all.runs, "the measure sees each run").toBeGreaterThan(600 * 10);
    expect(all.cards, "the measure sees each card").toBeGreaterThan(600 * 10);
    expect(among.runs).toBeLessThan(alone.runs + all.runs / 20);
    expect(among.cards).toBeLessThan(alone.cards + all.cards / 20);
  }, CASE_MS);

  it("ends a page before it gets too large, and cuts a message that is too large for a page of its own", async () => {
    const c = await company(), long = (words: number) => randomUUID() + " spans".repeat(words), says = [long(1), long(1), long(3_000), long(3_000), long(8_000)];
    await writeFile(join(root, "says"), JSON.stringify(says));
    await c.firstTurn();
    await c.comment("Check the second span.");
    const { reads } = await records((await c.ended(c.issueId, 2)).id);
    const pages = reads.map(row => row.result as { entries: { text: string }[]; nextOffset: number | null });
    expect(pages.map(page => page.nextOffset)).toEqual([2, 4, 5, null]);
    expect(pages.map(page => page.entries.map(entry => entry.text)).slice(1)).toEqual([[says[1], says[2]], [says[3]],
      [says[4]!.slice(0, 4_000) + " [message truncated]", "Span inspected."]]);
    for (const page of pages) expect(Buffer.byteLength(JSON.stringify(page))).toBeLessThanOrEqual(32_000);
  }, CASE_MS);

  // The answer goes through the Runner and into the database. Neither takes half a letter, and the database takes no NUL: one of them ended the run.
  it.each([
    ["is cut in the middle of an emoji", "a" + "🌉".repeat(9_000), "a" + "🌉".repeat(1_999) + " [message truncated]"],
    ["is cut between two emojis", "🌉".repeat(9_000), "🌉".repeat(2_000) + " [message truncated]"],
    ["has half an emoji of its own", "before \ud83c after", "before \ufffd after"],
    ["has a NUL", "before \0 after", "before \ufffd after"],
  ])("reads on when an earlier message %s", async (_, said, read) => {
    const c = await company(), before = randomUUID(), after = randomUUID();
    await writeFile(join(root, "says"), JSON.stringify([before, said, after]));
    const first = await c.firstTurn();
    await c.comment("Check the second span.");
    const next = await c.ended(c.issueId, 2), { reads } = await records(next.id);
    expect((await c.runs(c.issueId)).map(run => [run.id, run.status])).toEqual([[first.id, "succeeded"], [next.id, "succeeded"]]);
    const pages = reads.map(row => row.result as { entries: { text: string }[] });
    expect(pages.flatMap(page => page.entries.map(entry => entry.text)).slice(1)).toEqual([before, read, after, "Span inspected."]);
  }, CASE_MS);

  it("counts the whole answer, not only its messages, when a page is nearly full", async () => {
    const entry = (text: string) => Buffer.byteLength(JSON.stringify({ role: "assistant", text }));
    // Two messages that fit together by three bytes, and not with what the answer puts around them.
    // Letters of two, three and four bytes: the limit counts bytes, not characters.
    const text = () => {
      const start = randomUUID() + " Brücke, 橋, 🌉.".repeat(600);
      return start + "a".repeat(15_998 - entry(start));
    };
    const c = await company(), says = [randomUUID(), text(), text()];
    expect(entry(says[1]!) + entry(says[2]!) + 1).toBe(31_997);
    await writeFile(join(root, "says"), JSON.stringify(says));
    await c.firstTurn();
    await c.comment("Check the second span.");
    const { reads } = await records((await c.ended(c.issueId, 2)).id);
    const pages = reads.map(row => row.result as { entries: { text: string }[]; nextOffset: number | null });
    for (const page of pages) expect(Buffer.byteLength(JSON.stringify(page))).toBeLessThanOrEqual(32_000);
    expect(pages.map(page => page.nextOffset)).toEqual([2, 3, null]);
    expect(pages.flatMap(page => page.entries.map(entry => entry.text)).slice(1)).toEqual([...says, "Span inspected."]);
  }, CASE_MS);

  it.each([
    ["damage", "verify_failed", "the backup failed verification"],
    ["away", "storage_unavailable", "storage is unavailable or the read timed out"],
    ["refuse", "no_backup", "there is no sealed backup"],
  ] as const)("a store fault returns only the fixed refusal: %s", async (mode, code, storageReason) => {
    const c = await company();
    if (mode === "refuse") fault = mode;
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    const sealed = (await c.backups(first.id)).filter(row => row.status === "current");
    expect(sealed).toHaveLength(mode === "refuse" ? 0 : 1);
    await c.reset();
    targetObject = sealed[0]?.id;
    fault = mode === "refuse" ? undefined : mode;
    await c.comment("Check the second span.");
    const current = await c.ended(c.issueId, 2), after = await records(current.id);
    expect(faultCount).toBeGreaterThan(0);
    expect(after.opens.map(row => row.offered)).toEqual([true]);
    const message = "Your previous session exists but cannot be opened because " + storageReason + ".";
    expectHandoff(after.inputs[0]!.raw!, [first.id], mode === "refuse" ? message : instruction);
    expect(handoffOf(after.inputs[0]!.text!).includes(unsavedReason)).toBe(mode === "refuse");
    expect(after.reads.map(row => row.result)).toEqual([{ outcome: "failed", code, message }]);
    expect(await c.audits(current.id)).toHaveLength(0);
  }, CASE_MS);

  /** Runs this in a process with the server's own settings, database, store and key, and gives back what it returns. */
  async function inServer<T>(body: string, input: object): Promise<T> {
    const program = join(root, "in-server-" + randomUUID() + ".mts"), at = (path: string) => JSON.stringify(join(serverRoot, path));
    await writeFile(program, `import { createDb } from ${at("../packages/db/src/index.ts")};
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from ${at("src/services/run-secret-redaction.ts")};
const input = JSON.parse(process.argv[2]!), db = createDb(process.env.DATABASE_URL!);
const result = await (async () => { ${body} })();
process.stdout.write("\\nRESULT " + JSON.stringify(result) + "\\n", () => process.exit(0));
`);
    // Not a blocking call: the object store is served by this process.
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), program, JSON.stringify(input)],
      { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env: { ...env, PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(root, "master.key") } });
    const said = { stdout: "", stderr: "" };
    for (const name of ["stdout", "stderr"] as const) child[name]!.setEncoding("utf8").on("data", (text: string) => { said[name] += text; });
    await new Promise<void>(resolve => { child.once("close", () => resolve()).once("error", () => resolve()); });
    const line = said.stdout.split("\n").find(line => line.startsWith("RESULT "));
    expect(line, said.stderr.slice(-2000)).toBeTruthy();
    return JSON.parse(line!.slice("RESULT ".length)) as T;
  }

  // A connection can answer the name of one provider's model with another provider's. The provider reports for each run which one it was, or nothing.
  const models = [
    ["another provider's model answered the earlier turn", "gpt-sample", "claude-sample", null, "not_yours"],
    ["a model whose name does not say its provider answered the earlier turn", "gpt-sample", "sample-dated", null, "not_yours"],
    ["another provider's model answers the turn that asks", "gpt-sample", "gpt-sample-dated", "claude-sample", "not_yours"],
    ["only the turn that asks names a model, and it is another provider's", "gpt-sample", null, "claude-sample", "not_yours"],
    ["the same for a Claude name", "claude-sample", null, "gpt-sample", "not_yours"],
    ["models of the same provider answered both", "gpt-sample", "gpt-sample-dated", "gpt-sample-dated", "no_backup"],
    ["a Claude model answered a Gemini name", "gemini-sample", "claude-sample", null, "not_yours"],
    ["a DeepSeek model answered a Gemini name", "gemini-sample", "deepseek-sample", null, "not_yours"],
    ["a Claude model answers a Gemini name in the turn that asks", "gemini-sample", null, "claude-sample", "not_yours"],
    ["the model of a Gemini name answered under its dated name", "gemini-sample", "gemini-sample-dated", "gemini-sample-dated", "no_backup"],
    ["a name that any provider's model can answer goes on after the asked one", "claude", "claude-fable-5-dd-sample", null, "not_yours"],
  ] as const;
  // A mismatched earlier answer already prevents the ordinary offer. A mismatch on this turn
  // can only be known after the open, so the ordinary offer itself exercises the reader there.
  const modelCases = models.flatMap(([name, asked, earlier, asking, code]) =>
    histories.filter(history => history === "normal" || asking === null)
      .map(history => ({ name, asked, earlier, asking, code, history })));
  it.each(modelCases)("counts the previous session only for the provider asked: $name ($history history)", async ({
    history, asked, earlier, asking, code,
  }) => {
    const c = await company(), model = "gateway/" + asked;
    // As in the settings case, the same environment value must reach both new processes.
    const marker = randomUUID();
    const secret = await api("POST", "/companies/" + c.companyId + "/secrets", { name: "Settings marker", key: "DEPLOY_TOKEN", value: marker });
    await api("PATCH", "/agents/" + c.agentId, { adapterConfig: { ...c.native("pi_rpc").adapterConfig, model,
      env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: secret.id, version: "latest" } } } });
    await writeFile(join(root, "expected-setting"), marker);
    const check = async (run: Run, answer: string | null) => {
      expect(run.runtimeMode).toBe("native");
      expect(run.runnerProfileJson?.nativeExecutionInput).toMatchObject({ provider: { model: "paperclip/" + model } });
      expect(responseModel(run)).toBe(answer);
      expect((await records(run.id)).opens).toMatchObject([{ method: "thread/start", settingMatches: true }]);
    };
    // Keep the no-backup control: refuse the store's PUT rather than replacing the session backend.
    if (code === "no_backup") fault = "refuse";
    if (earlier) await writeFile(join(root, "answering"), JSON.stringify(earlier));
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    await check(first, earlier);
    if (code === "no_backup") expect(faultCount).toBeGreaterThan(0);
    expect((await c.backups(first.id)).filter(row => row.status === "current")).toHaveLength(code === "no_backup" ? 0 : 1);
    fault = undefined;
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the second span."), asking);
    const next = await c.ended(c.issueId, 2);
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    await check(next, asking);
    if (asking === null) return verifyDenied(c, next, [first], history);
    const input = (await records(next.id)).inputs[0]!.raw!;
    expect(input).not.toContain(refusal);
    expectHandoff(input, [first.id], code === "no_backup" ? noBackup.message : instruction);
    await verifyRead(c, next, code === "not_yours" ? notYours : noBackup);
  }, CASE_MS);

  it.each(withHistories([
    ["another provider on another login", "example/claude-sample", true],
    ["Gemini on another login, where both connections say the same provider", "example/gemini-sample", true],
    ["DeepSeek behind the same login", "example/deepseek-sample", false],
    ["another login of the same provider", undefined, true],
  ]))("no read after a move to $name ($history history)", async ({ history, row: [, model, another] }) => {
    const c = await company();
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    await c.move({ model, ...(another ? { connection: await c.connect("other-account") } : {}) });
    if (!another) await c.reset(); // Behind one login a change of the model alone goes on in the conversation.
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 2);
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    // The person reads that a new session began, and why. The agent reads no reason, only the one sentence.
    const said = await db.select().from(issueComments).where(and(eq(issueComments.issueId, c.issueId), eq(issueComments.authorType, "system")));
    expect(said.map(row => row.body)).toEqual(["New session · Earlier messages are still available."]);
    if (another) expect(JSON.stringify(said[0]!.metadata)).toContain("the AI account's credential changed");
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  it.each(withHistories([
    ["auto", "example/auto", "example/auto"],
    ["auto with a level", "example/auto(high)", "example/auto(high)"],
    ["such a name for both runs", "example/claude-fable-5-dd-sample", "example/claude-fable-5-dd-sample"],
    ["such a name after a Claude model", "example/claude-sample", "example/claude-fable-5-dd-sample"],
  ]))("no read where another provider's model can answer the name: $name ($history history)", async ({ history, row: [, before, after] }) => {
    const c = await company();
    await c.move({ model: before });
    const first = await c.firstTurn();
    await c.move({ model: after });
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 2);
    // Both runs name the model that they asked for, and one login.
    const named = [first, next].map(run => [run.runnerProfileJson, run.contextSnapshot] as Record<string, any>[]);
    expect(named.map(([profile]) => profile!.nativeExecutionInput.provider.model)).toEqual(["paperclip/" + before, "paperclip/" + after]);
    expect(named[1]![1]!.aiConnection.sessionIdentity).toBe(named[0]![1]!.aiConnection.sessionIdentity);
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  it.each(histories)("no read after a failed turn and a move to another provider (%s history)", async history => {
    const c = await company();
    await writeFile(join(root, "refuses"), "");
    await c.comment("Check the first span.");
    await waitForCondition("the refused run", async () => (await c.runs(c.issueId))[0]?.status === "failed", STEP_MS);
    await rm(join(root, "refuses"));
    const refused = (await c.runs(c.issueId))[0]!;
    await c.move({ model: "example/claude-sample", connection: await c.connect("other-account") });
    await askInTurn(c, history, () => c.comment("Check the second span."));
    await waitForCondition("the run on the other provider", async () => {
      const run = (await c.runs(c.issueId)).at(-1)!;
      return run.id !== refused.id && run.status === "succeeded";
    }, STEP_MS);
    const runs = await c.runs(c.issueId), next = await c.ended(c.issueId, runs.length);
    await verifyDenied(c, next, runs.slice(0, -1), history);
  }, CASE_MS);

  /** The agent's page keeps a connection that an update does not name. So the case takes it off the row, as it also made the row. */
  const withoutConnection = (c: Company) => db.update(agents).set({ runtimeConfig: sql`${agents.runtimeConfig} - 'aiConnection'` }).where(eq(agents.id, c.agentId));

  it.each(histories)("an agent without an AI connection names no account on its runs, so nothing is read (%s history)", async history => {
    const c = await company();
    await withoutConnection(c);
    const first = await c.firstTurn();
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 2);
    for (const run of [first, next]) expect(run.contextSnapshot).not.toHaveProperty("aiConnection");
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  // The server's own next try starts with a copy of the record of the try before it. That one's account must not pass for its own.
  it("a run without an AI connection does not keep the account that its copied record names, so nothing is read", async () => {
    const c = await company(), first = await c.firstTurn(), away = join(root, "boxes", "away");
    await writeFile(away, "");
    await c.comment("Check the second span.");
    await waitForCondition("the server's own next try", async () => (await c.runs(c.issueId))[2]?.status === "scheduled_retry", STEP_MS);
    const [, fell, retry] = await c.runs(c.issueId);
    expect(retry!.retryOfRunId).toBe(fell!.id);
    expect(retry!.contextSnapshot?.aiConnection, "the copy names the account of the run before").toEqual(first.contextSnapshot?.aiConnection);
    await withoutConnection(c);
    await rm(away);
    await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date() }).where(eq(heartbeatRuns.id, retry!.id)); // It would wait for a minute.
    const next = await c.ended(c.issueId, 3);
    expect(next.id).toBe(retry!.id);
    expect(next.contextSnapshot).not.toHaveProperty("aiConnection");
    await verifyRefused(c, next, [first]);
  }, CASE_MS);

  it("another model of the same provider on the same login still reads the earlier session", async () => {
    const c = await company(), first = await c.firstTurn();
    await c.move({ model: "example/gpt-other" });
    await writeFile(join(root, "whole-page"), "true");
    await c.comment("Check the second span.");
    const next = await c.ended(c.issueId, 2);
    expect(next.runnerProfileJson?.previousSessionRead).toMatchObject({ runId: next.id });
    await verifyPages(c, first.id, next.id, [first.id], { whole: true });
  }, CASE_MS);

  /** `waits`: the turn ends and leaves the card open. */
  type Card = { name: string; args: Record<string, unknown>; waits?: true };
  type Answer = (c: Company, id: string, person: Person) => Promise<unknown>;
  const span = { id: "span", prompt: "Which span comes next?", selectionMode: "single", required: true, options: [{ id: "north", label: "North" }, { id: "south", label: "South" }] };
  const asks = (interactionKind: string, payload: object): Card => ({ name: "request_human_input", waits: true, args: { interactionKind, title: "The next span",
    prompt: "Which span comes next?", continuationPolicy: "wake_assignee", idempotencyKey: "next-span", payload } });
  const question = asks("questions", { questions: [span] });
  const act = (action: string, body: object = {}): Answer => (c, id, person) => api("POST", "/issues/" + c.issueId + "/interactions/" + id + "/" + action, body, person);
  const north = act("respond", { answers: [{ questionId: "span", optionIds: ["north"] }] });
  const cardOf = async (c: Company) => (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, c.issueId)))[0];
  /** The first person's turn raises a card. */
  async function turnWithCard(c: Company, card: Card) {
    await writeFile(join(root, "raises"), JSON.stringify(card));
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1), raised = await cardOf(c);
    expect(raised, JSON.stringify((await records(first.id)).raised)).toMatchObject({ status: "pending", sourceRunId: first.id });
    return { first, card: raised!.id };
  }

  it.each(withHistories<[string, (c: Company) => Card, Answer]>([
    ["a question, answered", () => question, north],
    ["a question, withdrawn", () => question, act("withdraw", { reason: "No longer needed." })],
    ["a confirmation, accepted", () => asks("confirmation", {}), act("accept")],
    ["a confirmation, rejected", () => asks("confirmation", {}), act("reject", { reason: "Not yet." })],
    ["a list with boxes to tick", () => asks("checkbox", { options: span.options }), act("accept", { selectedOptionIds: ["north"] })],
    ["suggested tasks", () => asks("suggest_tasks", { tasks: [{ clientKey: "north", title: "Inspect the north span" }] }), act("accept")],
    ["one of two verdicts", () => asks("item_verdicts", { items: span.options }), act("verdicts", { verdicts: [{ id: "north", verdict: "approve" }] })],
    ["a decision", c => ({ name: "call_api", waits: true, args: { operationId: "POST /api/issues/{id}/interactions", pathParams: { id: c.issueId }, body: { kind: "request_decision_view",
      title: "The next span", continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Which span comes next?", html: "<p>North or south</p>" } } } }),
      act("decision", { value: { span: "north" }, summary: "North" })],
    ["a connection, withdrawn", () => ({ name: "connection_request", waits: true, args: { service: "notion" } }), act("withdraw", { reason: "No longer needed." })],
  ]))("no read in the turn that another person's answer to a card starts: $name ($history history)", async ({ history, row: [, card, answer] }) => {
    await api("PATCH", "/instance/settings/experimental", { enableInteractiveDecisionViews: true });
    const c = await company(), { first, card: id } = await turnWithCard(c, card(c));
    await c.reset();
    await askInTurn(c, history, () => answer(c, id, secondUser));
    const next = await c.ended(c.issueId, 2);
    expect(next.responsibleUserId, "the turn works for the person whose turn raised the card").toBe(firstUser.id);
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  it.each(histories)("no read in the turn that another person's dismissal of a question starts (%s history)", async history => {
    const c = await company(), { first, card } = await turnWithCard(c, question);
    // A turn that says nothing about the open question, and ends on its last words alone, leaves the task waiting for that question.
    await writeFile(join(root, "raises"), JSON.stringify({ waits: "without a report" }));
    await c.comment("Go on with the second span.");
    const second = await c.ended(c.issueId, 2);
    await c.reset();
    await askInTurn(c, history, () => act("dismiss")(c, card, secondUser));
    const next = await c.ended(c.issueId, 3);
    expect(next.responsibleUserId).toBe(firstUser.id);
    await verifyDenied(c, next, [first, second], history);
  }, CASE_MS);

  it.each(histories)("a conversation that went on with another person's answer to a card is not the first person's alone (%s history)", async history => {
    const c = await company(), { first, card } = await turnWithCard(c, question);
    await north(c, card, secondUser);
    const answered = await c.ended(c.issueId, 2);
    expect(answered.responsibleUserId).toBe(firstUser.id);
    expect(answered.nativeSessionId).toBe(first.nativeSessionId);
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the third span."));
    const next = await c.ended(c.issueId, 3);
    await verifyDenied(c, next, [first, answered], history);
    await c.reset();
    await c.comment("Check the fourth span.", secondUser);
    await verifyRefused(c, await c.ended(c.issueId, 4), [first, answered, next]);
  }, CASE_MS);

  // A question's answer starts once more by itself and is then kept for the person who gave it. A confirmed card has the one start. After
  // that the next turn on the task is the first that can know of the answer, whoever it works for.
  it.each(withHistories<[string, Card, Answer, number]>([
    ["a question", question, north, 2],
    ["a confirmation", asks("confirmation", {}), act("accept"), 1],
  ]))("another person's answer whose own start failed takes part in the turn after it: $name ($history history)", async ({ history, row: [, raised, answer, starts] }) => {
    const c = await company(), { first, card } = await turnWithCard(c, raised), full = join(root, "boxes", "full");
    await c.reset();
    await writeFile(full, "");
    await answer(c, card, secondUser);
    await waitForCondition("the failed starts", async () => (await c.runs(c.issueId)).filter(run => run.status === "failed").length === starts, STEP_MS);
    await rm(full);
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const fell = (await c.runs(c.issueId)).slice(1, 1 + starts), next = await c.ended(c.issueId, 2 + starts);
    for (const run of fell) expect(run.contextSnapshot).toMatchObject({ interactionId: card });
    // Nothing on the turn's own record names the card, neither what started it nor the answers that it was told to act on.
    expect(next.contextSnapshot).not.toHaveProperty("interactionId");
    expect(next.runnerProfileJson?.nativeExecutionInput).toMatchObject({ interactionResponses: [] });
    expect(next.responsibleUserId).toBe(firstUser.id);
    await verifyDenied(c, next, [first], history);
    // The same counts for that turn once it is the earlier one. The turn after it is the first person's alone again.
    await c.reset();
    await c.comment("CHOOSE-MARKERS for the third span.");
    const third = await c.ended(c.issueId, 3 + starts);
    await verifyRefused(c, third, [first, next]);
    await c.reset();
    await c.comment("Check the fourth span.");
    await verifyPages(c, third.id, (await c.ended(c.issueId, 4 + starts)).id);
  }, 2 * CASE_MS);

  /** What a run may see of the first turn: nothing if another person had a part in it, and all of it if nobody had. */
  async function verifySeen(c: Company, next: Run, earlier: Run[], history?: History) {
    expect(next.responsibleUserId, "the turn works for the first person").toBe(firstUser.id);
    const { opens, reads } = await records(next.id), { markers } = await records(earlier[0]!.id);
    if (!history) {
      expect(next.runnerProfileJson?.previousSessionRead).toMatchObject({ runId: next.id });
      const audit = await c.audits(next.id);
      expect(audit).toHaveLength(reads.length);
      for (const row of audit) expect(row).toMatchObject({ actorId: c.agentId, entityId: earlier.at(-1)!.id, details: { rawPayloadRevealed: false } });
      expect(opens.map(open => open.offered)).toEqual([true]);
      return expect(reads[0]!.result).toMatchObject({ entries: [{ role: "user" }, { role: "assistant", text: markers!.first }] });
    }
    await verifyDenied(c, next, earlier, history);
  }
  /** The second turn is stopped before it opens anything, so only the first one can hold what came in between. */
  async function stopSecondTurn(c: Company, acquire: Awaited<ReturnType<typeof gate>>) {
    await acquire.reached;
    const second = (await c.runs(c.issueId))[1]!;
    await api("POST", "/heartbeat-runs/" + second.id + "/cancel", {});
    await acquire.remove();
    await waitForCondition("the stop to settle", async () => (await c.runs(c.issueId))[1]?.status === "cancelled", STEP_MS);
    expect((await records(second.id)).processes).toHaveLength(0);
  }
  /** Who asked for the wakes that went into this run. */
  const askedBy = async (run: Run) => [...new Set((await db.select({ id: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.requestedByActorType, "user")))).map(row => row.id))];
  const each: [string, () => Person, History | undefined][] = [
    ["another person", () => secondUser, "normal"],
    ["another person (unread history)", () => secondUser, "unread"],
    ["the first person herself", () => firstUser, undefined],
  ];

  it.each(each)("an approval that the first turn asked for, given by %s", async (_, who, history) => {
    const c = await company();
    await writeFile(join(root, "raises"), JSON.stringify({ name: "call_api", waits: true, args: { operationId: "POST /api/companies/{companyId}/approvals", pathParams: { companyId: c.companyId },
      body: { type: "request_board_approval", payload: { title: "The north span", summary: "Inspect the north span next." }, issueIds: [c.issueId] } } } satisfies Card));
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    const [approval] = await db.select().from(approvals).where(eq(approvals.companyId, c.companyId));
    expect(approval, JSON.stringify((await records(first.id)).raised)).toMatchObject({ status: "pending", requestedByAgentId: c.agentId });
    await c.reset();
    await askInTurn(c, history, () => api("POST", "/approvals/" + approval!.id + "/approve", { decisionNote: "North, please." }, who()));
    const next = await c.ended(c.issueId, 2);
    expect(next.contextSnapshot).toMatchObject({ approvalId: approval!.id });
    expect(await askedBy(next)).toEqual([who().id]);
    await verifySeen(c, next, [first], history);
  }, CASE_MS);

  it.each(each)("an approval that goes into a turn which another one had asked for already, given by %s", async (_, who, history) => {
    const c = await company(), turn = await gate("review"), ending = await gate("ending");
    await writeFile(join(root, "raises"), JSON.stringify({ waits: true }));
    await c.comment("CHOOSE-MARKERS for the first span.");
    await turn.reached;
    const ids = [randomUUID(), randomUUID()];
    for (const id of ids) {
      await db.insert(approvals).values({ id, companyId: c.companyId, type: "request_board_approval", requestedByAgentId: c.agentId, payload: { title: "The next span", summary: "Inspect it next." } });
      await db.insert(issueApprovals).values({ companyId: c.companyId, issueId: c.issueId, approvalId: id, linkedByAgentId: c.agentId });
    }
    await turn.remove();
    await ending.reached;
    // The turn is still at work, so the first approval waits for the next one, and the second goes in with it.
    await api("POST", "/approvals/" + ids[0] + "/approve", {}, firstUser);
    await api("POST", "/approvals/" + ids[1] + "/approve", { decisionNote: "South, please." }, who());
    await ending.remove();
    const first = await c.ended(c.issueId, 1), next = await c.ended(c.issueId, 2);
    expect(await askedBy(next), "only the first approval asked for the turn").toEqual([firstUser.id]);
    expect(next.contextSnapshot).toMatchObject({ approvalId: ids[1] });
    expect(next.nativeSessionId).toBe(first.nativeSessionId);
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the third span."));
    await verifySeen(c, await c.ended(c.issueId, 3), [first, next], history);
  }, CASE_MS);

  it.each(each)("a decision that stands alone, made by %s", async (_, who, history) => {
    const c = await company();
    await writeFile(join(root, "raises"), JSON.stringify({ name: "call_api", args: { operationId: "POST /api/companies/{companyId}/decisions", pathParams: { companyId: c.companyId },
      body: { title: "The next span", body: "Which span comes next?", continuationPolicy: "wake_origin_agent", options: span.options.map(option => ({ ...option, effects: [] })) } } } satisfies Card));
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1), [decision] = await db.select().from(decisions).where(eq(decisions.companyId, c.companyId));
    expect(decision, JSON.stringify((await records(first.id)).raised)).toMatchObject({ status: "open", originRunId: first.id });
    await c.reset();
    await api("PATCH", "/issues/" + c.issueId, { status: "in_review" });
    await askInTurn(c, history, () => api("POST", "/decisions/" + decision!.id + "/decide", { optionId: "north" }, who()));
    const next = await c.ended(c.issueId, 2);
    expect(await askedBy(next), "the wake names nobody").toEqual([]);
    if (history !== "normal") return verifySeen(c, next, [first], history);
    // Not verifyRefused: the task's history brings back the call that made the decision, and its answer names the run that made it.
    const { inputs, opens } = await records(next.id);
    expect(next.responsibleUserId).toBe(firstUser.id);
    expect(opens.map(open => [open.method, open.offered])).toEqual([["thread/start", false]]);
    expect(inputs[0]!.raw!.split(refusal)).toHaveLength(2);
    expect(inputs[0]!.raw!.includes(tool)).toBe(false);
    expect(next.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    await verifyRead(c, next, null);
  }, CASE_MS);

  it.each(each)("a question mark on a remark in a document, set by %s", async (_, who, history) => {
    const c = await company(), text = "The bridge has three spans.", quote = "three spans", start = text.indexOf(quote), end = start + quote.length;
    await api("PUT", "/issues/" + c.issueId + "/documents/spans", { title: "Spans", format: "markdown", body: text });
    const first = await c.firstTurn();
    await api("PATCH", "/issues/" + c.issueId, { status: "in_review" }); // A closed task takes no question.
    const { latestRevisionId, latestRevisionNumber } = await api<{ latestRevisionId: string; latestRevisionNumber: number }>("GET", "/issues/" + c.issueId + "/documents/spans");
    const thread = await api<{ id: string; comments: { id: string }[] }>("POST", "/issues/" + c.issueId + "/documents/spans/annotations", {
      baseRevisionId: latestRevisionId, baseRevisionNumber: latestRevisionNumber, body: "Two of them are new.", selector: { quote: { exact: quote, prefix: text.slice(0, start), suffix: text.slice(end) },
        position: { normalizedStart: start, normalizedEnd: end, markdownStart: start, markdownEnd: end } } });
    await askInTurn(c, history, () => api("PUT", "/issues/" + c.issueId + "/documents/spans/annotations/" + thread.id + "/comments/" + thread.comments[0]!.id + "/reactions/question", undefined, who()));
    const next = await c.ended(c.issueId, 2);
    expect(next.contextSnapshot).toMatchObject({ annotationReactionUserId: who().id });
    expect(await askedBy(next)).toEqual([who().id]);
    await verifySeen(c, next, [first], history);
  }, CASE_MS);

  // Stricter than it has to be: whoever only moves the task on has said nothing that is in the turn.
  it.each(each)("a turn that %s only set going, without a word", async (_, who, history) => {
    const c = await company(), first = await c.firstTurn();
    await askInTurn(c, history, () => api("PATCH", "/issues/" + c.issueId, { status: "todo" }, who()));
    const next = await c.ended(c.issueId, 2);
    expect(await askedBy(next)).toEqual([who().id]);
    await verifySeen(c, next, [first], history);
  }, CASE_MS);

  it.each(each)("a turn that %s set going, and that the server had to start a second time", async (_, who, history) => {
    const c = await company(), first = await c.firstTurn(), away = join(root, "boxes", "away");
    await writeFile(away, "");
    await api("PATCH", "/issues/" + c.issueId, { status: "todo" }, who());
    await waitForCondition("the server's own next try", async () => (await c.runs(c.issueId))[2]?.status === "scheduled_retry", STEP_MS);
    const [, failed, retry] = await c.runs(c.issueId);
    expect(failed).toMatchObject({ status: "failed", errorCode: "environment_provider_unavailable" });
    expect(await askedBy(failed!)).toEqual([who().id]);
    await rm(away);
    await askInTurn(c, history, () => db.update(heartbeatRuns).set({ scheduledRetryAt: new Date() }).where(eq(heartbeatRuns.id, retry!.id))); // It would wait for a minute.
    const next = await c.ended(c.issueId, 3);
    expect(next).toMatchObject({ id: retry!.id, retryOfRunId: failed!.id });
    expect(await askedBy(next), "its own wake names nobody").toEqual([]);
    await verifySeen(c, next, [first], history);
  }, CASE_MS);

  /** A tool call that waits for a person's review. No app is connected here, so the case itself writes it. The server's own routes and jobs settle it. */
  async function toolReview(c: Company, run: Run, span: string, expiresAt: Date | null = null) {
    const [invocationId, actionRequestId, id] = [randomUUID(), randomUUID(), randomUUID()], canonicalArgumentsHash = createHash("sha256").update(span).digest("hex");
    await db.insert(toolInvocations).values({ id: invocationId, companyId: c.companyId, actorType: "agent", actorId: c.agentId, agentId: c.agentId, issueId: c.issueId, runId: run.id,
      toolName: "close_span", argumentsHash: canonicalArgumentsHash, approvalState: "pending", status: "pending" });
    await db.insert(issueThreadInteractions).values({ id, companyId: c.companyId, issueId: c.issueId, kind: "request_confirmation", createdByAgentId: c.agentId, sourceRunId: run.id, title: "Close the " + span + " span",
      requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only", payload: { version: 1, prompt: "Close the " + span + " span?", toolAction: { version: 1, actionRequestId, invocationId,
        toolName: "close_span", toolDisplayName: "Close span", connectionId: null, applicationId: null, appDisplayName: null, risk: "write", previewMarkdown: "Close the " + span + " span.",
        argumentsSummaryJson: "{}", argumentsHash: canonicalArgumentsHash, expiresAt: expiresAt?.toISOString() ?? null } } });
    await db.insert(toolActionRequests).values({ id: actionRequestId, companyId: c.companyId, invocationId, issueId: c.issueId, interactionId: id, canonicalArgumentsHash,
      canonicalArgumentsSummary: { summary: "{}" }, requestedByAgentId: c.agentId, expiresAt, updatedAt: new Date() });
    await db.insert(toolActionDeliveries).values({ actionRequestId, companyId: c.companyId, issueId: c.issueId, interactionId: id });
    return id;
  }

  it.each(each)("two tool calls whose reviews come back together, one of them decided by %s", async (_, who, history) => {
    const c = await company(), turn = await gate("review");
    await writeFile(join(root, "raises"), JSON.stringify({ waits: true }));
    await c.comment("CHOOSE-MARKERS for the first span.");
    await turn.reached;
    const [live] = await c.runs(c.issueId), cards: string[] = [];
    for (const span of ["north", "south"]) cards.push(await toolReview(c, live!, span));
    await turn.remove();
    const first = await c.ended(c.issueId, 1);
    // The server holds the first decision back until the second one is there.
    await act("reject")(c, cards[0]!, firstUser);
    await act("reject")(c, cards[1]!, who());
    const next = await c.ended(c.issueId, 2);
    expect(next.contextSnapshot).toMatchObject({ interactionId: cards[0], interactionIds: cards });
    expect(await askedBy(next), "only the first decision asked for the turn").toEqual([firstUser.id]);
    expect(next.nativeSessionId).toBe(first.nativeSessionId);
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the third span."));
    await verifySeen(c, await c.ended(c.issueId, 3), [first, next], history);
  }, CASE_MS);

  it("a review that expired without anybody's decision is nobody's part in the turn", async () => {
    const c = await company(), turn = await gate("review");
    await writeFile(join(root, "raises"), JSON.stringify({ waits: true }));
    await c.comment("CHOOSE-MARKERS for the first span.");
    await turn.reached;
    const [live] = await c.runs(c.issueId), expired = await toolReview(c, live!, "north", new Date()), decided = await toolReview(c, live!, "south");
    await turn.remove();
    const first = await c.ended(c.issueId, 1);
    await act("reject")(c, decided, firstUser); // The server looks at the deadlines whenever a review changes.
    const next = await c.ended(c.issueId, 2);
    expect((await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, expired)))[0]).toMatchObject({ status: "expired", resolvedByUserId: null });
    expect(next.contextSnapshot).toMatchObject({ interactionIds: [expired, decided] });
    expect(await askedBy(next), "a word that is no person").toEqual(["board"]);
    await c.reset();
    await c.comment("Check the third span.");
    await verifySeen(c, await c.ended(c.issueId, 3), [first, next]);
  }, CASE_MS);

  it.each(each)("a message that the provider did not take into the turn, written by %s", async (_, who, history) => {
    const c = await company(), turn = await gate("review");
    await writeFile(join(root, "unwilling"), "");
    await c.comment("CHOOSE-MARKERS for the first span.");
    await turn.reached;
    const live = (await c.runs(c.issueId))[0]!;
    await c.comment("Here is the inspection sheet.", who());
    const places = () => db.select({ person: runIdentityContexts.responsibleUserId, status: runIdentityContexts.status }).from(runIdentityContexts)
      .where(and(eq(runIdentityContexts.runId, live.id), eq(runIdentityContexts.cause, "steering")));
    await waitForCondition("the refused message", async () => (await places())[0]?.status === "rejected", STEP_MS);
    const acquire = await gate("acquire");
    await turn.remove();
    const first = await c.ended(c.issueId, 1);
    expect(await places()).toEqual([{ person: who().id, status: "rejected" }]);
    await stopSecondTurn(c, acquire); // The message comes again in a turn of its own.
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the second span."));
    await verifySeen(c, await c.ended(c.issueId, 3), [first], history);
  }, CASE_MS);

  it.each(each)("a question of the turn itself, dismissed by %s before the turn has ended", async (_, who, history) => {
    const c = await company(), ending = await gate("ending");
    await writeFile(join(root, "raises"), JSON.stringify(question));
    await c.comment("CHOOSE-MARKERS for the first span.");
    await ending.reached;
    await act("dismiss")(c, (await cardOf(c))!.id, who());
    await ending.remove();
    const first = await c.ended(c.issueId, 1);
    expect(await cardOf(c)).toMatchObject({ dismissedByUserId: who().id, resolvedAt: null });
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the second span."));
    await verifySeen(c, await c.ended(c.issueId, 2), [first], history);
  }, CASE_MS);

  it.each(each)("one verdict of two on a list of the turn itself, given by %s before the turn has ended", async (_, who, history) => {
    const c = await company(), ending = await gate("ending");
    await writeFile(join(root, "raises"), JSON.stringify(asks("item_verdicts", { items: span.options })));
    await c.comment("CHOOSE-MARKERS for the first span.");
    await ending.reached;
    await act("verdicts", { verdicts: [{ id: "north", verdict: "approve" }] })(c, (await cardOf(c))!.id, who());
    const acquire = await gate("acquire");
    await ending.remove();
    const first = await c.ended(c.issueId, 1);
    expect(await cardOf(c)).toMatchObject({ status: "pending", resolvedByUserId: null, resolvedAt: null });
    await stopSecondTurn(c, acquire); // The verdict also asks for a turn of its own.
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the second span."));
    await verifySeen(c, await c.ended(c.issueId, 3), [first], history);
  }, CASE_MS);

  it("a person's own answer to a card reads the earlier session", async () => {
    const c = await company(), { first, card } = await turnWithCard(c, question);
    await c.reset();
    await north(c, card, firstUser);
    await verifyPages(c, first.id, (await c.ended(c.issueId, 2)).id);
  }, CASE_MS);

  it.each(histories)("another person's answer that the turn itself waited for takes part in that turn (%s history)", async history => {
    const c = await company();
    await writeFile(join(root, "raises"), JSON.stringify({ name: "question-in-turn", args: { questions: [{ id: "span", header: "Span", question: "Which span comes next?",
      options: span.options.map(({ label }) => ({ label, description: label })) }] } } satisfies Card));
    await c.comment("CHOOSE-MARKERS for the first span.");
    await waitForCondition("the question", async () => (await cardOf(c))?.status === "pending", STEP_MS);
    const asked = (await cardOf(c))!, [{ id: questionId, options }] = (asked.payload as unknown as { questions: [{ id: string; options: { id: string }[] }] }).questions;
    await act("respond", { answers: [{ questionId, optionIds: [options[0]!.id] }] })(c, asked.id, secondUser);
    const first = await c.ended(c.issueId, 1);
    expect(JSON.stringify((await records(first.id)).raised)).toContain("North");
    expect(first.responsibleUserId).toBe(firstUser.id);
    await c.reset();
    await askInTurn(c, history, () => c.comment("Check the second span."));
    const next = await c.ended(c.issueId, 2);
    await verifyDenied(c, next, [first], history);
  }, CASE_MS);

  it("a check that breaks off says nothing about a session, and the next call reads it", async () => {
    const c = await company(), first = await c.firstTurn(), ask = await gate("ask-0");
    await c.comment("Check the second span.");
    await ask.reached;
    const lock = await holdBackups();
    try {
      await ask.remove();
      await lock.waiting();
      // The database ends the reader's query, as it does when it is overloaded or shuts down.
      await db.execute(sql`select pg_cancel_backend(pid) from pg_locks where not granted
        and relation = 'native_harness_backups'::regclass and mode = 'AccessShareLock'`);
    } finally { await lock.release(); }
    await verifyPages(c, first.id, (await c.ended(c.issueId, 2)).id, [first.id], { refused: [{ outcome: "failed", code: "read_unavailable",
      message: "The server cannot check this now; call this tool again in a minute." }] });
  }, CASE_MS);

  it("gives nothing out when another person joins the turn while a read is at work", async () => {
    const c = await company(), first = await c.firstTurn(), ask = await gate("ask-0");
    await c.comment("Check the second span.");
    await ask.reached;
    const live = (await c.runs(c.issueId)).at(-1)!, lock = await holdBackups();
    try {
      await ask.remove();
      await lock.waiting(); // The read has passed its first check.
      await c.comment("Here is the inspection sheet.", secondUser);
      await waitForCondition("the second person's accepted steer", async () =>
        (await c.runs(c.issueId)).find(row => row.id === live.id)?.responsibleUserId === secondUser.id, STEP_MS);
    } finally { await lock.release(); }
    const finished = await c.ended(c.issueId, 2), { reads, opens } = await records(finished.id), { markers } = await records(first.id);
    expect(finished.id).toBe(live.id);
    expect(reads.map(row => row.result)).toEqual([notYours]);
    expect((await conversation(opens[0]!.threadId!)).includes(markers!.first!)).toBe(false);
    expect(await c.audits(finished.id)).toHaveLength(0);
  }, CASE_MS);

  it("gives the same answer when there is no previous session as for somebody else's", async () => {
    const c = await company(), first = await c.firstTurn(), ask = await gate("ask-0"), got = await gate("got-0");
    await c.comment("Check the second span.");
    await ask.reached;
    // A person's start-over waits until the run has ended. So the case itself moves the task on to its next conversation, for this one read.
    const count = (by: number) => db.update(issues).set({ conversationSessionGeneration: sql`${issues.conversationSessionGeneration} + ${by}` }).where(eq(issues.id, c.issueId));
    await count(1);
    try {
      await ask.remove();
      await got.reached;
    } finally { await count(-1); }
    await got.remove();
    const next = await c.ended(c.issueId, 2), { reads, inputs } = await records(next.id);
    expect(reads.map(row => row.result)).toEqual([{ outcome: "failed", code: "not_yours", message: refusal }]);
    expect(await c.audits(next.id)).toHaveLength(0);
    expectHandoff(inputs[0]!.raw!, [first.id]);
  }, CASE_MS);

  it("reads a sealed session that the server has opened once by itself", async () => {
    versioned = true;
    const c = await company(), first = await c.firstTurn();
    await waitForCondition("the server opens the copy", async () => !!(await c.backups(first.id))[0]?.reference.fullRead, STEP_MS);
    await c.comment("Check the second span.");
    await verifyPages(c, first.id, (await c.ended(c.issueId, 2)).id);
  }, CASE_MS);

  it("reads a sealed session that the server has tried in vain to open, a day after the save", async () => {
    versioned = true;
    // The store gives out no copy, so the look before the sandbox goes leaves no note either.
    targetObject = "/native-harness-backups/";
    fault = "away";
    const c = await company(), first = await c.firstTurn();
    const reference = async () => (await c.backups(first.id))[0]!.reference;
    expect(await reference()).not.toHaveProperty("readTry");
    // A day goes by for this copy. A server that starts asks which ones are due, and notes each try before it opens one.
    await db.update(nativeHarnessBackups).set({ createdAt: sql`${nativeHarnessBackups.createdAt} - interval '25 hours'` })
      .where(eq(nativeHarnessBackups.runId, first.id));
    await kill();
    await start();
    await waitForCondition("the server tries to open the copy", async () => "readTry" in await reference(), STEP_MS);
    expect(await reference()).not.toHaveProperty("fullRead");
    fault = undefined;
    await c.comment("Check the second span.");
    await verifyPages(c, first.id, (await c.ended(c.issueId, 2)).id);
    expect(await reference()).toHaveProperty("readTry");
  }, 2 * CASE_MS);

  const anyReason = "Why this conversation is new";
  const unsavedReason = anyReason + ": the last turn of the one before could not be saved.";
  function handoffOf(text: string) {
    const end = text.indexOf("## Paperclip Wake Payload");
    expect(end).toBeGreaterThan(0);
    return text.slice(0, end);
  }
  async function unsavedTurn(c: Company) {
    fault = "refuse";
    await c.comment("CHOOSE-MARKERS for the first span.");
    const run = await c.ended(c.issueId, 1);
    fault = undefined;
    expect(faultCount).toBeGreaterThan(0);
    expect((await c.backups(run.id)).filter(row => row.status === "current")).toHaveLength(0);
    return run;
  }

  it("a turn that could not be saved is no reason for another person's agent", async () => {
    const c = await company(), first = await unsavedTurn(c);
    await c.reset();
    await c.comment("Check the second span.", secondUser);
    const next = await c.ended(c.issueId, 2), text = (await records(next.id)).inputs[0]!.text!;
    expect(next.responsibleUserId).toBe(secondUser.id);
    const handoff = handoffOf(text);
    console.info("unsaved, another person", { next: next.id, why: handoff.includes(anyReason), sentence: handoff.includes(refusal) });
    expect(handoff.includes(anyReason)).toBe(false);
    await verifyRefused(c, next, [first]);
  }, CASE_MS);

  /** The reason that the person reads on the page, beside the line that a new session began. */
  const reasonOnPage = async (c: Company, run: Run) => {
    const lines = await db.select().from(issueComments).where(and(eq(issueComments.issueId, c.issueId), eq(issueComments.authorType, "system")));
    const line = lines.find(comment => (comment.metadata as { sourceRunId?: string } | null)?.sourceRunId === run.id);
    return (line?.metadata as { sections?: { rows: { label?: string; value?: string }[] }[] } | null | undefined)?.sections?.flatMap(section => section.rows).find(row => row.label === "Reason")?.value ?? null;
  };

  it("a turn that could not be saved is no reason for an agent without an AI connection, and the person reads why", async () => {
    const c = await company();
    await withoutConnection(c);
    const first = await unsavedTurn(c);
    await c.comment("Check the second span.");
    const next = await c.ended(c.issueId, 2);
    expect(await reasonOnPage(c, next)).toBe("your last turn could not be saved, so this answer comes in a new conversation");
    await verifyRefused(c, next, [first]);
  }, CASE_MS);

  // A start that fell before its turn keeps the saved conversation for the next try. When the provider can't open it then, that try ends too,
  // and the person's next message is answered in a new conversation.
  it.each([["an agent that may read the earlier session", true], ["an agent without an AI connection", false]] as const)("the saved conversation can't be opened any more: %s", async (_, connected) => {
    const c = await company(), away = join(root, "boxes", "away");
    if (!connected) await withoutConnection(c);
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1), { markers } = await records(first.id);
    await writeFile(away, "");
    await c.comment("Check the second span.");
    await waitForCondition("the server's own next try", async () => (await c.runs(c.issueId))[2]?.status === "scheduled_retry", STEP_MS);
    await writeFile(join(root, "forgets"), "");
    await rm(away);
    await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date() }).where(eq(heartbeatRuns.id, (await c.runs(c.issueId))[2]!.id)); // It would wait for a minute.
    await waitForCondition("the try that can't open it", async () => {
      // The server looks at such a run again by itself. It would wait longer each time.
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(and(eq(nativeRunFinalizations.companyId, c.companyId), eq(nativeRunFinalizations.phase, "retryable_failure")));
      return (await c.runs(c.issueId))[2]!.status === "failed";
    }, STEP_MS);
    const tried = (await c.runs(c.issueId))[2]!;
    expect(tried.nativeSessionId, "it tried the saved one").toBe(first.nativeSessionId);
    expect((await records(tried.id)).opens.map(open => open.method)).toContain("thread/resume");
    await c.comment("Please go on.");
    const next = await c.ended(c.issueId, 4);
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await reasonOnPage(c, next)).toBe("the saved conversation could not be continued");
    if (!connected) return verifyRefused(c, next, [first, tried]);
    const { inputs, opens, reads } = await records(next.id);
    expect(opens.map(open => [open.method, open.offered])).toEqual([["thread/start", true]]);
    expect(handoffOf(inputs[0]!.text!)).toContain(anyReason + ": the saved one could not be continued.");
    expect(reads[0]!.result).toMatchObject({ entries: [{ role: "user" }, { role: "assistant", text: markers!.first }] });
  }, 2 * CASE_MS);

  /** The Runner stays for the next turn, so the next run of a new conversation waits until the last one is saved. The store refuses that
   * for as long as it waits. If the sandbox does not answer either, the run ends before it opens anything, and the server starts another
   * one by itself. If it answers that the Runner has ended, the same run goes on. Returns the run that opened the new conversation. */
  async function waitedInVain(c: Company, unsaved: Run, answers: boolean, ask: () => Promise<unknown>) {
    const silent = join(root, "boxes", "silent");
    if (!answers) await writeFile(silent, "");
    fault = "refuse";
    await ask();
    const states = async (run: Run) => (await c.events(run.id, "native.runner_connection")).map(event => event.payload?.state);
    let waited: Run | undefined;
    await waitForCondition("a run that waited", async () => {
      for (const run of await c.runs(c.issueId))
        if ((await states(run)).includes("saving_last_turn") && (answers ? (await records(run.id)).opens.length > 0 : run.status === "failed")) waited = run;
      return !!waited;
    }, STEP_MS);
    fault = undefined;
    await rm(silent, { force: true });
    expect(faultCount).toBeGreaterThan(1);
    const outcomes = (await c.events(waited!.id, "native.predecessor_wait_ended")).map(event => event.payload?.outcome);
    expect(outcomes).toEqual(answers ? [] : ["not_saved"]);
    if (!answers) expect((await records(waited!.id)).processes).toHaveLength(0);
    const at = (await c.runs(c.issueId)).findIndex(run => run.id === waited!.id) + 1;
    const next = await c.ended(c.issueId, answers ? at : at + 1), handoff = handoffOf((await records(next.id)).inputs[0]!.text!);
    console.info("after a wait in vain", { unsaved: unsaved.id, waited: waited!.id, next: next.id, sameRun: next.id === waited!.id,
      why: handoff.includes(anyReason), sentence: handoff.includes(refusal) });
    expect(next.id === waited!.id).toBe(answers);
    expect(next.responsibleUserId).toBe(waited!.responsibleUserId);
    expect(handoff.startsWith("## Fresh session handoff")).toBe(true);
    expect(handoff.includes(anyReason)).toBe(false);
    return next;
  }
  /** This Runner outlives its turn. The next case gets a new server and a free port. */
  async function endWarm() { await kill(); spawnSync("pkill", ["-KILL", "-f", join(root, "boxes")]); }

  it.each([["a run that only waited for another person's unsaved turn is no reason either", false],
    ["a run that waited for another person's unsaved turn and goes on gets no reason either", true]] as const)("%s", async (_, answers) => {
    const c = await company("pi_rpc", false, true);
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    const next = await waitedInVain(c, first, answers, async () => { await c.reset(); await c.comment("Check the second span.", secondUser); });
    expect(next.responsibleUserId).toBe(secondUser.id);
    await verifyRefused(c, next, [first]);
    await endWarm();
  }, CASE_MS);

  it("a turn that could not be saved is no reason in a chat that was started over", async () => {
    const c = await company("pi_rpc", true, true);
    await c.comment("CHOOSE-MARKERS for the first span.");
    const first = await c.ended(c.issueId, 1);
    const next = await waitedInVain(c, first, false, async () => {
      await c.comment("/new");
      await c.ended(c.issueId, 2); // The reset command itself has no provider input.
      // Something for the new conversation to be handed.
      await api("PUT", "/issues/" + c.issueId + "/documents/spans", { title: "Spans", format: "markdown", body: "The bridge has three spans." });
      await c.comment("Inspect a different span.");
    });
    const seen = await records(next.id), text = seen.inputs[0]!.text!;
    expect(next.contextSnapshot?.conversationSessionGeneration).toBe(1);
    expect(seen.opens.map(open => [open.method, open.offered])).toEqual([["thread/start", false]]);
    expect(/previous session|read_previous_session/i.test(text) || text.includes(first.id)).toBe(false);
    expect(next.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    await endWarm();
  }, CASE_MS);

  it("reports the unsupported format of a sealed Codex turn", async () => {
    const c = await company("codex"), first = await c.firstTurn();
    expect(first.driverKind).toBe("codex_app_server");
    await c.comment("Check the second span.");
    const next = await c.ended(c.issueId, 2), after = await records(next.id);
    expectHandoff(after.inputs[0]!.raw!, [first.id], "Your previous session exists but cannot be opened because its saved format is not supported.");
    expect(after.reads.map(row => row.result)).toEqual([{ outcome: "failed", code: "unsupported_format",
      message: "Your previous session exists but cannot be opened because its saved format is not supported." }]);
    expect(await c.audits(next.id)).toHaveLength(0);
  }, CASE_MS);

  it("a run stopped before its provider opened is not a previous conversation", async () => {
    const c = await company(), making = await gate("acquire");
    await c.comment("Inspect the first span.");
    await making.reached;
    const stopped = (await c.runs(c.issueId))[0]!;
    await api("POST", "/heartbeat-runs/" + stopped.id + "/cancel", {});
    await making.remove();
    await waitForCondition("the stop to settle", async () => (await c.runs(c.issueId))[0]?.status === "cancelled", STEP_MS);
    expect((await records(stopped.id)).processes).toHaveLength(0);
    await c.comment("Inspect the next span.");
    const next = await c.ended(c.issueId, 2), after = await records(next.id);
    expect(after.opens.map(row => row.offered)).toEqual([false]);
    expect(after.inputs).toHaveLength(1);
    const input = after.inputs[0]!.raw!;
    expect(input.includes(stopped.id)).toBe(false);
    expect(/previous session|read_previous_session/i.test(input)).toBe(false);
    expect(next.runnerProfileJson).not.toHaveProperty("previousSessionRead");
  }, CASE_MS);

  it("a configuration change before launch keeps the offer on takeover", async () => {
    await takeover(await company(), "pending", "alive", true);
  }, CASE_MS);

  it("a single provider open when a peer takes over from a server frozen before the offer", async () => {
    const c = await company(), first = await c.firstTurn(), a = server!, look = await gate("look");
    await c.comment("Inspect the second span.");
    await look.reached; // The server has claimed the run and looks for the provider in its box.
    const run = (await c.runs(c.issueId)).at(-1)!, claimed = await owner(c);
    expect(run.id).not.toBe(first.id);
    expect(claimed).toMatchObject({ runId: run.id, controllerPid: a.child.pid });
    expect(run.runnerProfileJson).not.toHaveProperty("previousSessionRead");
    a.child.kill("SIGSTOP");
    await look.remove(); // The answer waits for the frozen server.
    await start(anotherHost());
    await waitForCondition("another server to claim the frozen owner's run", async () => {
      const active = await owner(c);
      return active.runId === run.id && active.controllerBootId !== claimed.controllerBootId && active.controllerGeneration > claimed.controllerGeneration;
    }, 2 * STEP_MS);
    const claimant = await owner(c);
    a.child.kill("SIGCONT");
    await a.exited; // It goes on, finds that its own lease is gone, and ends itself.
    running.delete(a);
    const finished = await c.ended(c.issueId, 2), seen = await records(run.id);
    console.info("claim lost", { run: run.id, original: a.child.exitCode ?? a.child.signalCode, generation: (await owner(c)).controllerGeneration,
      opens: seen.opens.length, reader: seen.opens[0]!.offered });
    expect(finished.id).toBe(run.id);
    expect((await owner(c)).controllerBootId).toBe(claimant.controllerBootId);
    expect(seen.processes).toHaveLength(1);
    expect(seen.opens).toHaveLength(1);
    expect(seen.inputs).toHaveLength(1);
    await kill(); // The next case gets a server of this host.
  }, 2 * CASE_MS);

  it("reads two pages of its own sealed session", async () => {
    const c = await company(), first = await c.firstTurn();
    await c.comment("Check the second span.");
    const next = await c.ended(c.issueId, 2), after = await records(next.id);
    console.info("control", { first: first.id, next: next.id, opens: after.opens.length, reader: after.opens[0]?.offered,
      results: after.reads.map(item => item.result.code ?? item.result.nextOffset), audits: (await c.audits(next.id)).length });
    await verifyPages(c, first.id, next.id);
    // Whoever may read it gets it as a file, too. The path stays in the conversation, so it names no earlier run.
    const { first: marker } = (await records(first.id)).markers!;
    expect(after.files.map(file => [file.path!.split("/").at(-1), file.text!.includes(marker!)])).toEqual([[`${next.id}.jsonl`, true]]);
  }, CASE_MS);
});
