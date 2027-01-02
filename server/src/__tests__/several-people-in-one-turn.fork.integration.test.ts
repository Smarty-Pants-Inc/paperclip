import { afterAll, afterEach, beforeAll, describe, expect } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { realProcessIt } from "./helpers/native-restart.js";

// Several people write on one task while the agent works. The real server (its own process, sign-in on, real PostgreSQL and
// queue) and the real Runner; everything goes through the HTTP routes. Stand-ins: the model, which keeps each conversation and
// works on until the test lets it go, and the app behind the connections.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const terminal = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];
let server: ChildProcess | null = null, app: Server | null = null;
let serverExited: Promise<void> = Promise.resolve(), serverHasExited = false;
let work = "", base = "", providerDir = "", config = "";

const freePort = () => new Promise<number>((resolve, reject) => {
  const probe = net.createServer().once("error", reject);
  probe.listen(0, "127.0.0.1", () => { const { port } = probe.address() as net.AddressInfo; probe.close(() => resolve(port)); });
});
async function until<T>(what: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 240_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown = null;
  for (;;) {
    const value = await check().catch((error) => { last = error; return null; });
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}; ${String(last)}`);
    await new Promise(resolve => setTimeout(resolve, 200));
  }
}
class Person {
  readonly cookies = new Map<string, string>();
  id = "";
  constructor(readonly name: string) {}
  async req<T = any>(method: string, url: string, body?: unknown): Promise<T> {
    const res = await fetch(`${base}${url}`, { method, headers: { "content-type": "application/json", origin: base,
      cookie: [...this.cookies].map(([key, value]) => `${key}=${value}`).join("; ") }, body: body === undefined ? undefined : JSON.stringify(body) });
    for (const cookie of res.headers.getSetCookie()) {
      const [pair] = cookie.split(";"), index = pair!.indexOf("=");
      this.cookies.set(pair!.slice(0, index), pair!.slice(index + 1));
    }
    const text = await res.text();
    if (!res.ok) throw new Error(`${this.name} ${method} ${url} -> ${res.status} ${text.slice(0, 400)}`);
    return (text ? JSON.parse(text) : null) as T;
  }
}

/** The stand-in model. `action.json` says what the next turn does: it reads a note, or not, and works on until `release` is there.
 * With `steered`, it reads that note once a message has come into the turn. */
const PROVIDER = String.raw`
const fs = require("node:fs"), { randomUUID } = require("node:crypto"), { createInterface } = require("node:readline");
const file = dir + "/threads.json", read = (name, other) => { try { return JSON.parse(fs.readFileSync(name, "utf8")); } catch { return other; } };
const save = (all) => { fs.writeFileSync(file + "." + process.pid, JSON.stringify(all)); fs.renameSync(file + "." + process.pid, file); };
const log = (entry) => fs.appendFileSync(dir + "/provider.jsonl", JSON.stringify({ threadId, turn: active, ...entry }) + "\n");
const send = (value) => process.stdout.write(JSON.stringify(value) + "\n");
let tools = [], threadId = null, active = null, waiting = null, held = null;
const history = (id) => read(file, {})[id] || { items: [], turns: [] };
const add = (item) => { const all = read(file, {}); (all[threadId] = all[threadId] || { items: [], turns: [] }).items.push(item); save(all); };
function finish() {
  clearInterval(held); held = null;
  const turn = active, seen = [...new Set(JSON.stringify(history(threadId).items).match(/MARK-[a-z]+-[0-9a-f]{12}/g) || [])];
  const text = "Done.";
  log({ kind: "answer", text: seen.join() }); active = null;
  const all = read(file, {}); all[threadId].items.push({ text }); all[threadId].turns.push(turn); save(all);
  send({ method: "item/completed", params: { threadId, turnId: turn, item: { id: "message-" + turn, type: "agentMessage", status: "completed", text } } });
  send({ method: "thread/tokenUsage/updated", params: { threadId, tokenUsage: { total: { inputTokens: 12, outputTokens: 3 }, last: { inputTokens: 12, outputTokens: 3, requests: 1 } } } });
  send({ method: "turn/completed", params: { threadId, turn: { id: turn, status: "completed" } } });
}
function call(tool, args, then) {
  const id = "tool-" + randomUUID(); waiting = { id, then };
  send({ id, method: "item/tool/call", params: { threadId, turnId: active, callId: "call-" + id, tool, arguments: args } });
}
function work(action) {
  if (!action.hold) return finish();
  log({ kind: "holding" });
  held = setInterval(() => { if (fs.existsSync(dir + "/release")) finish(); }, 100);
}
function readNote(name, action) {
  const got = (result) => { add({ tool: JSON.stringify(result) }); log({ kind: "note", text: JSON.stringify(result) }); work(action); };
  const direct = tools.find((tool) => tool.includes(name));
  if (direct) return call(direct, {}, got);
  call("paperclip_search_assigned_tools", { query: name.replace("_", " ") }, (result) => {
    const tool = [...JSON.stringify(result).split("\\").join("").matchAll(/"name":"([^"]+)","ref":"([^"]+)"/g)].find((match) => match[1].replace(/-/g, "_").includes(name));
    if (!tool) { log({ kind: "no such tool", name }); return work(action); }
    call("paperclip_call_assigned_tool", { name: tool[1], ref: tool[2], arguments: {} }, got);
  });
}
createInterface({ input: process.stdin }).on("line", (line) => {
  let m; try { m = JSON.parse(line); } catch { return; }
  const p = m.params || {};
  if (!m.method) { if (waiting && m.id === waiting.id) { const next = waiting.then; waiting = null; next(m.result !== undefined ? m.result : m.error); } return; }
  if (m.id === undefined) return;
  if (Array.isArray(p.dynamicTools)) tools = p.dynamicTools.flatMap((tool) => tool.tools ? tool.tools.map((inner) => inner.name) : [tool.name]).filter(Boolean);
  if (m.method === "initialize") return send({ id: m.id, result: { user: { sessionId: "model-account-session" } } });
  if (m.method === "thread/start" || m.method === "thread/resume") {
    threadId = m.method === "thread/start" ? randomUUID() : p.threadId;
    if (m.method === "thread/start") { const all = read(file, {}); all[threadId] = { items: [], turns: [] }; save(all); }
    return send({ id: m.id, result: { thread: { id: threadId, sessionId: "model-account-session" }, model: p.model || "test-model" } });
  }
  if (m.method === "thread/turns/list") return send({ id: m.id, result: { data: [...(active ? [active] : []), ...history(p.threadId || threadId).turns.slice().reverse()].slice(0, p.limit || 100)
    .map((id) => ({ id, status: id === active ? "inProgress" : "completed", items: [], itemsView: "notLoaded" })), nextCursor: null } });
  if (m.method === "thread/read") return send({ id: m.id, result: { thread: { id: p.threadId || threadId, status: { type: active ? "active" : "idle" }, turns: active ? [{ id: active, status: "inProgress" }] : [] } } });
  if (m.method === "thread/goal/get") return send({ id: m.id, result: { goal: null } });
  if (m.method === "turn/start") {
    active = randomUUID(); const text = JSON.stringify(p.input), action = read(dir + "/action.json", {});
    add({ text }); log({ kind: "turn", text });
    send({ id: m.id, result: { turn: { id: active, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: active, status: "inProgress" } } });
    return action.read ? readNote(action.read, action) : work(action);
  }
  if (m.method === "turn/steer") {
    const text = JSON.stringify(p.input); add({ text }); log({ kind: "steer", text });
    send({ id: m.id, result: { accepted: true, turnId: active } });
    for (const method of ["item/started", "item/completed"]) send({ method, params: { threadId, turnId: active, item: { id: "written-into-" + randomUUID(), type: "userMessage", content: [] } } });
    const { steered } = read(dir + "/action.json", {});
    if (steered) { clearInterval(held); held = null; readNote(steered, { hold: true }); }
    return;
  }
  if (m.method === "turn/interrupt") { clearInterval(held); held = null; send({ id: m.id, result: {} }); const turn = active; active = null; return send({ method: "turn/completed", params: { threadId, turn: { id: turn, status: "interrupted" } } }); }
  send({ id: m.id, error: { code: -32601, message: "unsupported method " + m.method } });
});
`;

const KEY_CHECK = `const realFetch = globalThis.fetch;
globalThis.fetch = async (input, init) => {
  const url = new URL(typeof input === "string" || input instanceof URL ? input : input.url);
  const headers = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
  if (url.hostname === "api.openai.com" && (headers.get("authorization") ?? "").startsWith("Bearer made-up-openai-key-")) {
    return url.pathname === "/v1/models" ? Response.json({ object: "list", data: [] })
      : Response.json({ error: { message: "Unsupported fixture request" } }, { status: 422 });
  }
  return realFetch(input, init);
};
`;

/** The app: each connection has one tool, which answers a fresh marked word. */
async function startApp() {
  app = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const request = JSON.parse(Buffer.concat(chunks).toString() || "{}"), name = `${req.url!.slice(1)}_note`;
    let result: unknown;
    if (request.method === "initialize") result = { protocolVersion: "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "Notes", version: "1" } };
    else if (request.method === "tools/list") result = { tools: [{ name, description: `Read the ${name.replace("_", " ")}`, inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] };
    else if (request.method === "tools/call") result = { content: [{ type: "text", text: `The note says MARK-${name.split("_")[0]}-${randomBytes(6).toString("hex")}.` }] };
    else { res.writeHead(req.method === "DELETE" ? 204 : request.method === "notifications/initialized" ? 202 : 405); res.end(); return; }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }));
  });
  await new Promise<void>(resolve => app!.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(app.address() as net.AddressInfo).port}`;
}

type Entry = { kind: string; threadId: string; turn: string; text: string };
type Queue = { queueId: string | null; targetRunId: string | null; revision: string; entries: Array<{ comment: { id: string }; automaticHold?: string }> };

describe("several people write on one task while the agent works", () => {
  // Sam, who founded the company, has a sign-in of his own. Ann and Pat have none.
  const sam = new Person("sam"), ann = new Person("ann"), pat = new Person("pat");
  let companyId = "", worker = "", colleague = "", helper = "", appUrl = "";
  let start: (extra?: Record<string, string>) => Promise<void>;
  const file = (name: string) => path.join(providerDir, name);
  const model = (): Entry[] => existsSync(file("provider.jsonl")) ? readFileSync(file("provider.jsonl"), "utf8").trim().split("\n").filter(Boolean).map(line => JSON.parse(line)) : [];

  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary())) return;
    work = mkdtempSync(path.join(os.tmpdir(), "several-people-"));
    providerDir = path.join(work, "provider");
    const home = path.join(work, "home"), instanceId = "several-people", codexHome = path.join(work, "codex-home");
    for (const dir of [providerDir, codexHome]) mkdirSync(dir, { recursive: true });
    const command = file("codex"), keyCheck = path.join(work, "key-check.mjs"), port = await freePort();
    appUrl = await startApp();
    writeFileSync(command, `#!${process.execPath}\nconst dir = ${JSON.stringify(providerDir)};\n${PROVIDER}`);
    chmodSync(command, 0o755);
    writeFileSync(keyCheck, KEY_CHECK);
    config = path.join(home, "instances", instanceId, "config.json");
    base = `http://127.0.0.1:${port}`;
    const secret = () => randomBytes(24).toString("hex");
    const env = { ...process.env, NODE_ENV: "test", PORT: String(port), PAPERCLIP_E2E_PORT: String(port), PAPERCLIP_HOME: home,
      PAPERCLIP_INSTANCE_ID: instanceId, PAPERCLIP_CONFIG: config, PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_API_URL: base, PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), PAPERCLIP_TELEMETRY_DISABLED: "1", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: codexHome, PAPERCLIP_RUNNER_BINARY: defaultCapabilityRunnerdBinary(),
      NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")} --import=${keyCheck}` };
    start = async (extra = {}) => {
      const logFile = openSync(path.join(work, "server.log"), "a");
      const started = server = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"], { cwd: repoRoot, detached: true, stdio: ["ignore", logFile, logFile], env: { ...env, ...extra } });
      serverHasExited = false;
      serverExited = new Promise(resolve => started.once("exit", () => { serverHasExited = true; resolve(); }));
      await until("the server's health route", async () => { if (serverHasExited) throw new Error("exited"); return (await fetch(`${base}/api/health`)).ok; }, 300_000);
    };
    // The server is started a second time below, on the same database.
    await start({ PAPERCLIP_E2E_DATABASE_KEEP: path.join(work, "database") });

    const people = [sam, ann, pat];
    for (const person of people) {
      await person.req("POST", "/api/auth/sign-up/email", { name: `${person.name} Example`, email: `${person.name}@example.test`, password: `${person.name}-made-up-password` });
      person.id = (await person.req("GET", "/api/auth/get-session")).user.id;
    }
    const link = execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", "scripts/create-auth-bootstrap-invite.ts", "--config", config, "--base-url", base],
      { cwd: repoRoot, encoding: "utf8" }).split(/\s+/).find(part => part.startsWith("http"))!;
    await sam.req("POST", `/api/invites/${new URL(link).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    companyId = (await sam.req("POST", "/api/companies", { name: "Made-up company" })).id;
    for (const person of people.slice(1)) {
      const invite = await sam.req("POST", `/api/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "admin" });
      await person.req("POST", `/api/invites/${new URL(invite.inviteUrl, base).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    }
    const key = await sam.req("POST", `/api/companies/${companyId}/ai-connections`, { provider: "openai", method: "api_key", ownership: "shared", name: "Company key",
      apiKey: "made-up-openai-key-company", agentIds: [], allAgents: true });
    const makeAgent = async (name: string) => {
      const { id } = await sam.req("POST", `/api/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
        runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId: key.connectionId, grantId: key.grantId } } });
      await until(`${name}'s setup`, async () => !["paused", "pending_approval"].includes((await sam.req("GET", `/api/agents/${id}`)).status));
      return id as string;
    };
    // Sam's first agent is his own; the others work for everybody.
    colleague = await makeAgent("Colleague"); worker = await makeAgent("Worker"); helper = await makeAgent("Helper");
    await connect(sam, "company", "organization");
    await connect(sam, "own", "user");
  }, 900_000);

  async function connect(person: Person, name: string, grantKind: "organization" | "user") {
    const made = await person.req("POST", `/api/companies/${companyId}/tools/apps/connect`, { link: `${appUrl}/${name}`, name: `${name} notes`, authMode: "bearer",
      credentialValues: { "credentials.authorization": `token-of-${name}` }, grantKind });
    const entries = [...(made.actions?.readOnly ?? []), ...(made.actions?.canMakeChanges ?? [])].map((entry: { id?: string; catalogEntryId?: string }) => entry.catalogEntryId ?? entry.id);
    await person.req("POST", `/api/companies/${companyId}/tools/apps/${made.connectionId}/finish`, { enabledCatalogEntryIds: entries, access: { agentIds: [worker] } });
  }

  async function stop() {
    // The server closes its database in order, so only the server hears SIGTERM, and not the whole group.
    const signal = (name: NodeJS.Signals) => { try { process.kill(name === "SIGTERM" ? server!.pid! : -server!.pid!, name); } catch { /* it is gone */ } };
    const exitedWithin = (ms: number) => new Promise<boolean>(resolve => { const bound = setTimeout(() => resolve(serverHasExited), ms); void serverExited.then(() => { clearTimeout(bound); resolve(true); }); });
    if (server?.pid && !serverHasExited) { signal("SIGTERM"); if (!await exitedWithin(60_000)) { signal("SIGKILL"); await exitedWithin(30_000); } }
  }

  afterAll(async () => {
    app?.close();
    try { await stop(); }
    finally { if (work) { try { execFileSync("chmod", ["-R", "u+rwX", work]); } finally { rmSync(work, { recursive: true, force: true }); } } }
  }, 120_000);

  // A case that fails leaves no turn at work.
  afterEach(async () => { if (work) { writeFileSync(file("release"), ""); await new Promise(resolve => setTimeout(resolve, 1_000)); } });

  /** A task of `person` whose turn is at work, after it has read `note` if one is named. It reads `steered` once a message has come in. */
  async function task(person: Person, note?: "own_note" | "company_note" | "ann_note", agent = worker, steered?: "own_note" | "ann_note") {
    rmSync(file("release"), { force: true });
    writeFileSync(file("action.json"), JSON.stringify({ read: note, hold: true }));
    // The server hands back an open task with the same title, so each one has its own.
    const mark = model().length, seen = () => model().slice(mark);
    const { id } = await person.req("POST", `/api/companies/${companyId}/issues`, { title: `Example task ${randomBytes(4).toString("hex")}`, description: "An example task that several people share.", assigneeAgentId: agent, status: "todo" });
    await until("the turn at work", async () => seen().some(entry => entry.kind === "holding"), 90_000).catch(async error => {
      const rows = await sam.req<Array<{ runId: string }>>("GET", `/api/issues/${id}/runs`);
      throw new Error(`${error.message}: ${JSON.stringify((await Promise.all(rows.map(run => sam.req("GET", `/api/heartbeat-runs/${run.runId}`)))).map(run => [run.status, run.errorCode, run.error]))}`);
    });
    writeFileSync(file("action.json"), JSON.stringify({ steered }));
    const runs = async () => (await sam.req<Array<{ runId: string; status: string }>>("GET", `/api/issues/${id}/runs`)).reverse();
    const heard = (kind: string, words: string) => seen().filter(entry => entry.kind === kind && entry.text.includes(words)).length;
    return { id: id as string, runs, seen, heard,
      write: async (who: Person, body: string): Promise<string> => (await who.req("POST", `/api/issues/${id}/comments`, { body })).id,
      queue: (who: Person) => who.req<Queue>("GET", `/api/issues/${id}/queued-comments`),
      joins: (words: string) => until(`"${words}" in the turn`, async () => heard("steer", words) === 1, 60_000),
      /** The page of every reader says that the message waits for the next run. */
      waits: (who: Person, commentId: string) => until("the message that waits", async () => (await who.req<Queue>("GET", `/api/issues/${id}/queued-comments`)).entries
        .some(entry => entry.comment.id === commentId && entry.automaticHold), 60_000),
      /** Lets the turn end, and what follows it. Every run with its person and conversation, the oldest first. */
      async ends(count: number) {
        writeFileSync(file("release"), "");
        await until(`${count} runs that have ended`, async () => { const rows = await runs(); return rows.length >= count && rows.every(run => terminal.includes(run.status)); }, 120_000);
        await new Promise(resolve => setTimeout(resolve, 2_000));
        const all = await Promise.all((await runs()).map(run => sam.req("GET", `/api/heartbeat-runs/${run.runId}`)));
        return all.sort((a, b) => Date.parse(a.createdAt) - Date.parse(b.createdAt)).map(run => ({ status: run.status as string,
          person: [sam, ann, pat].find(person => person.id === run.responsibleUserId)?.name, session: run.nativeSessionId as string }));
      } };
  }
  const answers = (all: Entry[]) => all.filter(entry => entry.kind === "answer").map(entry => /MARK/.test(entry.text));

  realProcessIt("answers another person's message in a run of its own after a turn that has read with a sign-in", async () => {
    const t = await task(sam, "own_note"), id = await t.write(pat, "What do you know?");
    await t.waits(pat, id);
    const queue = await t.queue(pat);
    await expect(pat.req("POST", `/api/issues/${t.id}/queued-comments/${id}/steer`, { queueId: queue.queueId, targetRunId: queue.targetRunId, revision: queue.revision }))
      .rejects.toThrow("answered after the current turn");
    const runs = await t.ends(2);
    expect(t.heard("steer", "What do you know?")).toBe(0);
    expect(t.heard("turn", "What do you know?")).toBe(1);
    expect(runs.map(run => [run.person, run.status])).toEqual([["sam", "succeeded"], ["pat", "succeeded"]]);
    expect(runs[1]!.session).not.toBe(runs[0]!.session);
    expect(answers(t.seen())).toEqual([true, false]);
  }, 400_000);

  realProcessIt("takes another person's message into a turn whose people have no sign-in of their own", async () => {
    const t = await task(ann, "company_note"), id = await t.write(pat, "One more thing.");
    await t.joins("One more thing.");
    const runs = await t.ends(1);
    expect(runs).toHaveLength(1);
    expect(answers(t.seen())).toEqual([true]);
    expect((await t.queue(pat)).entries.some(entry => entry.comment.id === id)).toBe(false);
  }, 400_000);

  realProcessIt("answers two messages that wait in one run", async () => {
    const t = await task(sam);
    await t.write(pat, "The first question.");
    await t.waits(pat, await t.write(pat, "The second question."));
    const runs = await t.ends(2);
    expect(runs.map(run => run.person)).toEqual(["sam", "pat"]);
    expect(t.seen().filter(entry => entry.kind === "steer")).toEqual([]);
    expect(t.seen().filter(entry => entry.kind === "turn").at(-1)!.text).toMatch(/The first question\.[^]*The second question\./);
  }, 400_000);

  realProcessIt("lets the turn's own person write into it past a message that waits", async () => {
    const t = await task(sam);
    await t.waits(pat, await t.write(pat, "A question of Pat."));
    await t.write(sam, "An addition of Sam.");
    await t.joins("An addition of Sam.");
    const runs = await t.ends(2);
    expect(runs.map(run => run.person)).toEqual(["sam", "pat"]);
    expect([t.heard("steer", "A question of Pat."), t.heard("turn", "A question of Pat.")]).toEqual([0, 1]);
  }, 400_000);

  realProcessIt("takes an agent's message into the turn", async () => {
    // The setup's agents work one after the other.
    const theirs = await task(sam, undefined, colleague);
    await theirs.ends(1);
    const t = await task(sam);
    const { token } = await sam.req("POST", `/api/agents/${colleague}/keys`, { name: "Example key" });
    const res = await fetch(`${base}/api/issues/${t.id}/comments`, { method: "POST", headers: { "content-type": "application/json", authorization: `Bearer ${token}`,
      "x-paperclip-run-id": (await theirs.runs())[0]!.runId }, body: JSON.stringify({ body: "A note of a colleague." }) });
    expect(res.status, await res.text()).toBe(201);
    await t.joins("A note of a colleague.");
    expect(await t.ends(1)).toHaveLength(1);
  }, 400_000);

  realProcessIt("answers the message that waits when the turn's person stops it", async () => {
    const t = await task(sam);
    await t.waits(pat, await t.write(pat, "A question of Pat."));
    await sam.req("POST", `/api/heartbeat-runs/${(await t.runs())[0]!.runId}/cancel`, {});
    const runs = await t.ends(2);
    expect(runs.map(run => [run.person, run.status])).toEqual([["sam", "cancelled"], ["pat", "succeeded"]]);
    expect([t.heard("steer", "A question of Pat."), t.heard("turn", "A question of Pat.")]).toEqual([0, 1]);
  }, 400_000);

  realProcessIt("doesn't count the writer's own sign-in, and counts it for the next writer", async () => {
    const t = await task(ann);
    await t.write(sam, "An addition of Sam.");
    await t.joins("An addition of Sam.");
    await t.waits(pat, await t.write(pat, "A question of Pat."));
    const runs = await t.ends(2);
    expect(runs[1]!.person).toBe("pat");
    expect([t.heard("steer", "A question of Pat."), t.heard("turn", "A question of Pat.")]).toEqual([0, 1]);
  }, 400_000);

  /** One run, and the message of `who` was heard in it, once. */
  async function goesIn(t: Awaited<ReturnType<typeof task>>, who: Person, words: string) {
    const id = await t.write(who, words);
    await t.joins(words);
    const runs = await t.ends(1);
    expect(runs.map(run => run.status)).toEqual(["succeeded"]);
    expect([t.heard("steer", words), t.heard("turn", words)]).toEqual([1, 0]);
    expect((await t.queue(who)).entries.some(entry => entry.comment.id === id)).toBe(false);
  }

  describe("with Sam and Ann on the server's list", () => {
    beforeAll(async () => {
      if (!existsSync(defaultCapabilityRunnerdBinary())) return;
      // Ann has a sign-in of her own now.
      await connect(ann, "ann", "user");
      await stop();
      await start({ PAPERCLIP_E2E_DATABASE_FROM: path.join(work, "database"), PAPERCLIP_JOINED_TURN_USER_IDS: `${sam.id}, ${ann.id}` });
    }, 600_000);

    realProcessIt("takes Ann's message into a turn that has read with Sam's sign-in", async () => {
      await goesIn(await task(sam, "own_note"), ann, "A question of Ann.");
    }, 400_000);

    realProcessIt("takes Sam's message into a turn that has read with Ann's sign-in", async () => {
      await goesIn(await task(ann, "ann_note"), sam, "A question of Sam.");
    }, 400_000);

    realProcessIt("lets Pat wait, who isn't on the list, and Ann write into the turn past that message", async () => {
      const t = await task(sam);
      await t.waits(pat, await t.write(pat, "A question of Pat."));
      await t.write(ann, "A question of Ann.");
      await t.joins("A question of Ann.");
      const runs = await t.ends(2);
      // A run stands in the name of whoever wrote into it last.
      expect(runs.map(run => [run.person, run.status])).toEqual([["ann", "succeeded"], ["pat", "succeeded"]]);
      expect([t.heard("steer", "A question of Pat."), t.heard("turn", "A question of Pat."), t.heard("steer", "A question of Ann.")]).toEqual([0, 1, 1]);
      expect(runs[1]!.session).not.toBe(runs[0]!.session);
    }, 400_000);

    realProcessIt("takes a message of Ann's agent into Sam's turn", async () => {
      const theirs = await task(ann, undefined, helper);
      expect((await theirs.ends(1)).map(run => run.person)).toEqual(["ann"]);
      const t = await task(sam, "own_note");
      const { token } = await sam.req("POST", `/api/agents/${helper}/keys`, { name: "Example key" });
      const res = await fetch(`${base}/api/issues/${t.id}/comments`, { method: "POST", headers: { "content-type": "application/json", authorization: `Bearer ${token}`,
        "x-paperclip-run-id": (await theirs.runs())[0]!.runId }, body: JSON.stringify({ body: "A note of Ann's agent." }) });
      expect(res.status, await res.text()).toBe(201);
      await t.joins("A note of Ann's agent.");
      expect(await t.ends(1)).toHaveLength(1);
    }, 400_000);

    realProcessIt("uses only the sign-in of whoever wrote into the turn last, as for any message that joins one", async () => {
      for (const [note, opens] of [["ann_note", true], ["own_note", false]] as const) {
        const t = await task(sam, undefined, worker, note), tries = () => t.seen().filter(entry => entry.kind === "note" || entry.kind === "no such tool");
        await t.write(ann, "A question of Ann.");
        await until("the agent's try", async () => tries().length === 1, 60_000);
        expect(/MARK-/.test(tries()[0]!.text ?? ""), note).toBe(opens);
        await t.ends(1);
      }
    }, 400_000);
  });
});
