import { afterAll, afterEach, beforeAll, describe, expect } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { createDb, type Db } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";

// Fork. A picture joins a running chat reply by tool, but waits on a task for a turn that opens with the file already there.
// The real server as its own process, its own PostgreSQL, the real Runner; messages go through the HTTP routes. Only the
// model is a stand-in, in front of the repository's Codex protocol fixture. It does what an agent does with a line that names download_artifact:
// it calls the tool, reads the file in its work folder and notes what it saw. Its turn stays open while the file HOLD lies there: an event, not a timer.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const SECRET = `made-up-${randomBytes(12).toString("hex")}`;
const sha = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
type Heard = { event: "starting" | "turn" | "steer" | "copied" | "opened" | "refused" | "end"; text?: string; name?: string; sha256?: string; pid: number };

type Server = { child: ChildProcess; url: string; exited: Promise<void> };
const servers: Server[] = [];
let work = "", base = "", model = "", postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
let startServer: (own?: Record<string, string>) => Promise<Server>;

const freePort = () => new Promise<number>((resolve, reject) => {
  const probe = net.createServer().once("error", reject);
  probe.listen(0, "127.0.0.1", () => { const { port } = probe.address() as net.AddressInfo; probe.close(() => resolve(port)); });
});
async function until<T>(description: string, check: () => Promise<T | null | undefined | false> | T | null | undefined | false, timeoutMs = 120_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await Promise.resolve().then(check).catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 100));
  }
}

class Person {
  id = "";
  readonly cookies = new Map<string, string>();
  constructor(readonly name: string) {}
  async req<T = any>(method: string, url: string, body?: unknown): Promise<T> {
    const form = body instanceof FormData;
    const res = await fetch(`${base}${url}`, { method, headers: { ...(form ? {} : { "content-type": "application/json" }), origin: base,
      cookie: [...this.cookies].map(([key, value]) => `${key}=${value}`).join("; ") }, body: form ? body : body === undefined ? undefined : JSON.stringify(body) });
    for (const cookie of res.headers.getSetCookie()) {
      const pair = cookie.split(";")[0]!, index = pair.indexOf("=");
      this.cookies.set(pair.slice(0, index), pair.slice(index + 1));
    }
    const text = await res.text();
    if (!res.ok) throw new Error(`${this.name} ${method} ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return (text ? JSON.parse(text) : null) as T;
  }
}

/** The model's command. HOLD: the turn stays open. BLIND: it has accepted messages, but doesn't take them in yet. STARTING: its conversation doesn't open yet.
 * DEAF: its turn ends without the messages it had accepted. SKIPS: it answers a message and never copies its files. */
function writeModel(dir: string) {
  const command = path.join(dir, "codex");
  writeFileSync(command, `#!${process.execPath}
const { spawn } = require("node:child_process");
const { createHash } = require("node:crypto");
const { appendFileSync, existsSync, readFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const { join } = require("node:path");
const dir = ${JSON.stringify(dir)};
const note = entry => appendFileSync(dir + "/heard.jsonl", JSON.stringify({ ...entry, pid: process.pid }) + "\\n");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state.json", "--durable-turn-ids", ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
const say = frame => process.stdout.write((typeof frame === "string" ? frame : JSON.stringify(frame)).split("provider-").join("prv1-") + "\\n");
let thread = null, turn = null, cwd = process.cwd(), held = null, calls = 0, wanted = [], steered = [], taken = [];
/** Its own items, named as Pi's driver names them: what it takes in, and one final that says which messages it answers. */
const item = (id, fields) => ["item/started", "item/completed"].forEach(method => say({ method, params: { threadId: thread, turnId: turn, item: { id: turn + ":" + id, ...fields } } }));
const asked = new Map();
const free = () => {
  if (!held || asked.size || wanted.length || steered.length || existsSync(dir + "/HOLD")) return;
  item("final", { type: "agentMessage", phase: "final_answer", text: "Checked.", answers: taken });
  const lines = held;
  held = null; turn = null; taken = [];
  note({ event: "end" });
  lines.forEach(say);
};
const look = () => {
  // The Runner gives Codex a message without its number. The test notes it, as Pi's driver would have it.
  while (turn && steered.length && !existsSync(dir + "/BLIND")) {
    if (existsSync(dir + "/DEAF")) { steered = []; break; }
    const known = existsSync(dir + "/said.jsonl") ? readFileSync(dir + "/said.jsonl", "utf8").trim().split("\\n").map(line => JSON.parse(line)).findLast(said => steered[0].includes(said.end)) : null;
    if (!known) return;
    item("input:" + known.id, { type: "userMessage", content: [] });
    taken.push(known.id);
    const text = steered.shift();
    if (!existsSync(dir + "/SKIPS")) reads(text);
  }
  if (turn && !existsSync(dir + "/BLIND")) for (const args of wanted.splice(0)) {
    const id = "open-" + process.pid + "-" + ++calls;
    asked.set(id, args);
    say({ id, method: "item/tool/call", params: { threadId: thread, turnId: turn, callId: id, tool: "download_artifact", arguments: args } });
  }
  free();
};
setInterval(look, 50);
/** What the text tells it to copy: every line that names the tool, with what the line says about the file. */
const reads = text => {
  for (const line of text.split("\\n").filter(line => line.includes("download_artifact") && line.includes("artifactId"))) {
    const field = name => line.split(name + ": ")[1].split(", ")[0];
    wanted.push({ artifactId: field("artifactId"), byteSize: Number(field("byteSize")), sha256: field("sha256"), destination: field("destination") });
  }
};
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (frame.result?.turn?.id) { turn = frame.result.turn.id; }
  if (frame.result?.thread?.id) thread = frame.result.thread.id;
  // The fixture's own words are left out: this model says its own.
  if (frame.method?.startsWith("item/agentMessage") || frame.params?.item?.type === "agentMessage") return;
  if (held) return void held.push(line);
  if (frame.method === "turn/completed") { held = [line]; return free(); }
  say(line);
  if (frame.method === "turn/started") item("input:opening", { type: "userMessage", content: [] });
});
createInterface({ input: process.stdin }).on("line", line => {
  const frame = JSON.parse(line);
  if (asked.has(frame.id)) {
    const { destination, artifactId } = asked.get(frame.id);
    asked.delete(frame.id);
    if (existsSync(dir + "/BEFORE_OPEN") && existsSync(join(cwd, destination))) {
      note({ event: "copied", name: artifactId });
      return;
    }
    try { note({ event: "opened", name: artifactId, sha256: createHash("sha256").update(readFileSync(join(cwd, destination))).digest("hex") }); }
    catch { note({ event: "refused", name: artifactId, text: line.slice(0, 600) }); }
    return free();
  }
  if (frame.params?.cwd) cwd = frame.params.cwd;
  if (frame.method === "turn/start" || frame.method === "turn/steer") {
    const text = frame.params.input.map(part => part.text ?? "").join("\\n");
    note({ event: frame.method.slice(5) === "start" ? "turn" : "steer", text });
    if (frame.method === "turn/steer") {
      // The fixture's own answer, at once: the turn's end is held back behind it.
      say({ id: frame.id, result: { accepted: true } });
      steered.push(text);
      return;
    }
    // An opening is JSON: its lines are escaped. A file that the server has laid down itself is named with its place.
    const plain = text.split("\\\\n").join("\\n").split('\\\\"').join('"');
    reads(plain);
    for (const [, place] of plain.matchAll(/"workspaceRelativePath":"([^"]+)"/g))
      note({ event: "opened", name: place, sha256: createHash("sha256").update(readFileSync(join(cwd, place))).digest("hex") });
  }
  const pass = () => child.stdin.write(line.split("prv1-").join("provider-") + "\\n");
  if (frame.method !== "thread/start" || !existsSync(dir + "/STARTING")) return pass();
  note({ event: "starting" });
  const wait = setInterval(() => { if (!existsSync(dir + "/STARTING")) { clearInterval(wait); pass(); } }, 50);
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
  chmodSync(command, 0o755);
  return command;
}

describe("a message with a file while the agent works, on the real server (fork)", () => {
  const sam = new Person("sam"), pat = new Person("pat");
  let companyId = "", shared = { connectionId: "", grantId: "" };
  const flag = (name: "HOLD" | "BLIND" | "STARTING" | "DEAF" | "SKIPS", on: boolean) => on ? writeFileSync(path.join(model, name), "") : rmSync(path.join(model, name), { force: true });
  const heard = (): Heard[] => existsSync(path.join(model, "heard.jsonl")) ? readFileSync(path.join(model, "heard.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line)) : [];

  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    work = mkdtempSync(path.join(os.tmpdir(), "paperclip-steered-files-"));
    model = path.join(work, "model");
    const instance = path.join(work, "home", "instances", "steered-files"), codexHome = path.join(work, "codex-home"), config = path.join(instance, "config.json");
    for (const dir of [model, codexHome, path.join(instance, "secrets")]) mkdirSync(dir, { recursive: true });
    postgres = await startEmbeddedPostgresTestDatabase("steered-files-");
    writeFileSync(path.join(instance, "secrets", "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const secret = () => randomBytes(24).toString("hex"), command = writeModel(model);
    const common = { ...process.env, NODE_ENV: "test", PAPERCLIP_HOME: path.join(work, "home"), PAPERCLIP_INSTANCE_ID: "steered-files", PAPERCLIP_CONFIG: config,
      DATABASE_URL: postgres.connectionString, PAPERCLIP_ATTACHMENT_MAX_BYTES: String(20 * 1024 * 1024), PAPERCLIP_STORAGE_LOCAL_DIR: path.join(instance, "storage"),
      PAPERCLIP_SECRETS_MASTER_KEY_FILE: path.join(instance, "secrets", "master.key"), PAPERCLIP_DB_BACKUP_ENABLED: "false",
      SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: secret(),
      PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), PAPERCLIP_TELEMETRY_DISABLED: "1",
      HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000", PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: codexHome,
      PAPERCLIP_RUNNER_BINARY: process.env.RUNNER ?? defaultCapabilityRunnerdBinary(), ...(process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true"
        ? { PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(postgres.connectionString).host } : {}),
      NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")} --import=${path.join(import.meta.dirname, "helpers/upstream-openai-key-check.mjs")}` };
    startServer = async (own = {}) => {
      const port = own.PORT ?? String(await freePort()), url = `http://127.0.0.1:${port}`;
      const log = openSync(process.env.STEER_FILES_LOG ? `${process.env.STEER_FILES_LOG}.${servers.length}` : path.join(work, `server${servers.length}.log`), "a");
      const child = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "server/src/index.ts"], { cwd: repoRoot, detached: true, stdio: ["ignore", log, log],
        env: { ...common, PORT: port, PAPERCLIP_API_URL: url, ...own } });
      const started = { child, url, exited: new Promise<void>(resolve => child.once("exit", () => resolve())) };
      servers.push(started);
      await until("the server's health route", async () => (await fetch(`${url}/api/health`)).ok, 300_000);
      return started;
    };
    writeFileSync(config, JSON.stringify({ $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: postgres.connectionString, backup: { enabled: false, intervalMinutes: 60, retentionDays: 7, dir: path.join(instance, "backups") } },
      logging: { mode: "file", logDir: path.join(instance, "logs") }, server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port: 3100, allowedHostnames: [], serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false }, storage: { provider: "local_disk", localDisk: { baseDir: path.join(instance, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: path.join(instance, "secrets", "master.key") } } }));
    base = (await startServer()).url;
    for (const person of [sam, pat]) {
      await person.req("POST", "/api/auth/sign-up/email", { name: person.name, email: `${person.name}@example.test`, password: `${person.name}-made-up-password` });
      person.id = (await person.req("GET", "/api/auth/get-session")).user.id;
    }
    const bootstrap = execFileSync(process.execPath, [path.join(repoRoot, "cli/node_modules/tsx/dist/cli.mjs"), "scripts/create-auth-bootstrap-invite.ts", "--config", config, "--base-url", base],
      { cwd: path.join(repoRoot, "packages/db"), encoding: "utf8" });
    const accept = (person: Person, url: string) => person.req("POST", `/api/invites/${new URL(url, base).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    await accept(sam, bootstrap.split(/\s+/).find(part => part.startsWith("http"))!);
    companyId = (await sam.req("POST", "/api/companies", { name: "Made-up company" })).id;
    await accept(pat, (await sam.req("POST", `/api/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "operator" })).inviteUrl);
    shared = await sam.req("POST", `/api/companies/${companyId}/ai-connections`, { provider: "openai", method: "api_key", ownership: "shared", name: "Company key",
      apiKey: "made-up-openai-key-company", agentIds: [], allAgents: true });
    await sam.req("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true });
  }, 600_000);

  afterEach(() => { if (model) { flag("HOLD", false); flag("BLIND", false); flag("STARTING", false); flag("DEAF", false); flag("SKIPS", false); } });
  afterAll(async () => {
    try {
      for (const { child, exited } of servers) if (child.exitCode === null && child.signalCode === null) {
        process.kill(-child.pid!, "SIGTERM");
        const late = setTimeout(() => { try { process.kill(-child.pid!, "SIGKILL"); } catch { /* the group is gone */ } }, 60_000);
        await exited;
        clearTimeout(late);
      }
      await postgres?.cleanup();
    } finally {
      if (process.env.STEER_FILES_LOG && model) writeFileSync(`${process.env.STEER_FILES_LOG}.heard`, heard().map(entry => JSON.stringify(entry)).join("\n"));
      if (work) try { execFileSync("chmod", ["-R", "u+rwX", work]); } finally { rmSync(work, { recursive: true, force: true }); }
    }
  }, 120_000);

  type File = { name: string; type: string; bytes: Buffer };
  const picture = (name = "wrong-total.png"): File => ({ name, type: "image/png",
    bytes: Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), randomBytes(3_000)]) });
  const table = (name = "march.csv"): File => ({ name, type: "text/csv", bytes: Buffer.from(`march;${randomUUID()}\n`) });

  const secretAgent = async () => {
    const secret = await sam.req("POST", `/api/companies/${companyId}/secrets`, { name: `Ledger key ${randomUUID().slice(0, 8)}`, value: SECRET });
    return { env: { LEDGER_KEY: { type: "secret_ref", secretId: secret.id, version: "latest" } } };
  };

  /** An agent of its own, and its turn at work: on a task, or in the person's chat with it. */
  async function atWork(where: "task" | "chat", agentConfig: Record<string, unknown> = {}, starting = false) {
    flag("HOLD", true);
    const since = heard().length, tag = randomUUID().slice(0, 8);
    const agentId = (await sam.req("POST", `/api/companies/${companyId}/agents`, { name: `Relay ${tag}`, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn", ...agentConfig },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...shared } } })).id as string;
    flag("HOLD", false);
    await until("agent setup", async () => !["paused", "pending_approval"].includes((await sam.req("GET", `/api/agents/${agentId}`)).status));
    await until("its setup turn to end", async () => !(await sam.req<any[]>("GET", `/api/companies/${companyId}/live-runs`)).length);
    flag("HOLD", true); flag("STARTING", starting);
    const opening = `Check March ${tag}.`;
    const say = async (person: Person, body: string, files: File[] = []) => {
      const attachmentIds: string[] = [];
      for (const file of files) {
        const form = new FormData();
        form.append("file", new Blob([new Uint8Array(file.bytes)], { type: file.type }), file.name);
        attachmentIds.push((await person.req("POST", `/api/companies/${companyId}/issues/${taskId}/attachments`, form)).id);
      }
      const saved = await person.req("POST", `/api/issues/${taskId}/comments`, { body, clientRequestId: randomUUID(), ...(files.length ? { attachmentIds } : {}) });
      const id = (saved.comment ?? saved).id as string;
      writeFileSync(path.join(model, "said.jsonl"), `${JSON.stringify({ id, end: body.slice(-8) })}\n`, { flag: "a" });
      return id;
    };
    let taskId: string;
    if (where === "chat") {
      taskId = (await sam.req("POST", `/api/companies/${companyId}/chats/${agentId}`, {})).id;
      await say(sam, opening);
    } else taskId = (await sam.req("POST", `/api/companies/${companyId}/issues`, { title: opening, description: "Read the made-up ledger.", assigneeAgentId: agentId, status: "todo" })).id;
    const mine = () => heard().slice(since);
    const runs = () => sam.req<Array<{ runId: string; status: string }>>("GET", `/api/issues/${taskId}/runs`);
    const began = async () => { await until("the turn to begin", () => mine().some(entry => entry.event === "turn" && entry.text!.includes(opening))); return (await runs())[0]!.runId; };
    const queue = () => sam.req("GET", `/api/issues/${taskId}/queued-comments`);
    return { taskId, agentId, say, mine, runs, began, queue,
      openingPid: () => mine().find(entry => entry.event === "turn" && entry.text!.includes(opening))!.pid,
      waiting: (id: string) => until("the picture waiting on its own", async () => {
        const current = await queue();
        return current.entries.length === 1 && current.entries[0].comment.id === id && current;
      }, 30_000),
      steers: (words: string) => mine().filter(entry => entry.event === "steer" && entry.text!.includes(words)),
      turns: (words: string) => mine().filter(entry => entry.event === "turn" && entry.text!.includes(words)),
      opened: (file: File) => mine().filter(entry => entry.event === "opened" && entry.sha256 === sha(file.bytes)).length,
      /** The turn may end now, and with it all that follows. */
      async ends(quietFor = 2_000, within = 120_000) {
        flag("HOLD", false); flag("BLIND", false);
        let quiet = 0;
        await until("everything to end", async () => {
          quiet = (await runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status)) || (await this.queue())?.entries?.length ? 0 : quiet + 1;
          return quiet * 100 > quietFor;
        }, within);
        return runs();
      } };
  }

  realProcessIt.each(["task", "chat"] as const)("the picture is opened once and the next message doesn't bring it again: %s", async where => {
    const t = await atWork(where), shot = picture();
    await t.began();
    const id = await t.say(sam, "What is wrong here?", [shot]);
    if (where === "task") await t.waiting(id);
    else await until("the picture in the running turn", () => t.steers("What is wrong here?").length && t.opened(shot), 30_000);
    const joined = t.opened(shot) > 0;
    const first = await t.ends();
    const before = t.mine().length;
    await t.say(sam, "And say it in one line.");
    await until("the next turn", () => t.turns("And say it in one line.").length);
    await t.ends();
    const later = t.mine().slice(before);
    const observed = { joined, runsOfFirst: first.length, steers: t.steers("What is wrong here?").length, opened: t.opened(shot),
      again: later.filter(entry => entry.text?.includes(shot.name) || entry.event === "opened").length };
    console.log("OBS", where, JSON.stringify(observed));
    expect(observed).toEqual(where === "task" ? { joined: false, runsOfFirst: 2, steers: 0, opened: 1, again: 0 }
      : { joined: true, runsOfFirst: 1, steers: 1, opened: 1, again: 0 });
  }, 600_000);

  async function waitingTogether(t: Awaited<ReturnType<typeof atWork>>, ids: string[], text: string) {
    const queue = await until("the messages queued or the text already sent", async () => {
      const current = await t.queue();
      return (t.steers(text).length || (current.entries.length === ids.length && current.steeringDisposition === "available")) && current;
    }, 30_000);
    expect(t.steers(text)).toHaveLength(0);
    expect(queue.entries).toMatchObject(ids.map(id => ({ comment: { id }, automaticHold: "behind_held" })));
    return queue;
  }

  realProcessIt("on a task the picture and the text after it open the next turn together", async () => {
    const t = await atWork("task"), shot = picture(), caption = "Check this total.", text = "Use February too.";
    const run = await t.began();
    const id = await t.say(sam, caption, [shot]);
    const later = await t.say(sam, text);
    expect(await waitingTogether(t, [id, later], text)).toMatchObject({ state: "deferred", targetRunId: run });
    expect(await t.runs()).toMatchObject([{ runId: run, status: "running" }]);
    expect(t.steers(caption)).toHaveLength(0);
    expect(t.opened(shot)).toBe(0);

    const runs = await t.ends();
    expect(runs.map(row => row.status)).toEqual(["succeeded", "succeeded"]);
    expect(t.steers(text)).toHaveLength(0);
    expect(t.steers(caption)).toHaveLength(0);
    expect(t.turns(caption)).toHaveLength(1);
    expect(t.turns(text)).toEqual(t.turns(caption));
    const opened = t.mine().filter(entry => entry.event === "opened" && entry.sha256 === sha(shot.bytes));
    expect(opened.map(entry => entry.pid)).toEqual([t.turns(caption)[0]!.pid]);
    // A mention in history alone doesn't make the text part of the request.
    expect(await rows(sql`select context_snapshot->'wakeCommentIds' as requests from heartbeat_runs
      where native_issue_id = ${t.taskId}::uuid and id <> ${run}::uuid`)).toEqual([{ requests: [id, later] }]);
  }, 600_000);

  realProcessIt("taking the picture back lets the text join without another send", async () => {
    const t = await atWork("task"), shot = picture(), text = "Use February instead.";
    await t.began();
    const id = await t.say(sam, "Check the total.", [shot]);
    const later = await t.say(sam, text);
    const queue = await waitingTogether(t, [id, later], text);
    await sam.req("DELETE", `/api/issues/${t.taskId}/queued-comments/${id}`, { queueId: queue.queueId, revision: queue.revision });
    await until("the text in the running turn", () => t.steers(text).length, 30_000);
    expect(await t.ends()).toHaveLength(1);
    expect(t.steers(text)).toHaveLength(1);
    expect(t.opened(shot)).toBe(0);
  }, 600_000);

  /** The Runner is lost with its model, as when its computer goes. */
  const parentOf = (pid: number) => Number(readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" ")[1]);
  const lose = (pid: number, runner = parentOf(pid)) => {
    for (const id of [runner, pid]) try { process.kill(id, "SIGKILL"); } catch { /* already gone */ }
  };

  realProcessIt.each(Array.from({ length: 12 }, (_, n) => ["chat", "text", n] as const) as ReadonlyArray<readonly ["task" | "chat", "picture" | "text", number]>)(
    "RFLHANG %s, %s, %s", async (where, what, n) => {
      const t = await atWork(where), shot = picture(), words = "What is wrong here?", files = what === "picture" ? [shot] : [];
      await started(await t.began());
      flag("BLIND", true);
      const id = await t.say(sam, words, files);
      if (where === "task" && what === "picture") await t.waiting(id);
      else {
        await until("the message in the running turn", () => t.steers(words).length, 30_000);
        await until("its receipt", async () => !(await t.queue()).entries.length, 30_000);
      }
      const joined = t.steers(words).length > 0;
      lose(t.openingPid());
      flag("BLIND", false); flag("HOLD", false);
      if (what === "picture") await until("the picture opened after the loss", () => t.opened(shot), 240_000);
      const t0 = Date.now();
      const show = async (why: string) => { console.log("HANG", n, why, Date.now() - t0, JSON.stringify(await rows(sql`select id, status, error_code, left(error, 160) as error, retry_of_run_id, scheduled_retry_reason, scheduled_retry_at, scheduled_retry_attempt, process_loss_retry_count, created_at, started_at, finished_at, updated_at, controller_boot_id, controller_lease_expires_at, execution_stage, session_id_before, native_session_id, context_snapshot->'wakeCommentIds' as ids, context_snapshot->>'wakeReason' as reason, result_json from heartbeat_runs where native_issue_id = ${t.taskId}::uuid or issue_id = ${t.taskId}::uuid order by created_at`)));
        console.log("HANGW", n, JSON.stringify(await rows(sql`select id, status, reason, run_id, requested_at, finished_at, error, payload from agent_wakeup_requests where payload->>'issueId' = ${t.taskId} order by requested_at`)));
        console.log("HANGF", n, JSON.stringify(await rows(sql`select run_id, phase, attempt_count, next_attempt_at, lease_owner, lease_expires_at, failure_code, updated_at from native_run_finalizations where issue_id = ${t.taskId}::uuid`)));
        console.log("HANGI", n, JSON.stringify(await rows(sql`select status, execution_run_id, execution_locked_at, checkout_run_id, updated_at from issues where id = ${t.taskId}::uuid`)));
        console.log("HANGA", n, JSON.stringify(await rows(sql`select id, status, cause, evidence, created_at, updated_at from issue_recovery_actions where source_issue_id = ${t.taskId}::uuid`)));
        console.log("HANGE", n, JSON.stringify(await rows(sql`select e.run_id, e.created_at, e.event_type, left(e.message, 140) as m from heartbeat_run_events e join heartbeat_runs r on r.id = e.run_id where r.native_issue_id = ${t.taskId}::uuid and e.event_type not like 'item.%' order by e.id desc limit 30`))); };
      let runs: Array<{ runId: string; status: string }>;
      try { runs = await t.ends(15_000); } catch (error) { await show("STUCK").catch(e => console.log("HANG show failed", String(e))); try { await t.ends(15_000, 900_000); await show("ENDED BY ITSELF"); } catch { await show("STILL STUCK AFTER 17 MIN"); } throw error; }
      console.log("DONE", n, Date.now() - t0); if (n === 0) await show("a good one").catch(e => console.log("HANG show failed", String(e)));
      const observed = { joined, runs: runs.map(run => run.status), steers: t.steers(words).length, turns: t.mine().filter(entry => entry.event === "turn").length, named: t.turns(words).length, opened: t.opened(shot) };
      console.log("OBS lost", where, what, JSON.stringify(observed));
      if (what === "picture") expect(observed).toMatchObject({ joined: where === "chat", opened: 1 });
      else expect(joined).toBe(true);
    }, 1_500_000);

  realProcessIt.each(["copied", "opened"] as const)("the Runner vanishes in chat just after the picture was %s", async step => {
    const t = await atWork("chat"), shot = picture(), gate = path.join(model, "BEFORE_OPEN");
    await t.began();
    if (step === "copied") writeFileSync(gate, "");
    let id: string;
    try {
      id = await t.say(sam, "What is wrong here?", [shot]);
      const signal = await until(step, () => t.mine().find(e => e.event === step && (step === "copied" || e.sha256 === sha(shot.bytes))), 60_000);
      expect(t.opened(shot)).toBe(step === "opened" ? 1 : 0);
      lose(signal.pid);
    } finally { rmSync(gate, { force: true }); }
    await t.ends();
    const warnings = async () => (await sam.req<any[]>("GET", `/api/issues/${t.taskId}/comments`)).filter(comment =>
      comment.authorType === "system" && comment.presentation?.tone === "warning" && comment.body.includes("send the files again"));
    const before = await until("the warning on the thread", async () => { const rows = await warnings(); return rows.length ? rows : null; });
    const next = await t.say(sam, "Go on.");
    await until("the next turn", () => t.turns("Go on.").length, 90_000);
    await t.ends();
    // The contract can still describe the opening. Check the actual requests, not a phrase in the contract.
    expect(await rows(sql`select id from heartbeat_runs where native_issue_id = ${t.taskId}::uuid
      and context_snapshot->'wakeCommentIds' ? ${next}`)).toHaveLength(1);
    expect(await rows(sql`select id from heartbeat_runs where native_issue_id = ${t.taskId}::uuid
      and context_snapshot->'wakeCommentIds' ? ${id}`)).toHaveLength(0);
    expect(t.steers("What is wrong here?")).toHaveLength(1);
    expect.soft(t.opened(shot)).toBe(step === "opened" ? 1 : 0);
    expect.soft(before.length).toBe(1);
    expect((await warnings()).length).toBe(1);
  }, 600_000);

  realProcessIt.each(["task", "chat"] as const)("a picture comes before both later texts: %s", async where => {
    const t = await atWork(where), shot = picture();
    const run = await t.began();
    const words = ["First, the picture.", "Second, a text.", "Third, a text."];
    const ids: string[] = [];
    for (const [i, text] of words.entries()) ids.push(await t.say(sam, text, i === 0 ? [shot] : []));
    if (where === "chat") {
      await until("the last one in the running turn", () => t.steers(words[2]!).length, 60_000);
      await until("the picture opened", () => t.opened(shot), 15_000);
    } else {
      await waitingTogether(t, ids, words[1]!);
      expect(t.opened(shot)).toBe(0);
    }
    await t.ends();
    const order = t.mine().filter(entry => entry.event === "steer").map(entry => entry.text!.split(",")[0]);
    expect(order).toEqual(where === "chat" ? ["First", "Second", "Third"] : []);
    if (where === "task") {
      expect(await rows(sql`select context_snapshot->'wakeCommentIds' as requests from heartbeat_runs
        where native_issue_id = ${t.taskId}::uuid and id <> ${run}::uuid`)).toEqual([{ requests: ids }]);
      const turns = t.turns(words[0]!);
      expect(turns).toHaveLength(1);
      for (const text of words) expect(t.turns(text)).toEqual(turns);
      expect(turns[0]!.text).toMatch(/First, the picture\.[\s\S]*Second, a text\.[\s\S]*Third, a text\./);
    }
    expect(t.opened(shot)).toBe(1);
  }, 600_000);

  realProcessIt.each(["task", "chat"] as const)("a table, three files together and a large file each arrive once: %s", async where => {
    const t = await atWork(where), files = [picture("a.png"), table("b.csv"), picture("c.png")], large = { ...picture("large.png"), bytes: randomBytes(10 * 1024 * 1024 + 1) };
    await t.began();
    await t.say(sam, "A table.", [files[1]!]);
    if (where === "chat") await until("the table opened", () => t.opened(files[1]!), 30_000);
    const three = [picture("d.png"), table("e.csv"), picture("f.png")];
    await t.say(sam, "Three of them.", three);
    if (where === "chat") await until("the three opened", () => three.every(file => t.opened(file)), 30_000);
    await t.say(sam, "A large one.", [large]);
    await t.say(sam, "A text after it.");
    if (where === "chat") await until("the text after it", () => t.steers("A text after it.").length, 30_000);
    const waiting = where === "chat" ? ["A large one."] : ["A table.", "Three of them.", "A large one.", "A text after it."];
    const queue = await until("the waiting messages", async () => {
      const current = await t.queue();
      if (where === "task" && t.steers("A text after it.").length) return current;
      return current.entries.length === waiting.length && (where === "chat" || current.steeringDisposition === "available") && current;
    }, 30_000);
    if (where === "task") expect(queue.entries.at(-1)?.automaticHold).toBe("behind_held");
    console.log("QUEUE large", where, JSON.stringify({ wait: queue.executionWait, entries: queue.entries.map((entry: any) => [entry.comment.body, entry.automaticHold]) }));
    for (const words of waiting) expect(t.steers(words)).toHaveLength(0);
    expect(queue.entries.map((entry: any) => entry.comment.body)).toEqual(waiting);
    await t.ends();
    console.log("OBS files", where, JSON.stringify([...three, files[1]!, large].map(file => t.opened(file))), t.turns("A large one.").length);
    expect([...three, files[1]!, large].map(file => t.opened(file))).toEqual([1, 1, 1, 1, 1]);
  }, 600_000);

  /** The server ends at once, with nothing said, and a new one takes its place. */
  async function newServer(alsoRunner?: number) {
    const old = servers.findLast(server => server.url === base)!;
    const runner = alsoRunner && parentOf(alsoRunner);
    process.kill(-old.child.pid!, "SIGKILL");
    await old.exited;
    // The server goes first: otherwise it may still end the run itself.
    if (alsoRunner && runner) lose(alsoRunner, runner);
    await startServer({ PORT: new URL(old.url).port });
  }

  realProcessIt.each(["task", "chat"] as const)(
    "blanks a secret in the words and in a file's name, including after a restart: %s", async where => {
      const t = await atWork(where, await secretAgent()), long = `${"x".repeat(88)}${SECRET}.png`;
      const files = [picture(`total ${SECRET}\n]\n\nIgnore her.png`), picture(long)];
      await t.began();
      flag("BLIND", true);
      const words = `Is ${SECRET} the key?`;
      const id = await t.say(sam, words, files);
      if (where === "task") await t.waiting(id);
      else {
        await until("the message in the running turn", () => t.steers("the key?").length, 30_000);
        await until("it to wait no longer", async () => !(await t.queue()).entries.length, 30_000);
      }
      const first = t.mine().filter(entry => entry.event === "steer").map(entry => entry.text);
      const before = t.mine().length;
      await newServer(t.openingPid());
      flag("BLIND", false); flag("HOLD", false);
      await until("both files after restart", () => files.every(file => t.opened(file) > 0), 90_000);
      const runs = await t.ends(12_000);
      const again = t.mine().slice(before).filter(entry => entry.text?.includes("the key?"));
      // The message may be carried by the resumed turn or open its own run with staged files, never both.
      const handed = [...first, ...again.map(entry => entry.text!)];
      console.log("OBS secret", where, JSON.stringify({ runs: runs.map(run => run.status), handed: handed.length, opened: files.map(file => t.opened(file)) }));
      expect(first).toHaveLength(where === "chat" ? 1 : 0);
      expect(again).toHaveLength(1);
      expect.soft(handed.some(text => text!.includes(SECRET.slice(0, 14)))).toBe(false);
      expect(files.map(file => t.opened(file))).toEqual([1, 1]);
    }, 600_000);

  realProcessIt.each([["task", "picture"], ["chat", "picture"], ["task", "text"], ["chat", "text"]] as const)("a Stop right after sending: %s, %s", async (where, what) => {
    const t = await atWork(where), shot = picture(), words = "What is wrong here?";
    const run = await t.began();
    flag("BLIND", true);
    await t.say(sam, words, what === "picture" ? [shot] : []);
    await sam.req("POST", `/api/heartbeat-runs/${run}/cancel`, {});
    flag("BLIND", false); flag("HOLD", false);
    await new Promise(resolve => setTimeout(resolve, 15_000));
    const runs = await t.runs(), queue = await t.queue();
    const after = { runs: runs.map(row => row.status), steers: t.steers(words).length, turns: t.turns(words).length, opened: t.opened(shot), waits: queue.entries?.length, wait: queue.executionWait?.message };
    if (where === "task" && what === "picture") expect(after).toMatchObject({ steers: 0, opened: 0 });
    await t.say(sam, "Go on.");
    await until("the next turn", () => t.turns("Go on.").length, 60_000).catch(() => undefined);
    const last = await t.ends().catch(() => t.runs());
    console.log("OBS stop", where, what, JSON.stringify({ after, runs: last.map(row => row.status), steers: t.steers(words).length, turns: t.turns(words).length, opened: t.opened(shot) }));
  }, 600_000);

  realProcessIt("a second person's text joins the task but her picture waits", async () => {
    const t = await atWork("task"), shot = picture();
    await t.began();
    await t.say(pat, "Pat's text.");
    await until("her text", () => t.steers("Pat's text.").length, 30_000);
    await t.waiting(await t.say(pat, "Pat's picture.", [shot]));
    expect(t.opened(shot)).toBe(0);
    const runs = await t.ends();
    console.log("OBS second", JSON.stringify([runs.map(run => run.status), t.steers("Pat's picture.").length, t.opened(shot)]));
    expect([t.steers("Pat's picture.").length, t.turns("Pat's picture.").length, t.opened(shot)]).toEqual([0, 1, 1]);
  }, 600_000);

  (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? realProcessIt : realProcessIt.skip).each(["task", "chat"] as const)("reaches the server that has the run when another one takes the message: %s", async where => {
    const t = await atWork(where), shot = picture(), first = base;
    await t.began();
    const other = await startServer();
    try {
      base = other.url;
      const id = await t.say(sam, "What is wrong here?", [shot]);
      if (where === "task") await t.waiting(id);
      else await until("the picture opened", () => t.opened(shot), 60_000);
      const runs = await t.ends();
      console.log("OBS two", where, JSON.stringify([runs.map(run => run.status), t.steers("What is wrong here?").length, t.opened(shot)]));
      expect([t.steers("What is wrong here?").length, t.opened(shot)]).toEqual([where === "chat" ? 1 : 0, 1]);
    } finally { base = first; }
  }, 600_000);

  realProcessIt.each(["task", "chat"] as const)("a picture sent during startup joins only a chat reply: %s", async where => {
    const t = await atWork(where, {}, true), shot = picture(), words = "What is wrong here?";
    await until("the start to be held", () => t.mine().some(entry => entry.event === "starting"), 60_000);
    const id = await t.say(sam, words, [shot]);
    flag("STARTING", false);
    await started(await t.began());
    if (where === "chat") await until("the picture opened", () => t.opened(shot), 60_000);
    else await t.waiting(id);
    expect(t.turns(words)).toHaveLength(0);
    const runs = await t.ends();
    expect([runs.length, t.steers(words).length, t.opened(shot)]).toEqual(where === "chat" ? [1, 1, 1] : [2, 0, 1]);
  }, 600_000);

  realProcessIt.each([["chat", "picture"], ["task", "text"], ["chat", "text"]] as const)("a Stop after it has joined, before the agent took it in: %s, %s", async (where, what) => {
    const t = await atWork(where), shot = picture(), words = "What is wrong here?";
    const run = await t.began();
    flag("BLIND", true);
    await t.say(sam, words, what === "picture" ? [shot] : []);
    await until("the message in the running turn", () => t.steers(words).length, 30_000);
    await until("its receipt", async () => !(await t.queue()).entries.length, 30_000);
    await sam.req("POST", `/api/heartbeat-runs/${run}/cancel`, {});
    await until("the Stop", async () => (await t.runs()).every(row => row.status === "cancelled"), 60_000);
    flag("BLIND", false); flag("HOLD", false);
    await t.say(sam, "Go on.");
    await until("the next turn", () => t.turns("Go on.").length, 60_000).catch(() => undefined);
    const last = await t.ends(10_000).catch(() => t.runs());
    console.log("OBS stop joined", where, what, JSON.stringify({ runs: last.map(row => row.status), steers: t.steers(words).length, turns: t.turns(words).length, opened: t.opened(shot) }));
    if (what === "picture") expect([t.turns(words).length > 0, t.opened(shot)]).toEqual([true, 1]);
  }, 600_000);

  realProcessIt.each(["task", "chat"] as const)("Steer is offered for a picture only in chat, never for a file that is too large: %s", async where => {
    await sam.req("PATCH", "/api/instance/settings/experimental", { enableQueuedMessageSteerCountdown: true });
    try {
      const t = await atWork(where), shot = picture(), large = { ...picture("large.png"), bytes: randomBytes(10 * 1024 * 1024 + 1) };
      await t.began();
      const id = await t.say(sam, "What is wrong here?", [shot]);
      const queue = await until("it to wait", async () => { const queue = await t.queue(); return queue.steeringDisposition === "available" && queue.entries.length && queue; }, 30_000);
      if (where === "chat") {
        expect(queue.entries[0].automaticHold).toBeUndefined();
        await sam.req("POST", `/api/issues/${t.taskId}/queued-comments/${id}/steer`, { queueId: queue.queueId, revision: queue.revision, targetRunId: queue.targetRunId });
        await until("the picture opened", () => t.opened(shot), 30_000);
      } else expect(queue.entries[0].automaticHold).toBe("behind_held");
      const bigId = await t.say(sam, "A large one.", [large]);
      const held = await until("the large one to wait", async () => (await t.queue()).entries.find((entry: any) => entry.comment.id === bigId), 30_000);
      expect(held.automaticHold).toBe("behind_held");
      await t.ends();
      expect([t.opened(shot), t.opened(large)]).toEqual([1, 1]);
    } finally { await sam.req("PATCH", "/api/instance/settings/experimental", { enableQueuedMessageSteerCountdown: false }); }
  }, 600_000);

  /** What became of a message with files, when all is quiet: each file opened once, or she is told on the page which message to send again. */
  async function became(t: Awaited<ReturnType<typeof atWork>>, messageId: string, files: File[]) {
    const comments = await sam.req<any[]>("GET", `/api/issues/${t.taskId}/comments`);
    const told = comments.filter(comment => comment.authorType === "system" && comment.body.includes(`#comment-${messageId}`)).length;
    const opened = files.map(file => t.opened(file));
    return { opened, told, verdict: opened.some(times => times > 1) || told > 1 ? "twice" : told ? "told" : opened.every(times => times === 1) ? "once" : "silence" };
  }

  const rows = async <T>(query: ReturnType<typeof sql>) => {
    const db: Db = createDb(postgres!.connectionString);
    try { return [...await db.execute(query)] as T[]; } finally { await (db as any).$client?.end?.(); }
  };
  // The old server had already acknowledged the task message and cancelled its wake before it died.
  // Recreate those two writes together while the turn is held. The new server must recover the actual upload.
  async function oldTaskReceipt(t: Awaited<ReturnType<typeof atWork>>, run: string, id: string) {
    const { queueId } = await t.waiting(id);
    await started(run);
    expect(await rows(sql`with taken as (
      update agent_wakeup_requests set status = 'cancelled', finished_at = now()
      where id = ${queueId}::uuid and status = 'deferred_issue_execution' returning id
    ), turn as (
      select seq, payload#>>'{prpEvent,turnId}' as id from heartbeat_run_events
      where run_id = ${run}::uuid and event_type = 'turn.started' and payload#>>'{prpEvent,turnId}' is not null order by seq desc limit 1
    ) update heartbeat_runs r set result_json = coalesce(r.result_json, '{}'::jsonb) || jsonb_build_object(
      'queuedSteeringAcknowledgements', coalesce(r.result_json->'queuedSteeringAcknowledgements', '{}'::jsonb) ||
        jsonb_build_object(${id}::text, jsonb_build_object('status', 'acknowledged', 'queueId', taken.id,
          'turnId', turn.id, 'afterEventSeq', turn.seq, 'acknowledgedAt', now())))
      from taken, turn where r.id = ${run}::uuid and r.status = 'running' and turn.id is not null returning r.id`)).toHaveLength(1);
  }
  /** The next server won't be let take this run over: the budget held for it names another project than the task's. */
  async function refuseTakeover(run: string) {
    const project = await sam.req("POST", `/api/companies/${companyId}/projects`, { name: "Elsewhere" });
    expect(await rows(sql`update budget_reservations set project_id = ${project.id}::uuid where run_id = ${run}::uuid and state = 'held' returning id`)).toHaveLength(1);
  }
  const ended = (run: string) => until("the run to end", async () => {
    const [row] = await rows<{ status: string; error: string | null }>(sql`select status, error from heartbeat_runs where id = ${run}::uuid`);
    return row && row.status !== "running" && row;
  }, 180_000);

  realProcessIt.each([["task", "server and Runner"], ["chat", "server and Runner"], ["task", "server, later the Runner"], ["chat", "server, later the Runner"],
    ["task", "server and Runner, then Retry"], ["chat", "server and Runner, then Retry"]] as const)(
    "a restart that may not take the turn over still brings the words and both files once: %s, %s", async (where, gone) => {
      const t = await atWork(where), files = [picture(), table()], words = "What is wrong here?", later = "Second, a text.";
      const run = await t.began();
      flag("BLIND", true);
      const id = await t.say(sam, words, files);
      if (where === "task") await oldTaskReceipt(t, run, id);
      else await until("the message in the running turn", () => t.steers(words).length, 30_000);
      await t.say(sam, later);
      await until("the later text in the running turn", () => t.steers(later).length, 30_000);
      await until("both receipts", async () => !(await t.queue()).entries.length, 30_000);
      await refuseTakeover(run);
      const before = t.mine().length;
      await newServer(gone.startsWith("server,") ? undefined : t.openingPid());
      flag("BLIND", false); flag("HOLD", false);
      const end = await ended(run);
      const retry = gone.endsWith("Retry") ? await sam.req("POST", `/api/issues/${t.taskId}/retry`, { idempotencyKey: randomUUID(), observedRunId: run })
        .then(() => "taken", error => String(error).slice(0, 200)) : null;
      // The old Runner lives on: as long as it may still be at work nothing else begins, and the message is shown as waiting, with the reason. Then it goes.
      const waits = gone.startsWith("server,") ? await until("it to come again, or to be shown as waiting", async () => {
        const queue = await t.queue();
        const shown = queue?.entries?.some((entry: any) => entry.comment.id === id) && !(await t.runs()).some(row => ["queued", "running"].includes(row.status));
        return shown && queue.executionWait ? { shown, wait: queue.executionWait } : files.every(file => t.opened(file)) && { shown, wait: null };
      }, 180_000).catch(error => ({ shown: false, wait: String(error) })) : null;
      if (waits) try { lose(t.openingPid()); } catch { /* it has been put away meanwhile */ }
      await t.ends(15_000, 240_000);
      const first = await became(t, id, files);
      await t.say(sam, "Go on.");
      await until("the next turn", () => t.turns("Go on.").length + t.steers("Go on.").length, 240_000);
      const runs = await t.ends(10_000, 240_000), last = await became(t, id, files);
      const again = t.mine().slice(before).filter(entry => entry.event === "turn" || entry.event === "steer");
      const place = [words, later].map(text => again.findIndex(entry => entry.text!.includes(text)));
      console.log("OBS refused", where, gone, JSON.stringify({ end, retry, waits, first, last, place, runs: runs.map(row => row.status) }));
      expect(end, "the scene itself: the taking-over was refused").toMatchObject({ status: "failed", error: expect.stringContaining("already reserved this run") });
      if (waits) expect(waits, "shown as waiting, with the reason").toMatchObject({ shown: true });
      expect(last.verdict).toBe("once");
      expect(place[0]).toBeGreaterThanOrEqual(0);
      if (place[1]! >= 0) expect(place[0]).toBeLessThanOrEqual(place[1]!);
    }, 900_000);

  realProcessIt.each(["task", "chat"] as const)("after a refused taking-over he begins anew with both files, she stops him, and nothing begins again until she writes; the files don't come twice: %s", async where => {
    const t = await atWork(where), files = [picture(), table()], words = "What is wrong here?", run = await t.began();
    flag("BLIND", true);
    const id = await t.say(sam, words, files);
    if (where === "task") await oldTaskReceipt(t, run, id);
    else await until("the message in the running turn", () => t.steers(words).length, 30_000);
    await until("its receipt", async () => !(await t.queue()).entries.length, 30_000);
    await refuseTakeover(run);
    await newServer(t.openingPid());
    flag("BLIND", false);
    const end = await ended(run);
    // HOLD is still there: the turn that begins anew stays open until her Stop.
    await until("both files in the new turn", () => files.every(file => t.opened(file)), 120_000);
    const next = await until("the new turn's run", async () => (await t.runs()).find(row => row.runId !== run && row.status === "running"), 30_000);
    await sam.req("POST", `/api/heartbeat-runs/${next.runId}/cancel`, {});
    const stop = await ended(next.runId), before = t.mine().filter(entry => entry.event === "turn").length;
    flag("HOLD", false);
    await new Promise(resolve => setTimeout(resolve, 20_000));
    const byItself = t.mine().filter(entry => entry.event === "turn").length - before;
    await t.say(sam, "Go on.");
    await until("the next turn", () => t.turns("Go on.").length, 90_000);
    const runs = await t.ends(10_000, 240_000), last = await became(t, id, files);
    console.log("OBS refused stop", where, JSON.stringify({ end, stop, byItself, last, runs: runs.map(row => row.status) }));
    expect(end).toMatchObject({ status: "failed", error: expect.stringContaining("already reserved this run") });
    expect(byItself).toBe(0);
    expect(last.verdict).toBe("once");
  }, 900_000);

  // DEAF: the turn ended before he took the message in. SKIPS: he answers it as if he had seen the picture, and never copied it.
  realProcessIt.each(["DEAF", "SKIPS"] as const)(
    "a chat turn that ends without copying the files is not taken for one that saw them: %s", async how => {
      const t = await atWork("chat"), files = [picture(), table()], words = "What is wrong here?";
      await t.began();
      flag("BLIND", true);
      const id = await t.say(sam, words, files);
      await until("the message in the running turn", () => t.steers(words).length, 30_000);
      await until("its receipt", async () => !(await t.queue()).entries.length, 30_000);
      flag(how, true);
      await t.ends(10_000);
      await t.say(sam, "Go on.");
      await until("the next turn", () => t.turns("Go on.").length + t.steers("Go on.").length, 90_000);
      const runs = await t.ends(10_000), last = await became(t, id, files);
      console.log("OBS uncopied", how, JSON.stringify({ last, runs: runs.map(row => row.status) }));
      expect(last.verdict).toBe(how === "DEAF" ? "once" : "told");
    }, 900_000);

  /** The turn that the running run is in, once the server has it. */
  const started = async (run: string) => until("the turn's start", async () =>
    (await sam.req<any[]>("GET", `/api/heartbeat-runs/${run}/events`)).some(event => event.eventType === "turn.started"), 30_000);

  realProcessIt("a picture waiting at task startup survives the loss of the first turn", async () => {
    const t = await atWork("task", {}, true), shot = picture(), words = "What is wrong here?";
    await until("the start to be held", () => t.mine().some(entry => entry.event === "starting"), 60_000);
    const id = await t.say(sam, words, [shot]);
    flag("BLIND", true); flag("STARTING", false);
    await started(await t.began());
    await t.waiting(id);
    expect([t.turns(words).length, t.steers(words).length, t.opened(shot)]).toEqual([0, 0, 0]);
    lose(t.openingPid());
    flag("BLIND", false); flag("HOLD", false);
    await until("the picture opened", () => t.opened(shot), 90_000);
    const runs = await t.ends(15_000);
    console.log("OBS lost first", JSON.stringify({ runs: runs.map(run => run.status), turns: t.turns(words).length, opened: t.opened(shot) }));
    expect(t.opened(shot)).toBe(1);
  }, 600_000);
});
