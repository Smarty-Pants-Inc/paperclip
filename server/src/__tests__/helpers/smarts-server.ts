// A real Paperclip server with made-up people, from outside: a process, HTTP
// with real sign-ins, and the live connection as a browser opens it. Nothing of
// ours is imported here.
import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { createWriteStream, mkdtempSync, readFileSync, rmSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocket } from "ws";
import * as Y from "yjs";

const SERVER_DIR = fileURLToPath(new URL("../../..", import.meta.url));
/** The server from its source, or as it is built for the image: SMARTS_TEST_ENTRY=dist-runtime/index.mjs. */
const ENTRY = process.env.SMARTS_TEST_ENTRY ? [process.env.SMARTS_TEST_ENTRY] : ["--import", "tsx", "src/index.ts"];
type Json = Record<string, any>;

/** Waits for something that others bring about; `what` names it when it doesn't come. */
export async function until<T>(what: string, look: () => T | Promise<T>, patience = 20_000): Promise<NonNullable<T>> {
  for (const end = Date.now() + patience; ; ) {
    const found = await look();
    if (found) return found as NonNullable<T>;
    if (Date.now() > end) throw new Error(`Not within ${patience} ms: ${what}`);
    await new Promise((go) => setTimeout(go, 25));
  }
}

const freePort = () => new Promise<number>((resolve, reject) => {
  const s = net.createServer().once("error", reject).listen(0, "127.0.0.1", () => {
    const { port } = s.address() as net.AddressInfo;
    s.close(() => resolve(port));
  });
});

export class TestServer {
  readonly home = mkdtempSync(path.join(os.tmpdir(), "smarts-"));
  readonly log = path.join(this.home, "server.log");
  origin = "";
  private port = 0;
  private child: ChildProcess | null = null;

  static async start(env: Record<string, string> = {}) {
    const s = new TestServer();
    s.port = await freePort();
    s.origin = `http://127.0.0.1:${s.port}`;
    await s.up(env);
    return s;
  }

  async up(env: Record<string, string> = {}) {
    const out = createWriteStream(this.log, { flags: "a" });
    this.child = spawn(process.execPath, ENTRY, {
      cwd: SERVER_DIR,
      env: {
        PATH: process.env.PATH, HOME: this.home, PAPERCLIP_HOME: this.home, PORT: String(this.port), HOST: "127.0.0.1",
        PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", BETTER_AUTH_SECRET: "made-up-for-this-test",
        PAPERCLIP_MIGRATION_AUTO_APPLY: "true", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_TELEMETRY_DISABLED: "1", SERVE_UI: "false", ...env,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    this.child.stdout!.pipe(out);
    this.child.stderr!.pipe(out);
    const child = this.child;
    await until("the server answers", async () => {
      if (child.exitCode !== null) throw new Error(`The server ended:\n${readFileSync(this.log, "utf8").slice(-3_000)}`);
      return (await fetch(`${this.origin}/api/health`).then((r) => r.json(), () => null))?.status === "ok";
    }, 150_000);
  }

  /** The server's own database, for what can only be brought about there. */
  get databaseUrl() {
    const port = readFileSync(path.join(this.home, "instances/default/db/postmaster.pid"), "utf8").split("\n")[3];
    return `postgres://paperclip:paperclip@127.0.0.1:${port}/paperclip`;
  }

  health = async () => (await fetch(`${this.origin}/api/health`)).json() as Promise<Json>;
  smartsAre = (state: string | undefined) => until(`Smarts are ${state}`, async () => (await this.health()).smarts === state, 40_000);

  /** The documents' process `pid` ends, and the next one is ready. Just after the end, the server can still call the old one ready. */
  async readyAfter(pid: number) {
    await until("another process for the documents", () => {
      const now = this.process();
      return now !== null && now.pid !== pid;
    });
    await this.smartsAre("ready");
  }

  /** The documents' process, as the system sees it; null if there is none. */
  process(): { pid: number; env: string[]; peakMb: number; oomScoreAdj: number } | null {
    const pids = execFileSync("ps", ["-e", "-o", "pid=,ppid=,args="], { encoding: "utf8" }).split("\n").map((l) => l.trim().split(/\s+/))
      .filter(([, ppid, ...args]) => ppid === String(this.child?.pid) && args.join(" ").includes("smarts/service/main")).map(([pid]) => Number(pid));
    if (pids.length > 1) throw new Error(`${pids.length} processes for the documents`);
    if (!pids.length) return null;
    const read = (file: string) => readFileSync(`/proc/${pids[0]}/${file}`, "utf8");
    try {
      return { pid: pids[0], env: read("environ").split("\0").filter(Boolean).map((e) => e.split("=")[0]), peakMb: Number(read("status").match(/VmHWM:\s+(\d+)/)?.[1]) / 1024, oomScoreAdj: Number(read("oom_score_adj")) };
    } catch {
      return null; // it ended meanwhile
    }
  }

  async stop(signal: NodeJS.Signals = "SIGTERM") {
    const child = this.child;
    if (!child || child.exitCode !== null) return;
    const ended = new Promise((go) => child.once("exit", go));
    child.kill(signal);
    await ended;
  }

  async end() {
    await this.stop();
    // An agent's run leaves folders that nobody may open.
    execFileSync("chmod", ["-R", "u+rwX", this.home]);
    rmSync(this.home, { recursive: true, force: true });
  }
}

export class Person {
  private cookies = new Map<string, string>();
  id = "";
  email = "";
  readonly password = "made-up-password-1";
  constructor(readonly server: TestServer, readonly name: string) {}

  /** The same person with the same sign-in, at another server of the same database. */
  at(server: TestServer) {
    const p = new Person(server, this.name);
    p.cookies = this.cookies;
    p.id = this.id;
    return p;
  }

  static async signUp(server: TestServer, name: string) {
    const p = new Person(server, name);
    p.email = `${name.toLowerCase()}-${randomUUID().slice(0, 8)}@people.invalid`;
    const account = { name, email: p.email, password: p.password };
    // The server lets three people sign up in ten seconds, as it should; the fourth comes a little later.
    await until(`${name} has signed up`, async () => {
      const r = await p.ask("POST", "/api/auth/sign-up/email", account);
      if (r.status !== 429 && r.status >= 300) throw new Error(`${name} could not sign up: ${JSON.stringify(r.body)}`);
      return r.status !== 429;
    }, 30_000);
    p.id = (await p.ok("GET", "/api/auth/get-session")).user.id;
    return p;
  }

  get cookie() {
    return [...this.cookies].map(([k, v]) => `${k}=${v}`).join("; ");
  }

  async ask(method: string, route: string, body?: unknown): Promise<{ status: number; body: any; headers: Headers }> {
    const form = body instanceof FormData;
    const res = await fetch(`${this.server.origin}${route}`, {
      method, redirect: "manual",
      headers: { cookie: this.cookie, origin: this.server.origin, ...(body !== undefined && !form ? { "content-type": "application/json" } : {}) },
      body: body === undefined ? undefined : form ? body : JSON.stringify(body),
    });
    for (const c of res.headers.getSetCookie()) {
      const [k, ...v] = c.split(";")[0].split("=");
      if (v.join("=")) this.cookies.set(k, v.join("="));
      else this.cookies.delete(k);
    }
    const raw = Buffer.from(await res.arrayBuffer());
    const type = res.headers.get("content-type") ?? "";
    return { status: res.status, headers: res.headers, body: type.includes("json") ? JSON.parse(raw.toString() || "null") : raw };
  }

  async ok(method: string, route: string, body?: unknown): Promise<any> {
    const r = await this.ask(method, route, body);
    if (r.status >= 300) throw new Error(`${this.name}: ${method} ${route} answered ${r.status}: ${JSON.stringify(r.body)?.slice(0, 500)}`);
    return r.body;
  }

  /** Brings somebody into the company through an invite, as the page does. */
  async invite(company: string, role: string, guest: Person) {
    const { token } = await this.ok("POST", `/api/companies/${company}/invites`, { allowedJoinTypes: "human", humanRole: role });
    const joined = await guest.ask("POST", `/api/invites/${token}/accept`, { requestType: "human" });
    if (joined.status >= 300) throw new Error(`${guest.name} could not join: ${JSON.stringify(joined.body)}`);
    if (joined.body?.status === "pending_approval") await this.ok("POST", `/api/companies/${company}/join-requests/${joined.body.id}/approve`, {});
  }

  async membership(company: string, person: Person): Promise<string> {
    const { members } = await this.ok("GET", `/api/companies/${company}/members`);
    return members.find((m: Json) => m.principalId === person.id).id;
  }

  open = (id: string, options?: { origin?: string | null }) => Window.open(this, id, options);
}

/** A Smart open in somebody's browser: their own copy of the page, and the live connection. */
export class Window {
  private static readonly all = new Set<Window>();
  readonly page = new Y.Doc({ gc: false });
  welcome: Json = {};
  readonly heard: Json[] = [];
  closed: { code: number; reason: string } | null = null;
  private nextId = 1;
  private readonly waiting = new Map<number, (m: Json) => void>();
  private constructor(readonly person: Person, readonly ws: WebSocket) {}

  static async open(person: Person, id: string, { origin = person.server.origin }: { origin?: string | null } = {}): Promise<Window> {
    const ws = new WebSocket(`${person.server.origin.replace("http", "ws")}/api/smarts/${id}/live`, { headers: { cookie: person.cookie, ...(origin ? { origin } : {}) } });
    const w = new Window(person, ws);
    Window.all.add(w);
    ws.on("message", (raw) => {
      const packet = JSON.parse(raw.toString());
      for (const m of Array.isArray(packet) ? packet : packet.t === "packet" ? packet.m : [packet]) w.hear(m);
    });
    ws.on("close", (code, reason) => {
      w.closed = { code, reason: reason.toString() };
      for (const go of w.waiting.values()) go({ t: "closed" });
    });
    await new Promise<void>((resolve, reject) => {
      ws.once("open", resolve);
      ws.once("unexpected-response", (_req, res) => reject(new Refused(res.statusCode ?? 0)));
      ws.once("error", reject);
    });
    await until("the welcome", () => w.welcome.t);
    const pulled = await w.request({ t: "pull", doc: "page", sv: Buffer.from(Y.encodeStateVector(w.page)).toString("base64"), parts: true });
    if (pulled.t === "closed") return w; // they were sent away before the page had arrived
    for (const u of [pulled.data, ...(pulled.more ?? [])]) Y.applyUpdate(w.page, Buffer.from(u, "base64"), "service");
    return w;
  }

  private hear(m: Json) {
    this.heard.push(m);
    if (m.t === "welcome") this.welcome = m;
    if (m.t === "update" && m.doc === "page") Y.applyUpdate(this.page, Buffer.from(m.data, "base64"), "service");
    if (typeof m.id === "number") {
      this.waiting.get(m.id)?.(m);
      this.waiting.delete(m.id);
    }
  }

  request(msg: Json): Promise<Json> {
    if (this.closed) return Promise.resolve({ t: "closed" }); // no answer can come any more
    const id = this.nextId++;
    return new Promise((go) => {
      this.waiting.set(id, go);
      this.ws.send(JSON.stringify({ ...msg, id }));
    });
  }

  /** The edit as an update, made on this window's own copy. */
  edit(change: (page: Y.Doc) => void): Json {
    const before = Y.encodeStateVector(this.page);
    this.page.transact(() => change(this.page));
    return { t: "push", doc: "page", op: randomUUID(), data: Buffer.from(Y.encodeStateAsUpdate(this.page, before)).toString("base64") };
  }

  /** Types a line at the end. Resolves with what the service answers. */
  type = (line: string) => this.request(this.edit((page) => page.getText("words").insert(page.getText("words").length, `${line}\n`)));
  text = () => this.page.getText("words").toString();
  sees = (line: string, patience?: number) => until(`${this.person.name} sees "${line}"`, () => this.text().includes(line), patience);
  leave() {
    this.ws.close();
    return until(`${this.person.name} is gone`, () => this.closed);
  }
  /** Everybody closes what they have open. */
  static async leaveAll() {
    await Promise.all([...Window.all].map((w) => w.closed ?? (w.ws.readyState === w.ws.OPEN ? w.leave() : undefined)));
    Window.all.clear();
  }
  gone = (patience?: number) => until(`${this.person.name}'s connection ends`, () => this.closed, patience);
}

export class Refused extends Error {
  constructor(readonly status: number) {
    super(`The live connection was refused with ${status}`);
  }
}
