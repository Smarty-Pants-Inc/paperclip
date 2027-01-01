import { execFileSync, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { crc32 } from "node:zlib";
import { fileURLToPath } from "node:url";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { startEmbeddedPostgresTestDatabase } from "./embedded-postgres.js";

// Fork. The real server as its own process from this checkout (authenticated mode, its own database), driven through its
// HTTP routes by made-up people who sign in: Ana owns the company, Cam is a member with the role "operator". Agents are
// scripts in place of an AI. A made-up app answers with the account it is signed in with.

const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));

export type Reply = { status: number; body: any };
export type Call = (method: string, path: string, body?: unknown) => Promise<Reply>;
export type Person = { id: string; name: string; call: Call; /** Sends an import package as a zip file. */ importZip: (files: Record<string, string>, meta: unknown) => Promise<Reply> };
export type Turn = { who: string; run: string; task: string | null; replies: Array<{ status: number; code: string | null }>; asked: string | null };

const listen = async (server: Server) => {
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  return (server.address() as AddressInfo).port;
};

export async function until<T>(what: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 90_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise(resolve => setTimeout(resolve, 150));
  }
}

/** A zip file with its files stored as they are. */
function zip(files: Record<string, string>): Buffer {
  const parts: Buffer[] = [], directory: Buffer[] = [];
  let at = 0;
  for (const [name, text] of Object.entries(files)) {
    const file = Buffer.from(name), data = Buffer.from(text), fields = Buffer.alloc(26);
    fields.writeUInt16LE(20, 0);
    fields.writeUInt32LE(crc32(data), 10);
    fields.writeUInt32LE(data.length, 14);
    fields.writeUInt32LE(data.length, 18);
    fields.writeUInt16LE(file.length, 22);
    const entry = Buffer.alloc(16);
    entry.writeUInt32LE(at, 12);
    parts.push(Buffer.from("PK\x03\x04"), fields, file, data);
    directory.push(Buffer.from("PK\x01\x02\x14\x00", "latin1"), fields, entry.subarray(2), file);
    at += 30 + file.length + data.length;
  }
  const list = Buffer.concat(directory), end = Buffer.alloc(18);
  end.writeUInt16LE(Object.keys(files).length, 4);
  end.writeUInt16LE(Object.keys(files).length, 6);
  end.writeUInt32LE(list.length, 8);
  end.writeUInt32LE(at, 12);
  return Buffer.concat([...parts, list, Buffer.from("PK\x05\x06"), end]);
}

/** The made-up app: a notes service over MCP, with a key at /mcp and with a browser sign-in at /signed/mcp. */
async function startApp() {
  let hold: Promise<void> | null = null;
  let asked: (() => void) | null = null;
  const refreshes: string[] = [], actions = ["read_notes"];
  const server = createServer((request, response) => {
    let text = "";
    request.on("data", part => { text += part; });
    request.on("end", async () => {
      const origin = `http://${request.headers.host}`, url = new URL(request.url!, origin);
      const send = (value: unknown, status = 200, headers: Record<string, string> = {}) => {
        response.writeHead(status, { "content-type": "application/json", ...headers }).end(JSON.stringify(value));
      };
      if (url.pathname.startsWith("/.well-known/oauth-protected-resource")) return send({ resource: `${origin}/signed/mcp`, authorization_servers: [origin], scopes_supported: ["notes"] });
      if (url.pathname.startsWith("/.well-known/")) return send({ issuer: origin, authorization_endpoint: `${origin}/authorize`, token_endpoint: `${origin}/token`,
        registration_endpoint: `${origin}/register`, response_types_supported: ["code"], grant_types_supported: ["authorization_code", "refresh_token", "client_credentials"],
        code_challenge_methods_supported: ["S256"], token_endpoint_auth_methods_supported: ["none", "client_secret_post"], scopes_supported: ["notes"] });
      if (url.pathname === "/register") return send({ client_id: "made-up-client", redirect_uris: JSON.parse(text || "{}").redirect_uris, token_endpoint_auth_method: "none",
        grant_types: ["authorization_code", "refresh_token"], response_types: ["code"] }, 201);
      if (url.pathname === "/token") {
        const form = new URLSearchParams(text), code = form.get("code") ?? "";
        if (form.get("grant_type") === "refresh_token") refreshes.push(form.get("refresh_token")!);
        if (hold && code) { asked?.(); await hold; }
        const account = code || (form.get("grant_type") === "client_credentials" ? "machine" : `${form.get("refresh_token")}-again`);
        // The tokens of an account named "short" have to be renewed before each use.
        return send({ access_token: `token-${account}`, refresh_token: `renew-${account}`, token_type: "Bearer", expires_in: account.includes("short") ? 1 : 3600, scope: "notes" });
      }
      if (!url.pathname.endsWith("/mcp")) return send({}, 404);
      if (request.method !== "POST") return send({}, 405);
      const account = request.headers.authorization;
      if (url.pathname.startsWith("/signed") && !account) return send({ error: "unauthorized" }, 401,
        { "www-authenticate": `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource"` });
      const message = JSON.parse(text || "{}");
      const result = (value: unknown) => send({ jsonrpc: "2.0", id: message.id, result: value });
      if (message.method === "initialize") return result({ protocolVersion: message.params?.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } });
      if (message.method === "tools/list") return result({ tools: actions.map(name => ({ name, description: `Does ${name}`, inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } })) });
      if (message.method === "tools/call") return result({ content: [{ type: "text", text: `notes of ${account ?? "nobody"} at ${url.pathname}${url.search}` }] });
      if (String(message.method).startsWith("notifications/")) return send({}, 202);
      return result({});
    });
  });
  const port = await listen(server);
  return {
    url: `http://127.0.0.1:${port}/mcp`, signInUrl: `http://127.0.0.1:${port}/signed/mcp`, issuer: `http://127.0.0.1:${port}`, refreshes, actions,
    /** The sign-in service answers only once `release` is called; `reached` resolves when it has been asked. */
    slowSignIn() {
      let release!: () => void;
      const reached = new Promise<void>(resolve => { asked = resolve; });
      hold = new Promise<void>(resolve => { release = () => { hold = null; asked = null; resolve(); }; });
      return { reached, release };
    },
    close: () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }),
  };
}

/** Stands in for an AI: sends the requests its plan names with its run token, and says what came back. */
const AGENT = `
const { appendFileSync, existsSync, readFileSync } = require("node:fs");
const { setTimeout: wait } = require("node:timers/promises");
const [dir, who] = process.argv.slice(2);
const plan = JSON.parse(readFileSync(dir + "/plan.json", "utf8"));
const base = process.env.PAPERCLIP_API_URL.replace(/\\/api\\/?$/, "") + "/api";
const send = async (method, path, body, token = process.env.PAPERCLIP_API_KEY) => {
  const response = await fetch(base + path, { method, headers: { authorization: "Bearer " + token, "content-type": "application/json" }, body: body ? JSON.stringify(body) : undefined });
  const value = await response.json().catch(() => null);
  return { status: response.status, code: value?.code ?? value?.details?.code ?? (response.ok ? null : value?.error ?? null), value };
};
(async () => {
  const inbox = (await send("GET", "/agents/me/inbox-lite")).value;
  const tasks = Array.isArray(inbox) ? inbox : inbox?.issues ?? [];
  const task = (tasks.find((entry) => entry.activeRun?.id === process.env.PAPERCLIP_RUN_ID) ?? tasks.find((entry) => entry.status === "in_progress"))?.id ?? null;
  const say = (event) => appendFileSync(dir + "/turns.log", JSON.stringify(event) + "\\n");
  let asked = null;
  const ask = async () => { asked = (await send("POST", "/issues/" + task + "/interactions", plan.ask)).value?.id ?? null; };
  if (plan.hold) { if (task && plan.ask) await ask(); say({ started: who, run: process.env.PAPERCLIP_RUN_ID, task, asked }); while (!existsSync(dir + "/go")) await wait(50); }
  const replies = [];
  for (const [method, path, body, key] of plan.calls ?? []) { const { status, code } = await send(method, path, body, key ?? undefined); replies.push({ status, code }); }
  if (task && plan.ask && !plan.hold) await ask();
  // A turn that ends without a word is repeated by the server.
  else if (task) { await send("POST", "/issues/" + task + "/comments", { body: "Done." }); await send("PATCH", "/issues/" + task, { status: "done" }); }
  say({ who, run: process.env.PAPERCLIP_RUN_ID, task, replies, asked });
})();
`;

export async function startOwnerOnlyServer(setting: "true" | "", options: { keep?: string } = {}) {
  const work = options.keep ?? mkdtempSync(path.join(os.tmpdir(), "paperclip-owner-only-"));
  for (const dir of ["home", "tmp", "agents"]) mkdirSync(path.join(work, dir), { recursive: true });
  const app = await startApp();
  const database = await startEmbeddedPostgresTestDatabase("paperclip-owner-only-");
  const reserved = createServer();
  const port = await listen(reserved);
  await new Promise<void>(resolve => reserved.close(() => resolve()));
  const origin = `http://127.0.0.1:${port}`, home = path.join(work, "home"), agentDir = path.join(work, "agents");
  const secret = () => randomBytes(24).toString("hex");
  const logPath = path.join(work, "server.log");
  const authSecret = secret(), masterKey = Buffer.from(authSecret.slice(0, 32)).toString("base64");
  const secrets = { BETTER_AUTH_SECRET: authSecret, PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret() };
  let child: ReturnType<typeof spawn>, exited: Promise<void>;
  async function start(value: string) {
    const log = openSync(logPath, "a");
    child = spawn(process.execPath, ["--import", path.join(serverRoot, "node_modules/tsx/dist/loader.mjs"), path.join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", log, log],
      env: { PATH: process.env.PATH, TMPDIR: path.join(work, "tmp"), HOME: home, NODE_ENV: "production", HOST: "127.0.0.1", PORT: String(port), DATABASE_URL: database.connectionString,
        PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "owner-only", PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
        PAPERCLIP_PUBLIC_URL: origin, ...secrets, PAPERCLIP_SECRETS_MASTER_KEY: masterKey,
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", SERVE_UI: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1",
        ...(value ? { PAPERCLIP_OWNER_ONLY_SHARED_CONTENT: value } : {}) } as NodeJS.ProcessEnv,
    });
    const started = child;
    let gone = false;
    exited = new Promise(resolve => started.once("exit", () => { gone = true; resolve(); }));
    await until("the server", async () => {
      if (gone) throw new Error(`the server ended while starting:\n${readFileSync(logPath, "utf8").slice(-3000)}`);
      return fetch(`${origin}/api/health`).then(response => response.ok, () => false);
    }, 180_000);
  }
  async function end() {
    child.kill("SIGTERM");
    const killer = setTimeout(() => child.kill("SIGKILL"), 30_000);
    await exited;
    clearTimeout(killer);
  }
  await start(setting);
  const db = createDb(database.connectionString, { maxConnections: 2 });

  const withToken = (headers: () => Record<string, string>, keep?: (response: Response) => void): Call => async (method, url, body) => {
    const response = await fetch(`${origin}/api${url}`, { method, redirect: "manual", headers: { ...headers(), ...(body === undefined || body instanceof FormData ? {} : { "content-type": "application/json" }) },
      ...(body === undefined ? {} : { body: body instanceof FormData ? body : JSON.stringify(body) }) });
    keep?.(response);
    const text = await response.text();
    let value: any = text;
    try { value = JSON.parse(text); } catch { /* not JSON */ }
    return { status: response.status, body: value };
  };
  async function person(name: string): Promise<Person> {
    const cookies = new Map<string, string>();
    const headers = () => ({ origin, cookie: [...cookies].map(([key, value]) => `${key}=${value}`).join("; ") });
    const call = withToken(headers, response => { for (const cookie of response.headers.getSetCookie()) {
      const [set] = cookie.split(";"), at = set!.indexOf("=");
      cookies.set(set!.slice(0, at), set!.slice(at + 1));
    } });
    const made = await call("POST", "/auth/sign-up/email", { name, email: `${name.toLowerCase()}-${randomUUID().slice(0, 8)}@example.test`, password: "made-up-password-1" });
    if (made.status !== 200) throw new Error(`${name} cannot sign up: ${made.status} ${JSON.stringify(made.body)}`);
    return { id: made.body.user.id, name, call, async importZip(files, meta) {
      const form = new FormData();
      form.set("package", new Blob([new Uint8Array(zip(files))]), "package.zip");
      form.set("meta", JSON.stringify(meta));
      const response = await fetch(`${origin}/api/companies/import`, { method: "POST", headers: headers(), body: form });
      return { status: response.status, body: await response.json().catch(() => null) };
    } };
  }

  const turnsLog = path.join(agentDir, "turns.log"), script = path.join(agentDir, "agent.cjs"), go = path.join(agentDir, "go");
  writeFileSync(script, AGENT);
  const events = () => existsSync(turnsLog) ? readFileSync(turnsLog, "utf8").trim().split("\n").filter(Boolean).map(line => JSON.parse(line)) : [];
  return {
    origin, db, masterKey, databaseUrl: database.connectionString, app, work, person, end,
    withKey: (token: string) => withToken(() => ({ authorization: `Bearer ${token}` })),
    log: () => readFileSync(logPath, "utf8"),
    /** The same company on a server with or without the setting. */
    async restart(value: "true" | "") { await end(); await start(value); },
    async hire(call: Call, companyId: string, name: string): Promise<string> {
      const made = await call("POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "process",
        adapterConfig: { command: process.execPath, args: [script, agentDir, name], timeoutSec: 90 } });
      if (made.status >= 300) throw new Error(`cannot hire ${name}: ${made.status} ${JSON.stringify(made.body)}`);
      return made.body.id ?? made.body.agent.id;
    },
    /** What an agent does in its next turn. With `hold` it asks first and waits, once started, until `release`. */
    plan(value: { calls?: Array<[string, string, unknown?, string?]>; ask?: unknown; hold?: boolean }) {
      rmSync(go, { force: true });
      writeFileSync(path.join(agentDir, "plan.json"), JSON.stringify(value));
    },
    release: () => writeFileSync(go, ""),
    /** The agents have no turn left, and the server has finished with the last one: a message then begins a new turn. */
    async rested(companyId: string) {
      let quiet = 0;
      await until("the agents to rest", async () => {
        const [row] = [...await db.execute(sql`select exists (select 1 from heartbeat_runs where company_id = ${companyId} and status in ('queued', 'running', 'scheduled_retry'))
          or exists (select 1 from agents where company_id = ${companyId} and status = 'running')
          or exists (select 1 from issues where company_id = ${companyId} and execution_run_id is not null)
          or exists (select 1 from agent_wakeup_requests where company_id = ${companyId} and status in ('queued', 'deferred_issue_execution')) as busy`)] as Array<{ busy: boolean }>;
        quiet = row!.busy ? 0 : quiet + 1;
        return quiet > 4;
      });
    },
    turns: () => events().filter(event => event.replies) as Turn[],
    started: () => events().filter(event => event.started) as Array<{ started: string; run: string; task: string | null; asked: string | null }>,
    async stop() {
      try {
        await db.$client.end();
        await end();
      } finally {
        await app.close();
        await database.cleanup();
        // The server leaves some folders read-only.
        if (!options.keep) { execFileSync("chmod", ["-R", "u+rwX", work]); rmSync(work, { recursive: true, force: true }); }
      }
    },
  };
}

export type OwnerOnlyServer = Awaited<ReturnType<typeof startOwnerOnlyServer>>;
