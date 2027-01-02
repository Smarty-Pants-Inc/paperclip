import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork. A person asks for a file (ALPHA). The agent hands it over with register_deliverable, and the run itself saves "Prepared Spring.csv for
// this response." Then the person sends KIWI into the same turn. That note is no answer to ALPHA: however the turn ends, each message gets
// exactly one answer, and the file is made once.
// The real server as its own process, the real Runner and a real PostgreSQL. The person uses the HTTP routes. Only the model is scripted
// (tests/e2e/fixtures/chat-messages-in-a-row-codex.mjs, the provider of the browser flow chat-messages-in-a-row.fork.spec.ts).

const repoRoot = path.resolve(import.meta.dirname, "../../..");
// Runs where the Runner is built (scripts/run-vitest-stable-fork-native-suites.json).
const nativeIt = existsSync(defaultCapabilityRunnerdBinary()) ? it : it.skip;
type Comment = { id: string; body: string; authorAgentId: string | null };

describe("the note about a prepared file is no answer to the message that opened the run, on the real server (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let server: ChildProcess | undefined, lookup: Server | undefined;
  let work = "", base = "", companyId = "", chatId = "", cookie = "", env: NodeJS.ProcessEnv = {};

  async function api<T = any>(method: string, url: string, body?: unknown): Promise<T> {
    const res = await fetch(`${base}${url}`, { method, headers: { "content-type": "application/json", origin: base, cookie },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const set = res.headers.getSetCookie();
    if (set.length) cookie = set.map(value => value.split(";")[0]).join("; ");
    const text = await res.text();
    if (!res.ok) throw new Error(`${method} ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return (text ? JSON.parse(text) : null) as T;
  }
  const poll = (what: string, check: () => Promise<unknown>, timeout = 180_000) =>
    vi.waitFor(async () => { if (!await check().catch(() => false)) throw new Error(`timed out waiting for ${what}`); }, { timeout, interval: 300 });
  const comments = async () => { const list = await api(`GET`, `/api/issues/${chatId}/comments`); return (Array.isArray(list) ? list : list.items ?? list.comments) as Comment[]; };
  const files = (list: Comment[]) => list.filter(comment => comment.authorAgentId && comment.body === "Prepared Spring.csv for this response.").length;
  const answers = (list: Comment[], word: string) => list.filter(comment => comment.authorAgentId && comment.body.startsWith("Reply ") && comment.body.includes(word)).length;

  async function startServer() {
    const log = openSync(path.join(work, "server.log"), "a");
    server = spawn(process.execPath, ["--import", "./cli/node_modules/tsx/dist/loader.mjs", "--import", "./tests/e2e/fixtures/composer-stop-codex-loader.mjs", "server/src/index.ts"],
      { cwd: repoRoot, detached: true, stdio: ["ignore", log, log], env });
    await poll("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
  }
  /** Ends the server at once, as a crash does, together with its Runners (each names this server's address) and their providers. */
  async function endServer() {
    const ended = server;
    if (!ended?.pid) return;
    const exit = ended.exitCode !== null || ended.signalCode !== null ? Promise.resolve() : new Promise<void>(resolve => ended.once("exit", () => resolve()));
    try { process.kill(-ended.pid, "SIGKILL"); } catch { /* gone */ }
    await exit;
    const read = (pid: string, file: string) => { try { return readFileSync(`/proc/${pid}/${file}`, "utf8"); } catch { return ""; } };
    const all = readdirSync("/proc").filter(entry => /^\d+$/.test(entry));
    const runners = all.filter(pid => read(pid, "cmdline").includes(`${base.replace("http", "ws")}/api/runner/`));
    for (const pid of [...runners, ...all.filter(child => runners.includes(/^PPid:\s*(\d+)/m.exec(read(child, "status"))?.[1] ?? ""))])
      try { process.kill(Number(pid), "SIGKILL"); } catch { /* gone */ }
    server = undefined;
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-file-note-");
    work = mkdtempSync(path.join(os.tmpdir(), "paperclip-file-note-server-"));
    // The scripted provider asks which message a steered text is, and whether the file and KIWI are there already. It reads nothing else.
    lookup = createServer((incoming, outgoing) => {
      const text = new URL(incoming.url ?? "/", "http://127.0.0.1").searchParams.get("text") ?? "";
      void comments().catch(() => []).then(list => outgoing.setHeader("content-type", "application/json").end(JSON.stringify({ filed: files(list) > 0, waiting: list.some(comment => !comment.authorAgentId && comment.body.includes("KIWI")), opening: [...list].reverse().find(comment => !comment.authorAgentId && /CHAT-ROWS/.test(comment.body))?.body ?? "",
        id: list.find(comment => text && !comment.authorAgentId && text.startsWith(comment.body))?.id ?? null })));
    });
    await new Promise<void>(resolve => lookup!.listen(0, "127.0.0.1", resolve));
    const probe = createServer();
    await new Promise<void>(resolve => probe.listen(0, "127.0.0.1", resolve));
    const port = (probe.address() as AddressInfo).port;
    await new Promise(resolve => probe.close(resolve));
    base = `http://127.0.0.1:${port}`;
    const provider = path.join(work, "codex"), home = path.join(work, "home"), codexHome = path.join(work, "codex-home");
    for (const dir of [home, codexHome]) mkdirSync(dir, { recursive: true });
    writeFileSync(provider, `#!/bin/sh\nCHAT_ROWS_LOOKUP='http://127.0.0.1:${(lookup.address() as AddressInfo).port}/' exec '${process.execPath}' '${path.join(repoRoot, "tests/e2e/fixtures/chat-messages-in-a-row-codex.mjs")}' "$@"\n`);
    chmodSync(provider, 0o755);
    const secret = () => randomBytes(24).toString("hex");
    env = { ...process.env, NODE_ENV: "test", TMPDIR: work, PORT: String(port), DATABASE_URL: database.connectionString, PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "file-note",
      PAPERCLIP_CONFIG: path.join(home, "instances/file-note/config.json"), SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_API_URL: base, PAPERCLIP_PUBLIC_URL: base, PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_BIND: "loopback",
      PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_TELEMETRY_DISABLED: "1", BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(),
      PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), PAPERCLIP_STOP_CODEX_COMMAND: provider, CODEX_HOME: codexHome,
      OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_RUNNER_BINARY: defaultCapabilityRunnerdBinary() };
    await startServer();
    await api("POST", "/api/auth/sign-up/email", { name: "Avery Example", email: "avery@example.test", password: "avery-made-up-password" });
    await api("POST", "/api/bootstrap/claim", {});
    await api("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
    companyId = (await api("POST", "/api/companies", { name: "Made-up company" })).id;
  }, 600_000);

  afterAll(async () => {
    await endServer();
    if (lookup) await new Promise(resolve => lookup!.close(resolve));
    await database?.cleanup();
  }, 120_000);

  nativeIt.each([
    ["the final names nobody", "CHAT-ROWS-FILE-NOBODY"],
    ["the turn fails without a final", "CHAT-ROWS-FILE-FAILS"],
    ["the server and the Runner are lost before the file, the run goes on in a second turn, and its final names only KIWI", "CHAT-ROWS-SERVER-LOST"],
    ["the same loss, and the agent answers both as it was told", "CHAT-ROWS-SERVER-LOST-BOTH"],
    ["the same loss, and the second turn fails while KIWI waits", "CHAT-ROWS-SERVER-LOST-FAILS"],
    ["the same loss, and the second turn answers and then fails while KIWI waits", "CHAT-ROWS-SERVER-LOST-ANSWERED"],
  ])("both messages get one answer each, and the file is made once: %s", async (_what, marker) => {
    const agent = await api("POST", `/api/companies/${companyId}/agents`, { name: `Agent ${marker.replace("CHAT-ROWS-", "")}`, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    chatId = (await api("POST", `/api/companies/${companyId}/chats/${agent.id}`, {})).id;
    const say = (body: string) => api("POST", `/api/issues/${chatId}/comments`, { body, clientRequestId: randomUUID() });
    const live = () => api<Array<{ id: string; status: string }>>("GET", `/api/issues/${chatId}/live-runs`);
    await say(`Please make a table of the beds, and reply with the word ALPHA. ${marker}`);
    if (marker.includes("SERVER-LOST")) {
      await poll("the turn to work", async () => { const run = (await live()).find(row => row.status === "running");
        return run && JSON.stringify(await api("GET", `/api/heartbeat-runs/${run.id}/events`)).includes("Working on it."); });
      await endServer();
      await startServer();
    }
    await poll("the file", async () => files(await comments()) > 0, 300_000);
    await say("Also reply with the word KIWI.");
    let quiet = 0;
    await poll("the chat to come to rest", async () => {
      const list = await comments(), queue = await api("GET", `/api/issues/${chatId}/queued-comments`);
      quiet = answers(list, "KIWI") > 0 && !(await live()).length && !(queue.entries ?? []).length ? quiet + 1 : 0;
      return quiet >= 10;
    }, 240_000);
    const list = await comments();
    // Nor does a turn start that has nothing left to answer. Only a failed turn whose answer was saved still gets its one automatic retry.
    const idle = marker.endsWith("ANSWERED") ? expect.any(Number) : 0;
    expect({ ALPHA: answers(list, "ALPHA"), KIWI: answers(list, "KIWI"), files: files(list), idle: answers(list, "nothing named") }).toEqual({ ALPHA: 1, KIWI: 1, files: 1, idle });
  }, 600_000);
});
