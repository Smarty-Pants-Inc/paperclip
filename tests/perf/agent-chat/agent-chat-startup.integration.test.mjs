// Black-box checks of this folder's browser spec: real Paperclip servers, Postgres and Chromium.
// A pass-through proxy sits in front of each server, so a check can drop one call or serve a page that regressed.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { createServer, request as httpRequest } from "node:http";
import { connect as connectTcp, createServer as createTcpServer } from "node:net";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { freePort, host, listen, startPostgres, temporaryFolder } from "./test-support.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const tsx = join(root, "server/node_modules/.bin/tsx");
const secret = () => randomBytes(32).toString("hex");

async function run(command, args, env, options = {}) {
  const proc = spawn(command, args, { cwd: root, env, timeout: 300_000, ...options });
  let output = "";
  for (const stream of [proc.stdout, proc.stderr]) stream.on("data", chunk => { output += chunk; });
  const [code, signal] = await once(proc, "close");
  assert.equal(signal, null);
  return { code, output };
}

async function startProxy(port, cleanup) {
  const state = { drop: null, dropResponse: null, script: null, requests: [] };
  const server = createServer((req, res) => {
    state.requests.push(`${req.method} ${req.url}`);
    if (state.drop?.(req)) { req.socket.destroy(); return; }
    if (req.url === "/regression.js") { res.setHeader("Content-Type", "text/javascript"); res.end(state.script); return; }
    const headers = { ...req.headers };
    if (headers.origin === origin) headers.origin = `http://${host}:${port}`; // The server trusts only its own port.
    const page = state.script && req.headers["sec-fetch-dest"] === "document";
    if (page) delete headers["accept-encoding"];
    const upstream = httpRequest({ host, port, method: req.method, path: req.url, headers }, async reply => {
      if (state.dropResponse?.(req, reply)) { reply.resume(); res.destroy(); return; }
      if (!page) { res.writeHead(reply.statusCode, reply.headers); reply.pipe(res); return; }
      let html = "";
      for await (const chunk of reply) html += chunk;
      const { "content-length": _length, ...kept } = reply.headers;
      res.writeHead(reply.statusCode, kept);
      res.end(html.replace("</head>", '<script type="module" src="/regression.js"></script></head>'));
    });
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  });
  server.on("upgrade", (req, socket, head) => {
    const upstream = connectTcp(port, host, () => {
      upstream.write(`${req.method} ${req.url} HTTP/1.1\r\n${req.rawHeaders.map((v, i) => i % 2 ? `${v}\r\n` : `${v}: `).join("")}\r\n`);
      upstream.write(head); socket.pipe(upstream).pipe(socket);
    });
    upstream.on("error", () => socket.destroy()); socket.on("error", () => upstream.destroy());
  });
  cleanup.defer(() => { server.closeAllConnections(); server.close(); });
  const origin = `http://${host}:${await listen(server)}`;
  return { origin, state };
}

// Start the server the way the README does. Each line it logs is the signal to ask for its health again. Its proxy starts once it is ready.
async function startServer(dir, name, mode, databaseUrl, cleanup) {
  const port = await freePort(), home = join(dir, name);
  mkdirSync(home);
  const proc = spawn(tsx, ["src/index.ts"], { cwd: join(root, "server"), env: {
    PATH: process.env.PATH, HOME: home, PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "perf", NODE_ENV: "production",
    PORT: String(port), SERVE_UI: "true", PAPERCLIP_BIND: "loopback", PAPERCLIP_PUBLIC_URL: `http://${host}:${port}`,
    PAPERCLIP_DEPLOYMENT_MODE: mode, PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_OPEN_ON_LISTEN: "false",
    PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true", DATABASE_URL: databaseUrl,
    BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(),
  } });
  const closed = once(proc, "close"); // Rejects if tsx is missing.
  cleanup.defer(async () => { proc.kill(); await closed.catch(() => {}); });
  await new Promise((resolve, reject) => {
    const probe = () => fetch(`http://${host}:${port}/api/health`).then(reply => { if (reply.ok) resolve(); }, () => {});
    proc.stdout.on("data", probe); proc.stderr.on("data", probe);
    closed.then(() => reject(new Error(`The ${mode} server stopped before it was ready`)), reject);
  });
  return startProxy(port, cleanup);
}

const browserSpec = "agent chat startup browser spec";

// Run the browser spec's checks in a process of their own, without `node` on its PATH, so the server's tsx stops at once.
test("a server that stops before it is ready fails the run and leaves no listener", async t => {
  const dir = temporaryFolder("chat-exit-");
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // A run that hangs is stopped after a minute, and says what kept it open.
  const onStop = "data:text/javascript,process.once('SIGTERM',()=>console.log('Kept open by',...process.getActiveResourcesInfo()))";
  const { output } = await run(process.execPath, ["--import", onStop, "--test-reporter=tap", `--test-name-pattern=^${browserSpec}$`,
    fileURLToPath(import.meta.url)], { PATH: dir, HOME: dir, TMPDIR: dir }, { timeout: 60_000 });
  assert.deepEqual({ failed: output.includes(`not ok 1 - ${browserSpec}`), namesCause: output.includes("server stopped before it was ready"),
    keptOpenBy: /Kept open by (.*)/.exec(output)?.[1], files: readdirSync(dir) },
  { failed: true, namesCause: true, keptOpenBy: undefined, files: [] });
});

test(browserSpec, { timeout: 1_200_000 }, async t => {
  assert.ok(["server/ui-dist", "ui/dist"].some(path => existsSync(join(root, path, "index.html"))), "Build the UI first");
  const dir = temporaryFolder("agent-chat-startup-test-"), cleanup = new AsyncDisposableStack();
  t.after(() => cleanup.disposeAsync()); // Runs every step, newest first, even after one fails.
  cleanup.defer(() => rmSync(dir, { recursive: true, force: true }));
  const db = await startPostgres(dir);
  cleanup.defer(db.stop);
  const admin = db.connect("postgres");
  await admin.unsafe("create database open_test");
  const open = await startServer(dir, "open", "local_trusted", db.url("open_test"), cleanup);
  const openDb = db.connect("open_test");

  // Postgres sends this warning to the client that writes the messages.
  const notice = `made-up-${randomUUID()}`;
  await openDb.unsafe(`
    create function warn_writer() returns trigger language plpgsql as $$ begin raise warning '${notice}'; return null; end $$;
    create trigger warn_writer after insert on issue_comments for each statement execute function warn_writer();`);

  const common = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir, PLAYWRIGHT_BROWSERS_PATH: process.env.PLAYWRIGHT_BROWSERS_PATH ?? "",
    PAPERCLIP_CHAT_PERF_MESSAGES: "100" };
  if (!common.PLAYWRIGHT_BROWSERS_PATH) common.PLAYWRIGHT_BROWSERS_PATH = join(process.env.HOME, ".cache/ms-playwright");
  const seedFile = join(dir, "open.json");
  // The signal stops a browser run that is still going at this test's time limit.
  const spec = (title, env = {}) => run(join(root, "node_modules/.bin/playwright"), ["test", "--config", "tests/perf/agent-chat/playwright.config.ts",
    "--project=desktop", `--output=${join(dir, "playwright")}`, "-g", title], { ...common, PAPERCLIP_ISSUE_PERF_BASE_URL: open.origin,
    PAPERCLIP_CHAT_PERF_DATABASE_URL: db.url("open_test"), PAPERCLIP_CHAT_PERF_SEED_FILE: seedFile, ...env }, { signal: t.signal });
  const count = async (sql, table) => (await sql.unsafe(`select count(*)::int as n from ${table}`))[0].n;

  // Each address passes a check of its host name alone. Only the port of the decoy is the same as the database's.
  let decoyConnections = 0;
  const decoy = createTcpServer(socket => { decoyConnections++; socket.destroy(); });
  await listen(decoy, "127.0.0.2", db.port);
  cleanup.defer(() => decoy.close());

  const redirected = `${db.url("open_test")}?host=127.0.0.2`;
  async function expectNoSpecWrite(value) {
    const before = await count(openDb, "companies"), start = open.state.requests.length, connections = decoyConnections;
    const { code, output } = await spec("cold long chat", { PAPERCLIP_CHAT_PERF_DATABASE_URL: value });
    assert.ok(code > 0);
    const writes = open.state.requests.slice(start).filter(call => !/^(GET|HEAD|OPTIONS) /.test(call));
    assert.deepEqual({ writes: writes.length, connections: decoyConnections - connections, companies: await count(openDb, "companies") - before,
      namesSetting: output.includes("PAPERCLIP_CHAT_PERF_DATABASE_URL"), printsValue: !!value && output.includes(value), printsPassword: output.includes(db.password) },
    { writes: 0, connections: 0, companies: 0, namesSetting: true, printsValue: false, printsPassword: false });
  }
  await t.test("the browser spec refuses ?host= before any write", () => expectNoSpecWrite(redirected));
  await t.test("without a saved chat the browser spec needs a database before any write", () => expectNoSpecWrite(undefined));

  const local = db.url("open_test");
  for (const [reason, value] of Object.entries({
    "a name that does not end in _test": db.url("postgres"),
    "another host": local.replace(host, "outside.invalid"),
    "a malformed address": local.replace(String(db.port), "bad-port"),
  })) await t.test(`the browser spec refuses ${reason} before any write`, () => expectNoSpecWrite(value));

  await t.test("the browser spec seeds without printing a database notice", async () => {
    const { code, output } = await spec("older comment link");
    assert.deepEqual({ code, passed: /1 passed/.test(output), printsNotice: output.includes(notice) }, { code: 0, passed: true, printsNotice: false });
  });

  await t.test("even with a saved chat the browser spec refuses ?host= before any write", () => expectNoSpecWrite(redirected));

  for (const title of ["cold long chat", "older comment link"]) await t.test(`a full-history read with an empty query fails "${title}"`, async () => {
    const path = `/api/issues/${JSON.parse(readFileSync(seedFile, "utf8")).issue.id}/comments?`;
    open.state.script = `fetch("${path}");`;
    open.state.requests.length = 0;
    const { code, output } = await spec(title);
    open.state.script = null;
    assert.ok(open.state.requests.includes(`GET ${path}`), "The page did not send the request");
    // The failed assertion lists the reads it refused. Another failed check would not name this path.
    assert.deepEqual({ failed: code > 0, namesRead: output.includes(`"${path}"`) }, { failed: true, namesRead: true });
  });

  await t.test("a dropped reply prints no agent key, and the key is revoked", async () => {
    let authorization;
    open.state.drop = req => {
      if (req.method !== "POST" || !req.headers.authorization) return false;
      authorization = req.headers.authorization;
      return true;
    };
    const { code, output } = await spec("live updates keep");
    open.state.drop = null;
    assert.ok(code > 0);
    assert.ok(authorization?.startsWith("Bearer "), "The dropped call carried no key");
    const [{ n }] = await openDb`select count(*)::int as n from agent_api_keys where revoked_at is null`;
    assert.deepEqual({ printsKey: output.includes(authorization.slice(7)), liveKeys: n }, { printsKey: false, liveKeys: 0 });
  });

  await t.test("a lost 201 response from key creation still leaves the new key revoked", async () => {
    const before = await count(openDb, "agent_api_keys");
    let dropped = false;
    open.state.dropResponse = (req, reply) => {
      if (req.method !== "POST" || !/^\/api\/agents\/[^/]+\/keys$/.test(req.url) || reply.statusCode !== 201) return false;
      dropped = true;
      return true;
    };
    const { code, output } = await spec("live updates keep");
    open.state.dropResponse = null;
    const [{ live }] = await openDb`select count(*)::int as live from agent_api_keys where revoked_at is null`;
    assert.deepEqual({ dropped, failed: code > 0, namesStep: output.includes("Create key: no response"),
      created: await count(openDb, "agent_api_keys") - before, live },
    { dropped: true, failed: true, namesStep: true, created: 1, live: 0 });
  });
});
