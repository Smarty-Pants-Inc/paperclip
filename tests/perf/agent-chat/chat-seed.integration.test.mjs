// Black-box checks of this folder's seed command and browser spec: real Paperclip servers, Postgres and Chromium.
// A pass-through proxy sits in front of each server, so a check can drop one call or serve a page that regressed.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, readFileSync, rmSync, statSync } from "node:fs";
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

async function startProxy(port) {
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
  const origin = `http://${host}:${await listen(server)}`;
  return { origin, state, stop: () => { server.closeAllConnections(); server.close(); } };
}

// Start the server the way the README does. Each line it logs is the signal to ask for its health again.
async function startServer(dir, name, mode, databaseUrl) {
  const port = await freePort(), proxy = await startProxy(port), home = join(dir, name);
  mkdirSync(home);
  const proc = spawn(tsx, ["src/index.ts"], { cwd: join(root, "server"), env: {
    PATH: process.env.PATH, HOME: home, PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "perf", NODE_ENV: "production",
    PORT: String(port), SERVE_UI: "true", PAPERCLIP_BIND: "loopback", PAPERCLIP_PUBLIC_URL: `http://${host}:${port}`,
    PAPERCLIP_DEPLOYMENT_MODE: mode, PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_OPEN_ON_LISTEN: "false",
    PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true", DATABASE_URL: databaseUrl,
    BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(),
  } });
  const closed = once(proc, "close");
  await new Promise((resolve, reject) => {
    const probe = () => fetch(`http://${host}:${port}/api/health`).then(reply => { if (reply.ok) resolve(); }, () => {});
    proc.stdout.on("data", probe); proc.stderr.on("data", probe);
    void closed.then(() => reject(new Error(`The ${mode} server stopped before it was ready`)));
  });
  return { ...proxy, stop: async () => { proxy.stop(); proc.kill(); await closed; } };
}

test("chat seed and browser spec", { timeout: 1_200_000 }, async t => {
  assert.ok(["server/ui-dist", "ui/dist"].some(path => existsSync(join(root, path, "index.html"))), "Build the UI first (README, step 2)");
  const dir = temporaryFolder("chat-seed-test-"), cleanup = [];
  t.after(async () => {
    for (const close of cleanup.reverse()) await close();
    rmSync(dir, { recursive: true, force: true });
  });
  const db = await startPostgres(dir);
  cleanup.push(db.stop);
  const admin = db.connect("postgres");
  for (const name of ["open_test", "signed_in_test"]) await admin.unsafe(`create database ${name}`);
  const [open, signedIn] = await Promise.all([
    startServer(dir, "open", "local_trusted", db.url("open_test")),
    startServer(dir, "signed-in", "authenticated", db.url("signed_in_test")),
  ]);
  cleanup.push(open.stop, signedIn.stop);
  const openDb = db.connect("open_test"), signedInDb = db.connect("signed_in_test");

  // Postgres sends this warning to the client that writes the messages.
  const notice = `made-up-${randomUUID()}`;
  for (const sql of [openDb, signedInDb]) await sql.unsafe(`
    create function warn_writer() returns trigger language plpgsql as $$ begin raise warning '${notice}'; return null; end $$;
    create trigger warn_writer after insert on issue_comments for each statement execute function warn_writer();`);

  const common = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir, PLAYWRIGHT_BROWSERS_PATH: process.env.PLAYWRIGHT_BROWSERS_PATH ?? "",
    PAPERCLIP_CHAT_PERF_MESSAGES: "100" };
  if (!common.PLAYWRIGHT_BROWSERS_PATH) common.PLAYWRIGHT_BROWSERS_PATH = join(process.env.HOME, ".cache/ms-playwright");
  const seedFile = join(dir, "open.json");
  const spec = (title, env = {}) => run(join(root, "node_modules/.bin/playwright"), ["test", "--config", "tests/perf/agent-chat/playwright.config.ts",
    "--project=desktop", `--output=${join(dir, "playwright")}`, "-g", title], { ...common, PAPERCLIP_ISSUE_PERF_BASE_URL: open.origin,
    PAPERCLIP_CHAT_PERF_DATABASE_URL: db.url("open_test"), PAPERCLIP_CHAT_PERF_SEED_FILE: seedFile, ...env });
  const jar = join(dir, "board.jar");
  const seed = (env = {}) => run(tsx, ["tests/perf/agent-chat/seed-chat.ts"], { ...common, PAPERCLIP_ISSUE_PERF_BASE_URL: signedIn.origin,
    PAPERCLIP_CHAT_PERF_DATABASE_URL: db.url("signed_in_test"), PAPERCLIP_CHAT_PERF_SEED_FILE: join(dir, "signed-in.json"),
    PAPERCLIP_OPEN_TIMER_COOKIE_JAR: jar, ...env });
  const count = async (sql, table) => (await sql.unsafe(`select count(*)::int as n from ${table}`))[0].n;

  // Sign-up needs a new user each time. Skip foreign keys: the fixture's rows name that user.
  const forgetUser = async () => {
    await signedInDb.unsafe(`begin; set local session_replication_role = replica;
      delete from instance_user_roles; delete from session; delete from account; delete from "user"; commit;`);
    rmSync(join(dir, "signed-in.json"), { force: true });
  };

  // Each address passes a check of its host name alone. Only the port of the decoy is the same as the database's.
  let decoyConnections = 0;
  const decoy = createTcpServer(socket => { decoyConnections++; socket.destroy(); });
  await listen(decoy, "127.0.0.2", db.port);
  cleanup.push(() => decoy.close());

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

  await t.test("a dropped seed call prints no session cookie", async () => {
    let cookie;
    signedIn.state.drop = req => {
      if (req.method !== "PATCH") return false;
      cookie = req.headers.cookie;
      return true;
    };
    const { code, output } = await seed();
    signedIn.state.drop = null;
    assert.ok(code > 0);
    assert.ok(cookie?.includes("="), "The dropped call carried no cookie");
    assert.equal(output.includes(cookie.slice(cookie.indexOf("=") + 1)), false, "The output holds the session cookie");
  });

  await t.test("the seed command signs in on an authenticated server and saves a chat the session can read", async () => {
    await forgetUser();
    const { code, output } = await seed();
    assert.equal(code, 0);
    assert.ok(/^chat path: \/\w+\/chats\/[\w-]+$/m.test(output), "Missing chat path");
    assert.deepEqual({ printsNotice: output.includes(notice), printsPassword: output.includes(db.password) }, { printsNotice: false, printsPassword: false });
    assert.equal(statSync(jar).mode & 0o777, 0o600);
    const cookies = readFileSync(jar, "utf8").trim().split("\n").map(line => line.split("\t"));
    const { issue } = JSON.parse(readFileSync(join(dir, "signed-in.json"), "utf8"));
    const url = `${signedIn.origin}/api/issues/${issue.id}`;
    assert.equal((await fetch(url, { headers: { cookie: cookies.map(c => `${c[5]}=${c[6]}`).join("; ") } })).status, 200);
    assert.notEqual((await fetch(url)).status, 200);
  });

  const local = db.url("signed_in_test");
  for (const [reason, value] of Object.entries({
    "a database in the query": `${db.url("other_test")}?database=signed_in_test`,
    "a host in the query": `${local}?host=127.0.0.2`,
    "a name that does not end in _test": db.url("postgres"),
    "another host": local.replace(host, "outside.invalid"),
    "a malformed address": local.replace(String(db.port), "bad-port"),
  })) await t.test(`the seed command refuses ${reason} before any write`, async () => {
    await forgetUser();
    const calls = signedIn.state.requests.length, connections = decoyConnections;
    const { code, output } = await seed({ PAPERCLIP_CHAT_PERF_DATABASE_URL: value });
    const roles = await count(signedInDb, "instance_user_roles");
    assert.ok(code > 0);
    assert.deepEqual({ calls: signedIn.state.requests.length - calls, connections: decoyConnections - connections, roles, namesSetting: output.includes("PAPERCLIP_CHAT_PERF_DATABASE_URL"),
      printsValue: output.includes(value), printsPassword: output.includes(db.password) },
    { calls: 0, connections: 0, roles: 0, namesSetting: true, printsValue: false, printsPassword: false });
  });

  await t.test("the seed command refuses a server that is not on loopback", async () => {
    const value = "http://outside.invalid:3199";
    const { code, output } = await seed({ PAPERCLIP_ISSUE_PERF_BASE_URL: value });
    assert.ok(code > 0);
    assert.deepEqual({ namesSetting: output.includes("PAPERCLIP_ISSUE_PERF_BASE_URL"), printsValue: output.includes(value) }, { namesSetting: true, printsValue: false });
  });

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
