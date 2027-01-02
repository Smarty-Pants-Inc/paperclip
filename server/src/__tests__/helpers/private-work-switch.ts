import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { sql, type SQL } from "drizzle-orm";
import { expect } from "vitest";
import { type createDb } from "@paperclipai/db";


const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));
export const STARTUP_DEADLINE_MS = 180_000;
export const REFUSED = { status: 403, code: "settings_operator_managed" };

export async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
  const port = (reservation.address() as AddressInfo).port;
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  return port;
}

/** The real server, started as a child process on a loopback port, signed in to by cookie. */
export async function startServerProcess(databaseUrl: string, home: string, port: number, hiddenSettings?: string, extra: Record<string, string> = {},
  launch: (command: string[], env: Record<string, string | undefined>) => string[] = (command) => command) {
  const origin = `http://127.0.0.1:${port}`;
  const configPath = join(home, "config.json");
  await writeFile(configPath, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: databaseUrl, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
    logging: { mode: "file", logDir: join(home, "logs") },
    server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    auth: { baseUrlMode: "explicit", publicBaseUrl: origin, disableSignUp: false },
    storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  const env: Record<string, string | undefined> = {
    ...extra,
    PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
    PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "private-work-switch",
    PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"),
    DATABASE_URL: databaseUrl, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_API_URL: origin, PAPERCLIP_ALLOWED_HOSTNAMES: "127.0.0.1",
    PAPERCLIP_AGENT_JWT_SECRET: "private-work-switch-agent-jwt", BETTER_AUTH_SECRET: "private-work-switch-better-auth-secret",
    PAPERCLIP_DECISION_SIGNING_SECRET: "private-work-switch-decision-signing-secret-0000",
    PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: "private-work-switch-tool-action", PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
    PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
    PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
    ...(hiddenSettings === undefined ? {} : { PAPERCLIP_HIDDEN_SETTINGS: hiddenSettings }),
  };
  const [program, ...args] = launch([process.execPath, "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], env);
  const child: ChildProcess = spawn(program!, args, { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env: env as NodeJS.ProcessEnv });
  const output: string[] = [];
  // Every line the server process writes, as written: its HTTP log is part of it.
  const log: string[] = [];
  const logReaders = new Set<() => void>();
  let exited = false;
  const exit = new Promise<void>((resolve) => child.once("exit", () => { exited = true; resolve(); }));
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`The server did not finish starting by the deadline:\n${output.slice(-40).join("\n")}`)), STARTUP_DEADLINE_MS);
    void exit.then(() => { clearTimeout(timer); reject(new Error(`The server exited while starting:\n${output.slice(-40).join("\n")}`)); });
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", (text) => {
        log.push(text);
        for (const read of logReaders) read();
        let msg = text;
        try { msg = String((JSON.parse(text) as { msg?: unknown }).msg ?? ""); } catch { /* a plain line */ }
        output.push(msg.slice(0, 300));
        if (output.length > 200) output.shift();
        if (msg.startsWith("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
      });
    }
  });
  return {
    log,
    child,
    exit,
    /** The first line from `from` on that `matches`, once the server has written it; one deadline. */
    readLog(from: number, matches: (line: string) => boolean, deadlineMs = 30_000) {
      return new Promise<string>((resolve, reject) => {
        const timer = setTimeout(() => { logReaders.delete(read); reject(new Error("The server wrote no such line by the deadline")); }, deadlineMs);
        const read = () => {
          const line = log.slice(from).find(matches);
          if (line === undefined) return;
          clearTimeout(timer);
          logReaders.delete(read);
          resolve(line);
        };
        logReaders.add(read);
        read();
      });
    },
    async api(cookie: string | null, method: string, path: string, body?: unknown, headers: Record<string, string> = {}) {
      const response = await fetch(`${origin}/api${path}`, {
        method,
        headers: { origin, ...headers, ...(cookie ? { cookie } : {}), ...(body === undefined ? {} : { "content-type": "application/json" }) },
        body: body === undefined ? undefined : JSON.stringify(body),
        redirect: "manual",
      });
      const text = await response.text();
      let json: unknown = null;
      try { json = JSON.parse(text); } catch { json = text; }
      return { status: response.status, body: json as Record<string, any>, setCookie: response.headers.getSetCookie() };
    },
    async stop() {
      if (exited) return;
      child.kill("SIGTERM");
      await exit;
    },
  };
}
export type ServerProcess = Awaited<ReturnType<typeof startServerProcess>>;

export type Api = (method: string, path: string, body?: unknown) => ReturnType<ServerProcess["api"]>;
export async function signUp(server: ServerProcess, name: string, password: string = randomUUID()) {
  const signedUp = await server.api(null, "POST", "/auth/sign-up/email",
    { name: `Test ${name}`, email: `${name}-${randomUUID().slice(0, 8)}@example.test`, password });
  expect(signedUp.status, JSON.stringify(signedUp.body)).toBe(200);
  const cookie = signedUp.setCookie.map((value) => value.split(";")[0]).join("; ");
  return { id: signedUp.body.user.id as string, cookie, email: signedUp.body.user.email as string };
}
export const expectRefused = (result: { status: number; body: Record<string, any> }) => {
  expect(result.status, JSON.stringify(result.body)).toBe(REFUSED.status);
  expect(result.body.code).toBe(REFUSED.code);
};
export async function acceptPlan(ada: Api, id: string) {
  const path = `/issues/${id}`;
  const plan = await ada("PUT", `${path}/documents/plan`, { format: "markdown", body: "Write it, then publish it." });
  expect(plan.status, JSON.stringify(plan.body)).toBe(201);
  const card = await ada("POST", `${path}/interactions`, {
    kind: "request_confirmation",
    payload: { version: 1, prompt: "Accept this plan?", target: {
      type: "issue_document", issueId: id, key: "plan", documentId: plan.body.id, revisionId: plan.body.latestRevisionId,
    } },
  });
  expect(card.status, JSON.stringify(card.body)).toBe(201);
  const accepted = await ada("POST", `${path}/interactions/${card.body.id}/accept`, {});
  expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);
  return { endpoint: `${path}/accepted-plan-decompositions`, revisionId: plan.body.latestRevisionId as string };
}

// Stop a real request on its next database lock, on a separate connection.
export async function hold(db: ReturnType<typeof createDb>, lock: SQL) {
  let release!: () => void;
  const released = new Promise<void>((resolve) => { release = resolve; });
  let pid = 0;
  let held!: () => void;
  const holding = new Promise<void>((resolve) => { held = resolve; });
  const done = db.transaction(async (tx) => {
    const [row] = await tx.execute(sql`select pg_backend_pid() as pid`);
    await tx.execute(lock);
    pid = Number((row as { pid: number }).pid);
    held();
    await released;
  });
  await Promise.race([holding, done]);
  return { pid, release: async () => { release(); await done; } };
}
/**
 * Reads the database until `holds` answers true, under one deadline that ends before the case's own: Postgres sends
 * no event when a session waits on a lock.
 */
export const untilDatabase = async (what: string, holds: () => Promise<boolean>, deadlineMs = 20_000) => {
  const deadline = Date.now() + deadlineMs;
  while (!(await holds())) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting until ${what}`);
  }
};

export async function waitForBlocker(db: ReturnType<typeof createDb>, pid: number, except = 0, answered?: () => boolean) {
  let waiting = 0;
  await untilDatabase("a second session waits on " + pid, async () => {
    const [row] = await db.execute(sql`select pid from pg_stat_activity
      where pid <> ${except} and ${pid} = any(pg_blocking_pids(pid))`);
    waiting = Number(row?.pid);
    return Boolean(waiting || answered?.());
  });
  return waiting;
}

export async function requestLog(server: ServerProcess, from: number, method: string, path: string, status: number) {
  return JSON.parse(await server.readLog(from, line => {
    try {
      const entry = JSON.parse(line);
      return entry.req?.method === method && entry.req?.url === "/api" + path && entry.res?.statusCode === status;
    } catch { return false; }
  }));
}

// Raise a real database error containing the attempted text, only for the rows named by this case.
export async function withFailures(db: ReturnType<typeof createDb>, run: (marker: string) => Promise<void>) {
  const marker = "fail-" + randomUUID();
  await db.transaction(async tx => {
    await tx.execute(sql.raw(`create function fail_test_write() returns trigger language plpgsql as $$
      begin
        if position('${marker}' in row_to_json(new)::text) > 0 then
          raise exception 'cannot save %', '${marker}' using errcode = 'P0707';
        end if;
        return new;
      end $$`));
    for (const table of ["issues", "projects", "channels"]) {
      await tx.execute(sql`create trigger fail_test before insert or update on ${sql.identifier(table)}
        for each row execute function fail_test_write()`);
    }
  });
  try { await run(marker); }
  finally { await db.execute(sql`drop function fail_test_write() cascade`); }
}

// A job and an event use the SDK's actual error propagation, not the synchronous action response.
export async function installReporter(api: Api, home: string, name: string, companyId: string, projectId: string, actorUserId: string, agentId: string, title: string) {
  const root = join(home, name);
  await mkdir(root);
  await writeFile(join(root, "package.json"), JSON.stringify({
    name, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
  }));
  const manifest = {
    id: name, apiVersion: 1, version: "1.0.0", displayName: "Reports", description: "File reports",
    author: "Example", categories: ["automation"], entrypoints: { worker: "./worker.js" },
    capabilities: ["issues.create", "events.subscribe", "jobs.schedule", "agent.sessions.create", "agent.sessions.send"],
    jobs: ["report", "background", "session"].map(jobKey => ({ jobKey, displayName: jobKey, schedule: "0 0 1 1 *" })),
  };
  await writeFile(join(root, "manifest.js"), "export default " + JSON.stringify(manifest));
  const sdk = new URL("../../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url);
  await writeFile(join(root, "worker.js"), `
    import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
    runWorker(definePlugin({ async setup(ctx) {
      const file = () => ctx.issues.create(${JSON.stringify({ companyId, projectId, title, actor: { actorUserId } })});
      ctx.jobs.register("report", async () => {
        ctx.logger.error("Mailbox is full", { eventType: "mail.received", mailbox: "orders" });
        try { await file(); }
        catch (err) {
          ctx.logger.warn("Report write failed", {
            receivedTitle: err.message.includes(${JSON.stringify(title)}), details: [{ reason: err.message }],
          });
          throw err;
        }
      });
      ctx.jobs.register("background", async () => { void file(); });
      ctx.jobs.register("session", async () => {
        const company = ${JSON.stringify(companyId)};
        const session = await ctx.agents.sessions.create(${JSON.stringify(agentId)}, company, { reason: "Discuss a report" });
        let filed = false;
        await ctx.agents.sessions.sendMessage(session.sessionId, company, {
          prompt: "Prepare a report",
          onEvent: async () => {
            if (filed) return;
            filed = true;
            await file();
          },
        });
      });
      let sent = false;
      ctx.events.on("issue.created", async event => {
        if (sent || event.companyId !== ${JSON.stringify(companyId)}) return;
        sent = true;
        await file();
      });
    } }), import.meta.url);
  `);
  const result = await api("POST", "/plugins/install", { packageName: root, isLocalPath: true });
  expect(result.status, JSON.stringify(result.body)).toBe(200);
  expect(result.body.status).toBe("ready");
}

// The SDK has no create visibility option. Exercise an installed worker speaking the host protocol
// for create, and the ordinary SDK helper for update. No private setting is simulated by the worker.
const createWorker = String.raw`
  import { createInterface } from "node:readline";
  const pending = new Map();
  const send = msg => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...msg }) + "\n");
  createInterface({ input: process.stdin }).on("line", line => {
    const { id, method, params, paperclipInvocation, result, error } = JSON.parse(line);
    if (id == null) return;
    if (!method) {
      const request = pending.get(id);
      pending.delete(id);
      if (error) send({ id: request.id, error });
      else send({ id: request.id, result: request.api ? { status: 200, body: result } : result });
      return;
    }
    const supportedMethods = ["performAction", "executeTool", "handleApiRequest"];
    if (method === "initialize") return send({ id, result: { ok: true, supportedMethods } });
    if (method === "shutdown") { send({ id, result: {} }); process.stdin.destroy(); return; }
    if (!supportedMethods.includes(method)) return send({ id, error: { code: -32601, message: "Unknown method" } });
    const api = method === "handleApiRequest";
    const input = api ? params.body : method === "executeTool" ? params.parameters : params.params;
    const nested = "file-" + id;
    pending.set(nested, { id, api });
    send({ id: nested, method: "issues.create", params: input, paperclipInvocationId: paperclipInvocation?.id });
  });
`;

export async function installWriter(ada: Api, home: string, name: string, operation: "create" | "update") {
  const root = join(home, name);
  await mkdir(root);
  await writeFile(join(root, "package.json"), JSON.stringify({
    name, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
  }));
  const tool = { name: "file", displayName: "File", description: "File a task", parametersSchema: { type: "object" } };
  const manifest = {
    id: name, apiVersion: 1, version: "1.0.0", displayName: "Writer", description: "File a task",
    author: "Example", categories: ["automation"], entrypoints: { worker: "./worker.js" },
    capabilities: ["issues." + operation, "api.routes.register", "agent.tools.register"],
    tools: [tool], apiRoutes: [{ routeKey: "file", method: "POST", path: "/file", auth: "board",
      capability: "api.routes.register", companyResolution: { from: "query", key: "companyId" } }],
  };
  await writeFile(join(root, "manifest.js"), "export default " + JSON.stringify(manifest));
  const sdk = new URL("../../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url);
  await writeFile(join(root, "worker.js"), operation === "create" ? createWorker : `
    import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
    let file;
    runWorker(definePlugin({
      async setup(ctx) {
        file = async ({ companyId, issueId, title, visibility = "private" }) => {
          if (!title) throw new Error("Missing task title");
          return ctx.issues.update(issueId, { visibility, title }, companyId);
        };
        ctx.actions.register("file", file);
        ctx.tools.register("file", ${JSON.stringify(tool)}, file);
      },
      onApiRequest: async req => { await file(req.body); return { status: 200, body: {} }; }
    }), import.meta.url);
  `);
  const result = await ada("POST", "/plugins/install", { packageName: root, isLocalPath: true });
  expect(result.status, JSON.stringify(result.body)).toBe(200);
  expect(result.body.status).toBe("ready");
}
