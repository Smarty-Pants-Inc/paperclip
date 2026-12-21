import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { cp, mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, companyMemberships, createDb, instanceUserRoles, issues, projects } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// An operator who sets `tasks.privacy` in PAPERCLIP_HIDDEN_SETTINGS turns new private work off: no request may start a
// task, project or channel that is private by its own mark, whoever sends it. Work that inherits privacy, private work
// that already stands, its readers and "Make public" do not change, and a server without the key behaves as before.
// The real server runs as its own process in authenticated mode, first without the key, then restarted on the same
// database with it. Made-up people sign up and act only through its HTTP API. The database is changed only to seed
// what no route of a fresh server grants (the first instance admin, two members, two agents) and is read only to count
// what a refused request must not have made.
// One case also holds, in a database session of its own, a lock the server takes, so that a request stops at a chosen
// point; it writes nothing. Another reads the HTTP log the server process writes.
const support = await getEmbeddedPostgresTestSupport();
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const STARTUP_DEADLINE_MS = 180_000;
const REFUSED = { status: 403, code: "settings_operator_managed" };

// The command a process agent runs: in its own run, it asks the server for a private task with the run's key and
// reports the server's answer to the test.
const ERRAND = `(async () => {
  const created = await fetch(process.env.PAPERCLIP_API_URL + "/api/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/issues", {
    method: "POST", headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" },
    body: JSON.stringify({ title: "Errand " + process.env.PAPERCLIP_RUN_ID, visibility: "private" }) });
  await fetch(process.env.ERRAND_SINK, { method: "POST", body: JSON.stringify({ status: created.status, body: await created.text() }) });
})();`;

/** Where the agent's run reports; the test waits on that request, not on a clock. */
function errandSink() {
  const waiting: Array<(answer: { status: number; body: Record<string, any> }) => void> = [];
  const server = createHttpServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    res.writeHead(204).end();
    const answer = JSON.parse(text) as { status: number; body: string };
    let body: Record<string, any> = {};
    try { body = JSON.parse(answer.body); } catch { body = { text: answer.body }; }
    waiting.shift()?.({ status: answer.status, body });
  });
  return {
    server,
    next: () => new Promise<{ status: number; body: Record<string, any> }>((resolve) => { waiting.push(resolve); }),
  };
}

async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
  const port = (reservation.address() as AddressInfo).port;
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  return port;
}

/** The real server, started as a child process on a loopback port, signed in to by cookie. */
async function startServerProcess(databaseUrl: string, home: string, port: number, hiddenSettings?: string) {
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
  const child: ChildProcess = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
    cwd: serverRoot,
    stdio: ["ignore", "pipe", "pipe"],
    env: {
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
    },
  });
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
    async api(cookie: string | null, method: string, path: string, body?: unknown) {
      const response = await fetch(`${origin}/api${path}`, {
        method,
        headers: { origin, ...(cookie ? { cookie } : {}), ...(body === undefined ? {} : { "content-type": "application/json" }) },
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
type ServerProcess = Awaited<ReturnType<typeof startServerProcess>>;

describe.skipIf(!support.supported)("the operator's tasks.privacy key, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let port: number;
  let server: ServerProcess;
  const people: Record<"ada" | "ben" | "cy", { id: string; cookie: string }> = {} as never;
  let companyId = "";
  // Made while the key was not set, and read again once it is.
  const standing: Record<string, any> = {};
  const sink = errandSink();
  const privateProjectRequest = { name: "Private project", visibility: "private", idempotencyKey: randomUUID() };
  /** A person starts the agent's run by hand; the run asks for a private task for that person. */
  const errand = async (who: keyof typeof people) => {
    const answer = sink.next();
    const invoked = await as(who)("POST", `/agents/${standing.errandAgentId}/heartbeat/invoke`, {});
    expect(invoked.status, JSON.stringify(invoked.body)).toBeLessThan(300);
    return answer;
  };

  const count = async (title: string) =>
    Number((await db.select({ n: sql<number>`count(*)::int` }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title))))[0]!.n);
  const personalProjects = async (userId: string) =>
    (await db.select({ id: projects.id }).from(projects).where(and(eq(projects.companyId, companyId), eq(projects.personalOwnerUserId, userId)))).length;
  const as = (who: keyof typeof people) => (method: string, path: string, body?: unknown) => server.api(people[who].cookie, method, path, body);
  const expectRefused = (result: { status: number; body: Record<string, any> }) => {
    expect(result.status, JSON.stringify(result.body)).toBe(REFUSED.status);
    expect(result.body.code).toBe(REFUSED.code);
  };
  /** Installs a local plugin whose worker, built with the SDK at `sdk`, makes a task private in its action. */
  const installVisibilityPlugin = async (name: string, sdk: URL) => {
    const root = join(home, name);
    await mkdir(root);
    await writeFile(join(root, "package.json"), JSON.stringify({
      name, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
    }));
    const manifest = {
      id: name, apiVersion: 1, version: "1.0.0", displayName: "Visibility", description: "Change task visibility",
      author: "Example", categories: ["automation"], capabilities: ["issues.update"], entrypoints: { worker: "./worker.js" },
    };
    await writeFile(join(root, "manifest.js"), `export default ${JSON.stringify(manifest)};`);
    await writeFile(join(root, "worker.js"), `
      import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
      runWorker(definePlugin({ async setup(ctx) {
        ctx.actions.register("mark-private", ({ issueId, companyId }) =>
          ctx.issues.update(issueId, { visibility: "private" }, companyId));
        ctx.actions.register("fail-after-refusal", async ({ issueId, companyId }) => {
          try {
            return await ctx.issues.update(issueId, { visibility: "private" }, companyId);
          } catch (err) {
            if (err.data?.refusal !== "settings_operator_managed") throw err;
          }
          throw new Error("Report generation failed");
        });
      } }), import.meta.url);
    `);
    const installed = await as("ada")("POST", "/plugins/install", { packageName: root, isLocalPath: true });
    expect(installed.status, JSON.stringify(installed.body)).toBe(200);
    expect(installed.body.status).toBe("ready");
  };
  /** Calls the plugin's action on a new open task; returns its answer and the task and its child as read after it. */
  const markPrivateByPlugin = async (name: string, actionName = "mark-private") => {
    const ada = as("ada");
    const task = await ada("POST", `/companies/${companyId}/issues`, { title: `Plugin task (${name})` });
    expect(task.status).toBe(201);
    const child = await ada("POST", `/issues/${task.body.id}/children`, { title: `Plugin child (${name})` });
    expect(child.status).toBe(201);
    const action = await ada("POST", `/plugins/${name}/actions/${actionName}`, { companyId, params: { issueId: task.body.id } });
    return { action, task: (await ada("GET", `/issues/${task.body.id}`)).body, child: (await ada("GET", `/issues/${child.body.id}`)).body };
  };
  /** A plan accepted on a new open task in the open project: its decomposition endpoint and the accepted revision. */
  const acceptedPlan = async (title: string) => {
    const ada = as("ada");
    const source = await ada("POST", `/companies/${companyId}/issues`, { title, projectId: standing.openProjectId });
    expect(source.status, JSON.stringify(source.body)).toBe(201);
    const path = `/issues/${source.body.id}`;
    const plan = await ada("PUT", `${path}/documents/plan`, { format: "markdown", body: "Write it, then publish it." });
    expect(plan.status, JSON.stringify(plan.body)).toBe(201);
    const card = await ada("POST", `${path}/interactions`, {
      kind: "request_confirmation",
      payload: { version: 1, prompt: "Accept this plan?", target: {
        type: "issue_document", issueId: source.body.id, key: "plan", documentId: plan.body.id, revisionId: plan.body.latestRevisionId,
      } },
    });
    expect(card.status, JSON.stringify(card.body)).toBe(201);
    const accepted = await ada("POST", `${path}/interactions/${card.body.id}/accept`, {});
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);
    return { endpoint: `${path}/accepted-plan-decompositions`, revisionId: plan.body.latestRevisionId as string };
  };
  /**
   * Holds, in a database session of the test's own, the lock the server takes for an agent before it writes a task for
   * that agent. A request that writes such a task waits there until the test lets it go. Nothing is written.
   */
  const holdAgentWork = async (agentId: string) => {
    let release!: () => void;
    const released = new Promise<void>((resolve) => { release = resolve; });
    let pid = 0;
    let held!: () => void;
    const holding = new Promise<void>((resolve) => { held = resolve; });
    const done = db.transaction(async (tx) => {
      const [row] = await tx.execute(sql`select pg_backend_pid() as pid, pg_advisory_xact_lock(hashtextextended(${`agent-work:${agentId}`}, 0))`);
      pid = Number((row as { pid: number }).pid);
      held();
      await released;
    });
    await Promise.race([holding, done]);
    return { pid, release: async () => { release(); await done; } };
  };
  /**
   * Reads the database until `holds` answers true, under one deadline that ends before the case's own: Postgres sends
   * no event when a session waits on a lock.
   */
  const untilDatabase = async (what: string, holds: () => Promise<boolean>, deadlineMs = 20_000) => {
    const deadline = Date.now() + deadlineMs;
    while (!(await holds())) {
      if (Date.now() > deadline) throw new Error(`Timed out waiting until ${what}`);
    }
  };
  /** Sessions that wait on a lock the given session holds. */
  const sessionsWaitingOn = async (pid: number) => Number((await db.execute(
    sql`select count(*)::int as n from pg_stat_activity where ${pid} = any(pg_blocking_pids(pid))`))[0]!.n);
  /** Sessions that wait to lock a project's row. */
  const sessionsWaitingOnProjects = async () => Number((await db.execute(sql`select count(*)::int as n from pg_locks l
    join pg_class c on c.oid = l.relation where l.locktype = 'tuple' and c.relname = 'projects' and cardinality(pg_blocking_pids(l.pid)) > 0`))[0]!.n);

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "private-work-switch-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-work-switch-");
    db = createDb(database.connectionString);
    port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    for (const name of ["ada", "ben", "cy"] as const) {
      const signedUp = await server.api(null, "POST", "/auth/sign-up/email",
        { name: `Test ${name}`, email: `${name}-${randomUUID().slice(0, 8)}@example.test`, password: randomUUID() });
      expect(signedUp.status, JSON.stringify(signedUp.body)).toBe(200);
      const cookie = signedUp.setCookie.map((value) => value.split(";")[0]).join("; ");
      people[name] = { id: signedUp.body.user.id as string, cookie };
    }
    // The first instance admin, then a company of three made-up people.
    await db.insert(instanceUserRoles).values({ userId: people.ada.id, role: "instance_admin" });
    const company = await as("ada")("POST", "/companies", { name: "Private work test" });
    expect(company.status, JSON.stringify(company.body)).toBe(201);
    companyId = company.body.id as string;
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: people.ben.id, status: "active", membershipRole: "owner" },
      { companyId, principalType: "user", principalId: people.cy.id, status: "active", membershipRole: "member" },
    ]);
    const [agent] = await db.insert(agents).values({ companyId, name: "Dashboard helper", role: "general", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {} }).returning();
    standing.agentId = agent!.id;
    await new Promise<void>((resolve) => sink.server.listen(0, "127.0.0.1", resolve));
    const [errandAgent] = await db.insert(agents).values({ companyId, name: "Errand runner", role: "general", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ERRAND],
        env: { ERRAND_SINK: `http://127.0.0.1:${(sink.server.address() as AddressInfo).port}/` } }, runtimeConfig: {} }).returning();
    standing.errandAgentId = errandAgent!.id;

    // Without the key, as today: each kind of private thing is made.
    const ada = as("ada");
    const openProject = await ada("POST", `/companies/${companyId}/projects`, { name: "Open project" });
    expect(openProject.status, JSON.stringify(openProject.body)).toBe(201);
    const privateProject = await ada("POST", `/companies/${companyId}/projects`, privateProjectRequest);
    expect(privateProject.status, JSON.stringify(privateProject.body)).toBe(201);
    expect(privateProject.body.visibility).toBe("private");
    // Published by the accepted-plan case below, so no other case files work in it.
    const launchProject = await ada("POST", `/companies/${companyId}/projects`, { name: "Launch project", visibility: "private" });
    expect(launchProject.status, JSON.stringify(launchProject.body)).toBe(201);
    standing.launchProjectId = launchProject.body.id;
    const privateTask = await ada("POST", `/companies/${companyId}/issues`,
      { title: "Standing private task", description: "Only its owner reads this.", visibility: "private" });
    expect(privateTask.status, JSON.stringify(privateTask.body)).toBe(201);
    expect(privateTask.body.visibility).toBe("private");
    const toPublish = await ada("POST", `/companies/${companyId}/issues`, { title: "Standing private task to publish", visibility: "private" });
    expect(toPublish.status, JSON.stringify(toPublish.body)).toBe(201);
    const openTask = await ada("POST", `/companies/${companyId}/issues`, { title: "Standing open task" });
    expect(openTask.status, JSON.stringify(openTask.body)).toBe(201);
    expect(openTask.body.visibility).toBe("open");
    const privateChannel = await ada("POST", `/companies/${companyId}/channels`, { path: "standing-private", visibility: "private" });
    expect(privateChannel.status, JSON.stringify(privateChannel.body)).toBeLessThan(300);
    const openChannel = await ada("POST", `/companies/${companyId}/channels`, { path: "standing-open" });
    expect(openChannel.status, JSON.stringify(openChannel.body)).toBeLessThan(300);
    const post = await ada("POST", `/companies/${companyId}/channels/posts`, { channel: "standing-open", title: "Open channel task", text: "In an open channel." });
    expect(post.status, JSON.stringify(post.body)).toBeLessThan(300);
    const flag = await ada("PATCH", "/instance/settings/experimental", { enableResponsibilities: true, enableAgentChat: true });
    expect(flag.status, JSON.stringify(flag.body)).toBe(200);
    const dashboard = await ada("POST", `/companies/${companyId}/responsibility-dashboard/conversation`, { mode: "create", agentId: standing.agentId });
    expect(dashboard.status, JSON.stringify(dashboard.body)).toBeLessThan(300);
    Object.assign(standing, {
      openProjectId: openProject.body.id, privateProjectId: privateProject.body.id, privateTask: privateTask.body,
      toPublishId: toPublish.body.id, openTaskId: openTask.body.id,
    });
    const asked = await errand("ada");
    expect(asked.status, JSON.stringify(asked.body)).toBe(201);
    expect(asked.body.visibility).toBe("private");
    expect(await personalProjects(people.ada.id)).toBe(1);
    expect((await db.select().from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.title, "Create my dashboard"))))[0]?.visibility).toBe("private");

    // The operator sets the key; the server restarts on the same database.
    await server.stop();
    server = await startServerProcess(database.connectionString, home, port, "tasks.privacy");
  }, 3 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await new Promise<void>((resolve) => sink.server.close(() => resolve()));
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 60_000);

  it("names the key in health", async () => {
    const health = await server.api(null, "GET", "/health");
    expect(health.status).toBe(200);
    expect(health.body.hiddenSettings).toContain("tasks.privacy");
  });

  it("refuses a person's new private task, makes nothing, and makes no personal project", async () => {
    const ben = as("ben");
    expectRefused(await ben("POST", `/companies/${companyId}/issues`, { title: "Ben's private task", visibility: "private" }));
    expectRefused(await ben("POST", `/companies/${companyId}/issues`,
      { title: "Ben's private task in an open project", visibility: "private", projectId: standing.openProjectId }));
    expect(await count("Ben's private task")).toBe(0);
    expect(await count("Ben's private task in an open project")).toBe(0);
    expect(await personalProjects(people.ben.id)).toBe(0);
  });

  it("refuses an agent's private task for the person who started its run, with the same answer", async () => {
    const before = Number((await db.select({ n: sql<number>`count(*)::int` }).from(issues)
      .where(and(eq(issues.companyId, companyId), sql`${issues.title} like 'Errand %'`)))[0]!.n);
    const asked = await errand("ada");
    expect(asked.status, JSON.stringify(asked.body)).toBe(REFUSED.status);
    expect(JSON.stringify(asked.body)).toContain(REFUSED.code);
    const after = Number((await db.select({ n: sql<number>`count(*)::int` }).from(issues)
      .where(and(eq(issues.companyId, companyId), sql`${issues.title} like 'Errand %'`)))[0]!.n);
    expect(after).toBe(before);
  });

  it("refuses a private sub-task under an open task", async () => {
    const ada = as("ada");
    expectRefused(await ada("POST", `/issues/${standing.openTaskId}/children`, { title: "Private child of an open task", visibility: "private" }));
    expectRefused(await ada("POST", `/companies/${companyId}/issues`,
      { title: "Private child of an open task", visibility: "private", parentId: standing.openTaskId }));
    expect(await count("Private child of an open task")).toBe(0);
  });

  it("refuses turning an open task private; it stays open with no personal project", async () => {
    const ben = as("ben");
    const own = await ben("POST", `/companies/${companyId}/issues`, { title: "Ben's first task" });
    expect(own.status, JSON.stringify(own.body)).toBe(201);
    expect(own.body.visibility).toBe("open");
    expect(own.body.projectId ?? null).toBeNull();
    expectRefused(await ben("PATCH", `/issues/${own.body.id}`, { visibility: "private" }));
    const read = await ben("GET", `/issues/${own.body.id}`);
    expect(read.body.visibility).toBe("open");
    expect(read.body.projectId ?? null).toBeNull();
    expect(await personalProjects(people.ben.id)).toBe(0);
  });

  it("refuses a new private project and turning an open project private", async () => {
    const ada = as("ada");
    expectRefused(await ada("POST", `/companies/${companyId}/projects`, { name: "New private project", visibility: "private" }));
    expect((await db.select().from(projects)
      .where(and(eq(projects.companyId, companyId), eq(projects.name, "New private project"))))).toHaveLength(0);
    expectRefused(await ada("PATCH", `/projects/${standing.openProjectId}`, { visibility: "private" }));
    expect((await ada("GET", `/projects/${standing.openProjectId}`)).body.visibility).toBe("open");
    // A write of the value a standing private project already has is not a new private root.
    const same = await ada("PATCH", `/projects/${standing.privateProjectId}`, { visibility: "private" });
    expect(same.status, JSON.stringify(same.body)).toBe(200);
  });

  it("refuses a new private channel and turning an open channel private; the channel's task stays open", async () => {
    const ada = as("ada");
    expectRefused(await ada("POST", `/companies/${companyId}/channels`, { path: "new-private", visibility: "private" }));
    expectRefused(await ada("POST", `/companies/${companyId}/channels`, { path: "standing-open", visibility: "private" }));
    const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, "Open channel task")));
    expect(task?.visibility).toBe("open");
    const channels = await ada("GET", `/companies/${companyId}/channels`);
    expect(JSON.stringify(channels.body)).not.toContain("new-private");
  });

  it("refuses a product feature's private conversation: a new 'Create my dashboard'", async () => {
    const before = await count("Create my dashboard");
    expectRefused(await as("ben")("POST", `/companies/${companyId}/responsibility-dashboard/conversation`,
      { mode: "create", agentId: standing.agentId }));
    expect(await count("Create my dashboard")).toBe(before);
    expect(await personalProjects(people.ben.id)).toBe(0);
  });

  it("keeps the first-run welcome chat private", async () => {
    const chat = await as("ben")("POST", `/companies/${companyId}/chats/${standing.agentId}/onboarding`);
    expect(chat.status, JSON.stringify(chat.body)).toBe(200);
    expect(chat.body).toMatchObject({ originKind: "onboarding_chat", visibility: "private" });
  });

  it("lets work that inherits privacy through, with the mark and without it", async () => {
    const ada = as("ada");
    for (const body of [{ title: "Inherited child, marked", visibility: "private" }, { title: "Inherited child, unmarked" }]) {
      const child = await ada("POST", `/issues/${standing.privateTask.id}/children`, body);
      expect(child.status, JSON.stringify(child.body)).toBe(201);
      expect(child.body.visibility).toBe("private");
    }
    for (const body of [{ title: "Filed in the private project, marked", visibility: "private" }, { title: "Filed in the private project, unmarked" }]) {
      const filed = await ada("POST", `/companies/${companyId}/issues`, { ...body, projectId: standing.privateProjectId });
      expect(filed.status, JSON.stringify(filed.body)).toBe(201);
      expect(filed.body.visibility).toBe("private");
    }
    const posted = await ada("POST", `/companies/${companyId}/channels/posts`, { channel: "standing-private", title: "Posted in the private channel", text: "Still private." });
    expect(posted.status, JSON.stringify(posted.body)).toBeLessThan(300);
    const [inChannel] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, "Posted in the private channel")));
    expect(inChannel?.visibility).toBe("private");
    for (const body of [{ path: "standing-private/nested" }, { path: "standing-private/nested-marked", visibility: "private" }]) {
      const nested = await ada("POST", `/companies/${companyId}/channels`, body);
      expect(nested.status, JSON.stringify(nested.body)).toBeLessThan(300);
      expect(JSON.stringify(nested.body)).toContain("\"visibility\":\"private\"");
    }
    // The same value on a standing private task in its project is not a new private root either.
    const same = await ada("PATCH", `/issues/${standing.privateTask.id}`, { visibility: "private" });
    expect(same.status, JSON.stringify(same.body)).toBe(200);
  });

  it("refuses a private mark that would file a private channel's task into a personal project", async () => {
    const ada = as("ada");
    // This case posts its own task, so it does not depend on the inheritance case.
    const title = "Posted in the private channel, then marked private";
    const posted = await ada("POST", `/companies/${companyId}/channels/posts`, { channel: "standing-private", title, text: "Still private." });
    expect(posted.status, JSON.stringify(posted.body)).toBeLessThan(300);
    const [inChannel] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    expect(inChannel?.projectId ?? null).toBeNull();
    expectRefused(await ada("PATCH", `/issues/${inChannel!.id}`, { visibility: "private" }));
    const read = await ada("GET", `/issues/${inChannel!.id}`);
    expect(read.body).toMatchObject({ visibility: "private", projectId: null });
  });

  it("refuses the whole accepted plan before claiming it or creating or waking the first child", async () => {
    const ada = as("ada");
    const source = await ada("POST", `/companies/${companyId}/issues`, { title: "Plan a release", projectId: standing.openProjectId });
    expect(source.status, JSON.stringify(source.body)).toBe(201);
    const path = `/issues/${source.body.id}`;
    const plan = await ada("PUT", `${path}/documents/plan`, { format: "markdown", body: "Build and publish." });
    expect(plan.status, JSON.stringify(plan.body)).toBe(201);
    const revisionId = plan.body.latestRevisionId;
    const card = await ada("POST", `${path}/interactions`, {
      kind: "request_confirmation",
      payload: { version: 1, prompt: "Accept this plan?", target: {
        type: "issue_document", issueId: source.body.id, key: "plan", documentId: plan.body.id, revisionId,
      } },
    });
    expect(card.status, JSON.stringify(card.body)).toBe(201);
    const accepted = await ada("POST", `${path}/interactions/${card.body.id}/accept`, {});
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);

    const endpoint = `${path}/accepted-plan-decompositions`;
    const submit = (visibility: string) => ada("POST", endpoint, {
      acceptedPlanRevisionId: revisionId,
      children: [
        { title: "Build release", status: "todo", assigneeAgentId: standing.agentId },
        { title: "Publish release", status: "backlog", visibility },
      ],
    });
    const wakes = () => db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, standing.agentId)));
    const before = await wakes();
    expectRefused(await submit("private"));
    const claims = await ada("GET", endpoint);
    expect(claims.status).toBe(200);
    expect.soft(claims.body).toHaveLength(0);
    expect.soft(await count("Build release")).toBe(0);
    expect.soft(await count("Publish release")).toBe(0);
    expect.soft(await wakes()).toHaveLength(before.length);
    const corrected = await submit("open");
    expect(corrected.status, JSON.stringify(corrected.body)).toBe(200);
    expect(corrected.body.newlyCreatedChildIssueIds).toHaveLength(2);
  });

  it("leaves no channel, creation log or task after refusing a private post to a new channel", async () => {
    const ada = as("ada");
    for (const endpoint of [`/companies/${companyId}/issues`, `/issues/${standing.openTaskId}/children`]) {
      const channel = endpoint.endsWith("children") ? "release-children" : "release";
      const title = `Post to ${channel}`;
      expectRefused(await ada("POST", endpoint, { title, channel, visibility: "private" }));
      expect(await count(title)).toBe(0);
      const channels = await ada("GET", `/companies/${companyId}/channels`);
      expect(channels.status).toBe(200);
      expect.soft(JSON.stringify(channels.body)).not.toContain(`"path":"${channel}"`);
      const logs = await db.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.action, "channel.created"),
        sql`${activityLog.details}->>'path' = ${channel}`,
      ));
      expect.soft(logs).toHaveLength(0);
    }
    // A nested channel and its task can still be created together when both inherit privacy.
    const inherited = await ada("POST", `/companies/${companyId}/issues`, {
      title: "Private release note", channel: "standing-private/release", visibility: "private",
    });
    expect(inherited.status, JSON.stringify(inherited.body)).toBe(201);
    expect(inherited.body.visibility).toBe("private");
    expect(inherited.body.channelId).toBeTruthy();
  });

  it("refuses a repeated private mark before interrupting a running agent or writing a comment", async () => {
    const ada = as("ada");
    // Hold the process agent's HTTP request open until the board has checked its run.
    const gate = createHttpServer();
    await new Promise<void>(resolve => gate.listen(0, "127.0.0.1", resolve));
    let release: (() => void) | undefined;
    const arrived = new Promise<string>(resolve => gate.once("request", (req, res) => {
      release = () => res.writeHead(204).end();
      resolve(req.url!.slice(1));
    }));
    try {
      const config = await ada("PATCH", `/companies/${companyId}`, { requireBoardApprovalForNewAgents: false });
      expect(config.status, JSON.stringify(config.body)).toBe(200);
      const agent = await ada("POST", `/companies/${companyId}/agents`, {
        name: "Respond to release", role: "general", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e",
          `fetch("http://127.0.0.1:${(gate.address() as AddressInfo).port}/" + process.env.PAPERCLIP_RUN_ID)`] },
      });
      expect(agent.status, JSON.stringify(agent.body)).toBe(201);
      const task = await ada("POST", `/companies/${companyId}/issues`, {
        title: "Release question", channel: "standing-private", status: "todo", assigneeAgentId: agent.body.id,
      });
      expect(task.status, JSON.stringify(task.body)).toBe(201);
      expect(task.body).toMatchObject({ visibility: "private", projectId: null });
      const runPath = `/heartbeat-runs/${await arrived}`;
      expect((await ada("GET", runPath)).body.status).toBe("running");
      const path = `/issues/${task.body.id}`;
      const comment = "Please change the release notes.";
      expectRefused(await ada("PATCH", path, { visibility: "private", interrupt: true, comment }));
      expect((await ada("GET", runPath)).body.status).toBe("running");
      expect((await ada("GET", path)).body).toMatchObject({ visibility: "private", projectId: null });
      const comments = await ada("GET", `${path}/comments`);
      expect(comments.status).toBe(200);
      expect(JSON.stringify(comments.body)).not.toContain(comment);
    } finally {
      release?.();
      gate.close();
    }
  });

  it("refuses a real plugin worker's issues.update without making the task or its child private", async () => {
    await installVisibilityPlugin("example.visibility", new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url));
    const { action, task, child } = await markPrivateByPlugin("example.visibility");
    expect.soft(task.visibility).toBe("open");
    expect.soft(child.visibility).toBe("open");
    expectRefused(action);
  });

  const installLegacyVisibilityPlugin = async (name: string) => {
    // A worker carries the SDK it was built with. Before this key, the SDK's closed set of policy refusals that a
    // failed action hands back held only "primary_agent_owner", so such a worker fails the action without naming
    // the operator's refusal. That entry is the SDK's whole change here: make that SDK from the built one without it.
    const sdk = fileURLToPath(new URL("../../node_modules/@paperclipai/plugin-sdk/", import.meta.url));
    const legacy = await mkdtemp(join(home, "legacy-plugin-sdk-"));
    await cp(join(sdk, "dist"), join(legacy, "dist"), { recursive: true });
    await cp(join(sdk, "package.json"), join(legacy, "package.json"));
    await symlink(await realpath(join(sdk, "node_modules")), join(legacy, "node_modules"), "dir");
    const refusals = join(legacy, "dist", "host-call-refusal.js");
    await writeFile(refusals, (await readFile(refusals, "utf8"))
      .replace(/\n *\/\*\* The hosting operator has disabled this write\. \*\/\n *"settings_operator_managed",/, ""));
    const set = /HOST_CALL_POLICY_REFUSALS = \[([^\]]*)\]/.exec(await readFile(refusals, "utf8"))?.[1];
    expect(set).toContain('"primary_agent_owner"');
    expect(set).not.toContain("settings_operator_managed");
    await installVisibilityPlugin(name, pathToFileURL(join(legacy, "dist", "index.js")));
  };

  it("gives a plugin worker built with the SDK from before the key the same 403, and makes nothing private", async () => {
    await installLegacyVisibilityPlugin("example.legacy-visibility");
    const { action, task, child } = await markPrivateByPlugin("example.legacy-visibility");
    expect.soft(task.visibility).toBe("open");
    expect.soft(child.visibility).toBe("open");
    expect(action.status, JSON.stringify(action.body)).toBe(REFUSED.status);
    expect(action.body).toEqual({ code: REFUSED.code, message: "This action is disabled by the hosting operator." });
  });

  it("reports the plugin's own failure after it handles a refusal, with either SDK", async () => {
    const current = "example.report";
    const legacy = "example.legacy-report";
    await installVisibilityPlugin(current, new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url));
    await installLegacyVisibilityPlugin(legacy);
    for (const name of [current, legacy]) {
      const { action, task, child } = await markPrivateByPlugin(name, "fail-after-refusal");
      expect.soft(task, name).toMatchObject({ visibility: "open", projectId: null });
      expect.soft(child, name).toMatchObject({ visibility: "open", projectId: null });
      expect.soft({ status: action.status, body: action.body }, name).toEqual({
        status: 502, body: { code: "WORKER_ERROR", message: "Report generation failed" },
      });
    }
  });

  it("recovers the receipt of a private project committed before the key was set", async () => {
    const replay = await as("ada")("POST", `/companies/${companyId}/projects`, privateProjectRequest);
    expect(replay.status, JSON.stringify(replay.body)).toBe(200);
    expect(replay.body).toMatchObject({ id: standing.privateProjectId, visibility: "private" });
    const endpoint = `/companies/${companyId}/projects`;
    expect((await as("ada")("POST", endpoint, { ...privateProjectRequest, name: "Different" })).status).toBe(409);
    expectRefused(await as("ada")("POST", endpoint, { ...privateProjectRequest, idempotencyKey: randomUUID() }));
  });

  it("keeps 'Make public' and the child rule", async () => {
    const ada = as("ada");
    const published = await ada("PATCH", `/issues/${standing.toPublishId}`, { visibility: "open" });
    expect(published.status, JSON.stringify(published.body)).toBe(200);
    expect((await ada("GET", `/issues/${standing.toPublishId}`)).body.visibility).toBe("open");
    // This case makes its own unmarked child, so it does not depend on the inheritance case.
    const title = "Inherited child to make public";
    const made = await ada("POST", `/issues/${standing.privateTask.id}/children`, { title });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    const [child] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    const childPublic = await ada("PATCH", `/issues/${child!.id}`, { visibility: "open" });
    expect(childPublic.status, JSON.stringify(childPublic.body)).toBe(422);
    expect((await ada("GET", `/issues/${child!.id}`)).body.visibility).toBe("private");
  });

  it("keeps a standing private task's readers and contents", async () => {
    const owner = await as("ada")("GET", `/issues/${standing.privateTask.id}`);
    expect(owner.status).toBe(200);
    expect(owner.body).toMatchObject({ title: standing.privateTask.title, description: standing.privateTask.description, visibility: "private" });
    expect((await as("cy")("GET", `/issues/${standing.privateTask.id}`)).status).toBe(404);
  });

  it("keeps an accepted plan whole when its private project is published after the first child commits", async () => {
    const ada = as("ada");
    const launch = standing.launchProjectId as string;
    const { endpoint, revisionId } = await acceptedPlan("Plan a launch");
    // The later child is marked private, and only its project, private when the plan is accepted, lets it through.
    const request = {
      acceptedPlanRevisionId: revisionId,
      children: [
        { title: "Write launch notes", status: "todo", assigneeAgentId: standing.agentId },
        { title: "Publish launch notes", status: "backlog", visibility: "private", projectId: launch, assigneeAgentId: standing.errandAgentId },
      ],
    };
    // The server takes the later child's agent's work lock before it reads that child's project. The test holds that
    // lock, so the request stops after the first child; the project is published; then the request goes on.
    const hold = await holdAgentWork(standing.errandAgentId);
    const submitted = ada("POST", endpoint, request);
    let published: ReturnType<ReturnType<typeof as>> | undefined;
    try {
      await untilDatabase("the plan waits on the held lock", async () => (await sessionsWaitingOn(hold.pid)) > 0);
      let answered = false;
      published = ada("PATCH", `/projects/${launch}`, { visibility: "open" });
      published.then(() => { answered = true; }, () => { answered = true; });
      // The publication either commits now or waits for the plan; the plan goes on only after one or the other.
      await untilDatabase("the publication is answered or waits", async () => answered || (await sessionsWaitingOnProjects()) > 0);
    } finally {
      await hold.release();
    }
    const answer = await submitted;
    const publication = await published!;
    const claims = await ada("GET", endpoint);
    const retried = await ada("POST", endpoint, request);
    // Before this change: the later child was refused after the first had committed. The claim stayed open with one
    // child, the request never asked to wake that child's agent, and the same request was refused again.
    expect.soft(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect.soft(claims.body).toMatchObject([{ status: "completed", childIssueIds: [expect.any(String), expect.any(String)] }]);
    expect.soft(retried.status, JSON.stringify(retried.body)).toBe(200);
    const first = (claims.body as Array<{ childIssueIds: string[] }>)[0]!.childIssueIds[0]!;
    await untilDatabase("the plan's request wakes its first child's agent", async () => (await db.select({ id: agentWakeupRequests.id })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, standing.agentId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${first}`,
        sql`${agentWakeupRequests.payload}->>'mutation' = 'accepted_plan_decomposition'`))).length > 0);
    expect(publication.status, JSON.stringify(publication.body)).toBe(200);
    expect((await ada("GET", `/projects/${launch}`)).body.visibility).toBe("open");
    // The plan commits whole before the publication: the later child is made in the private project and stays private.
    expect(answer.status).toBe(200);
    expect(answer.body.newlyCreatedChildIssueIds).toHaveLength(2);
    expect(retried.body.childIssueIds).toEqual(answer.body.childIssueIds);
    expect(answer.body.childIssueIds[0]).toBe(first);
    expect((await ada("GET", `/issues/${answer.body.childIssueIds[1]}`)).body)
      .toMatchObject({ title: "Publish launch notes", visibility: "private", projectId: launch });
  });

  it("writes no request body of a refused request to the server's HTTP log", async () => {
    const ada = as("ada");
    const from = server.log.length;
    const { endpoint: planEndpoint, revisionId } = await acceptedPlan("Plan a quiet release");
    const text = (route: string) => `Private text for ${route} ${randomUUID()}`;
    const channel = `private-text-${randomUUID()}`;
    const sent: Array<{ route: string; texts: string[]; line: string }> = [];
    /** Sends a request this key refuses and reads the line the server's HTTP log writes for it. */
    const refuse = async (route: string, method: string, path: string, body: Record<string, unknown>, texts: string[], who: keyof typeof people = "ada") => {
      const mark = server.log.length;
      expectRefused(await as(who)(method, path, body));
      const line = await server.readLog(mark, (written) => {
        try {
          const entry = JSON.parse(written) as { req?: { method?: string; url?: string }; res?: { statusCode?: number } };
          return entry.req?.method === method && entry.req?.url === `/api${path}` && entry.res?.statusCode === 403;
        } catch { return false; }
      });
      sent.push({ route, texts, line });
    };
    const task = text("a new task");
    await refuse("POST /companies/:companyId/issues", "POST", `/companies/${companyId}/issues`,
      { title: task, description: task, visibility: "private" }, [task]);
    const child = text("a sub-task");
    await refuse("POST /issues/:id/children", "POST", `/issues/${standing.openTaskId}/children`,
      { title: child, description: child, visibility: "private" }, [child]);
    const edit = text("a task's edit");
    await refuse("PATCH /issues/:id", "PATCH", `/issues/${standing.openTaskId}`, { description: edit, visibility: "private" }, [edit]);
    const planned = text("a planned child");
    await refuse("POST /issues/:id/accepted-plan-decompositions", "POST", planEndpoint, {
      acceptedPlanRevisionId: revisionId, children: [{ title: planned, description: planned, status: "backlog", visibility: "private" }],
    }, [planned]);
    const project = text("a new project");
    await refuse("POST /companies/:companyId/projects", "POST", `/companies/${companyId}/projects`,
      { name: project, description: project, visibility: "private" }, [project]);
    const keyed = text("a new project with a key");
    await refuse("POST /companies/:companyId/projects, keyed", "POST", `/companies/${companyId}/projects`,
      { name: keyed, description: keyed, visibility: "private", idempotencyKey: randomUUID() }, [keyed]);
    const projectEdit = text("a project's edit");
    await refuse("PATCH /projects/:id", "PATCH", `/projects/${standing.openProjectId}`,
      { description: projectEdit, visibility: "private" }, [projectEdit]);
    const channelText = text("a new channel");
    await refuse("POST /companies/:companyId/channels", "POST", `/companies/${companyId}/channels`,
      { path: channel, description: channelText, visibility: "private" }, [channel, channelText]);
    // Its body names only a mode and an agent: it may carry no text, so only its body's absence is read.
    await refuse("POST /companies/:companyId/responsibility-dashboard/conversation", "POST",
      `/companies/${companyId}/responsibility-dashboard/conversation`, { mode: "create", agentId: standing.agentId }, [], "ben");

    // Each refusal is still in the log with its route and status, and with no request body.
    const written = server.log.slice(from).join("\n");
    expect.soft(sent.filter(({ texts }) => texts.some((value) => written.includes(value))).map(({ route }) => route)).toEqual([]);
    expect(sent.filter(({ line }) => typeof (JSON.parse(line) as { reqBody?: unknown }).reqBody === "object").map(({ route }) => route)).toEqual([]);
  });
});
