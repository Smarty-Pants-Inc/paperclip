// test-budget:allow-standalone-db: exercise real ownership reconciliation and comment admission on separate connections.
// The provider records both kinds of input. A steer contains only the body, so give each comment its own unique marker.
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { createConnection, createServer as createNetServer, type AddressInfo } from "node:net";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect } from "vitest";
import { agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createPostgresProtocolObserver } from "./helpers/maintenance/postgres-proxy.js";
import { heartbeatService } from "../services/heartbeat.js";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { fakeCodexAppServer, realProcessIt, waitForCondition } from "./helpers/native-restart.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
/** Hang guards, far above a normal step. */
const CASE_MS = 240_000, STEP_MS = 90_000, READY_MS = 180_000;

async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  return port;
}


/**
 * The provider command: the Codex protocol fixture, with its ids renamed as the managed AI home needs. It records every input
 * that a turn is given, at its start and while it runs, and holds back the end of a turn while the file HOLD is there.
 */
function writeProviderCommand(dir: string) {
  const source = `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state.json", "--durable-turn-ids", "--consume-steer",
  ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
const send = (line) => process.stdout.write(line.split("provider-").join("prv1-") + "\\n");
const held = [];
createInterface({ input: child.stdout }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.method === "turn/completed" && existsSync(dir + "/HOLD")) held.push(line);
  else send(line);
});
setInterval(() => { if (held.length && !existsSync(dir + "/HOLD")) held.splice(0).forEach(send); }, 100).unref();
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame?.method === "thread/start" && existsSync(dir + "/FAIL")) {
    send(JSON.stringify({ id: frame.id, error: { code: -32603, message: "No room to start a thread" } }));
    return;
  }
  if (frame && (frame.method === "turn/start" || frame.method === "turn/steer")) {
    appendFileSync(dir + "/inputs.jsonl", JSON.stringify({ method: frame.method, params: frame.params }) + "\\n");
  }
  child.stdin.write(line.split("prv1-").join("provider-") + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", (code) => process.exit(code ?? 0));
`;
  const command = join(dir, "codex");
  writeFileSync(command, source);
  chmodSync(command, 0o755);
  return command;
}

function latch() {
  let release!: () => void;
  const released = new Promise<void>(resolve => { release = resolve; });
  return { released, release };
}

// Let PostgreSQL commit, but hold its acknowledgement on just this connection.
// The ownership worker sees the saved comment before the POST can submit its wake.
async function delayCommit(url: string) {
  const upstream = new URL(url);
  let gate: { matches: (query: string) => boolean; released: Promise<void> } | undefined;
  const proxy = createNetServer(client => {
    const target = createConnection(Number(upstream.port), upstream.hostname);
    let hold: Promise<void> | undefined;
    const observer = createPostgresProtocolObserver(({ sql }) => {
      if (gate?.matches(sql)) {
        hold = gate.released;
        gate = undefined;
      }
      if (hold && /^commit\b/i.test(sql)) {
        target.pause();
        void hold.then(() => target.resume());
        hold = undefined;
      }
    });
    client.on("data", chunk => observer.frontend(chunk));
    client.on("error", () => target.destroy()).on("close", () => target.destroy());
    target.on("error", () => client.destroy()).on("close", () => client.destroy());
    client.pipe(target).pipe(client);
  });
  await new Promise<void>(resolve => proxy.listen(0, "127.0.0.1", resolve));
  const address = new URL(url);
  address.port = String((proxy.address() as AddressInfo).port);
  return {
    url: address.toString(),
    hold(matches: (query: string) => boolean) {
      const { release, released } = latch();
      gate = { matches, released };
      return release;
    },
    close: () => proxy.close(),
  };
}

describe("a comment with two wakes", () => {
  let proxy: Awaited<ReturnType<typeof delayCommit>>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let testHome: ReturnType<typeof createIsolatedTestHome> | undefined;
  let root = "", origin = "", providerDir = "", server: ChildProcess | undefined, exited: Promise<void> | undefined;
  const output: string[] = [], companyIds: string[] = [];
  const secret = randomUUID(), decisionSecret = randomUUID() + randomUUID(), actionSecret = randomUUID(), authSecret = randomUUID();

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("comment-wake-deadlock-");
    const admin = createDb(database.connectionString);
    // The server's own transactions look for a deadlock after this long. The test must close its cycle within it.
    const [{ name }] = await admin.execute<{ name: string }>(sql`select current_database() as name`) as unknown as [{ name: string }];
    await admin.execute(sql.raw(`alter database "${name}" set deadlock_timeout = '3s'`));
    await admin.$client.end();
    db = createDb(database.connectionString);
    proxy = await delayCommit(database.connectionString);
    testHome = createIsolatedTestHome();
    root = testHome.home;
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    await writeFile(join(root, "config.json"), JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: proxy.url, backup: { enabled: false, intervalMinutes: 60, dir: join(root, "backups") } },
      logging: { mode: "file", logDir: join(root, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    providerDir = join(root, "provider");
    for (const dir of [providerDir, join(root, "codex-home")]) mkdirSync(dir, { recursive: true });
    // The two added modules pin the server's Codex command to the program above, and answer the provider's check of the made-up key.
    await startServer();
  }, READY_MS + 60_000);

  async function startServer() {
    server = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"),
      "--import", join(serverRoot, "../tests/e2e/fixtures/composer-stop-codex-loader.mjs"),
      "--import", join(serverRoot, "src/__tests__/helpers/upstream-openai-key-check.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test",
        PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: process.env.PAPERCLIP_INSTANCE_ID ?? "default",
        DATABASE_URL: proxy.url, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_AGENT_JWT_SECRET: secret,
        PAPERCLIP_DECISION_SIGNING_SECRET: decisionSecret, PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: actionSecret,
        BETTER_AUTH_SECRET: authSecret, PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
        HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000", PAPERCLIP_API_URL: origin, CODEX_HOME: join(root, "codex-home"),
        PAPERCLIP_STOP_CODEX_COMMAND: writeProviderCommand(providerDir), PAPERCLIP_RUNNER_BINARY: defaultCapabilityRunnerdBinary(),
      },
    });
    const child = server;
    exited = new Promise<void>(resolve => { child.once("exit", () => resolve()).once("error", () => resolve()); });
    let timer: NodeJS.Timeout | undefined;
    await new Promise<void>((resolve, reject) => {
      timer = setTimeout(() => reject(new Error(`The server was not ready:\n${output.slice(-40).join("\n")}`)), READY_MS);
      void exited!.then(() => reject(new Error(`The server exited:\n${output.slice(-40).join("\n")}`)));
      for (const stream of [child.stdout!, child.stderr!]) createInterface({ input: stream }).on("line", line => {
        output.push(line.slice(0, 600));
        if (line.includes("Server startup recovery complete")) resolve();
      });
    }).finally(() => clearTimeout(timer));
  }

  /** Every input that the provider was given: the start of a turn, or a message steered into a running turn. */
  const providerInputs = () => (existsSync(join(providerDir, "inputs.jsonl")) ? readFileSync(join(providerDir, "inputs.jsonl"), "utf8") : "")
    .split("\n").filter(Boolean).map(line => ({ method: (JSON.parse(line) as { method: string }).method, text: line }));

  /** The inputs that carry this text, by the way the agent was given them. */
  const heard = (text: string) => providerInputs().filter(input => input.text.includes(text)).map(input => input.method);

  afterAll(async () => {
    // A held turn would not end.
    if (providerDir) rmSync(join(providerDir, "HOLD"), { force: true });
    // The agents' programs are children of the server. Cancel their runs first, so that none is left behind.
    for (const companyId of server && db ? companyIds : []) {
      for (const run of await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))) {
        await fetch(`${origin}/api/heartbeat-runs/${run.id}/cancel`, { method: "POST" });
      }
    }
    server?.kill("SIGTERM");
    await exited;
    proxy?.close();
    await db?.$client.end();
    await database?.cleanup();
    // The server keeps some of its folders read only, which a plain removal cannot empty.
    testHome?.cleanup();
  }, 120_000);

  async function api<T = { id: string }>(method: string, path: string, body?: unknown): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 400)}${response.status < 500 ? "" : `\n${output.slice(-80).join("\n")}`}`).toBe(true);
    return (text ? JSON.parse(text) : null) as T;
  }

  /** A company of its own for each case, so that each case reads only its own rows. */
  async function company() {
    const companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    companyIds.push(companyId);
    /** A task that its agent worked on before: the ownership check looks only at a task that had a run. */
    async function task(assigneeAgentId: string) {
      const issueId = (await api("POST", `/companies/${companyId}/issues`, // Its own title: a task with the title of another one can be taken for it.
        { title: `Check the bridge ${randomUUID()}`, status: "backlog", priority: "medium" })).id;
      // A task in progress with no run is waiting for something, here a check tomorrow. Without it, another sweep of the server
      // takes it for a task that was left behind and wakes its agent itself.
      await db.update(issues).set({ status: "in_progress", assigneeAgentId,
        monitorNextCheckAt: new Date(Date.now() + 24 * 60 * 60_000) }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const before = new Date(Date.now() - 2 * 60 * 60_000);
      await db.insert(heartbeatRuns).values({ companyId, agentId: assigneeAgentId, issueId, status: "succeeded", invocationSource: "assignment",
        startedAt: before, finishedAt: before, createdAt: before, contextSnapshot: { issueId, taskId: issueId } });
      return issueId;
    }
    return { companyId, task };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  /** The backends that wait for the task's row in the wake's own lock statement, and are held up by this backend. */
  const wakesWaitingOn = async (holder: number) => await db.execute<{ pid: number; began: string }>(sql`
    select pid, xact_start::text as began from pg_stat_activity
    where wait_event_type = 'Lock' and query like '%"conversation_boundary_comment_id"%from "issues"%for update'
      and ${holder} = any(pg_blocking_pids(pid))`) as unknown as { pid: number; began: string }[];

  /** An agent of the native runtime, on a made-up shared key. Its turns can take a message while they run. */
  async function nativeAgent(c: Company) {
    const key = await api<{ connectionId: string; grantId: string }>("POST", `/companies/${c.companyId}/ai-connections`, {
      provider: "openai", method: "api_key", ownership: "shared", name: "Company key", apiKey: "made-up-openai-key-company", agentIds: [], allAgents: true });
    const { id } = await api("POST", `/companies/${c.companyId}/agents`, { name: "Relay", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId: key.connectionId, grantId: key.grantId } } });
    await waitForCondition("the agent is set up", async () => !["paused", "pending_approval"].includes(
      (await api<{ status: string }>("GET", `/agents/${id}`)).status), STEP_MS);
    return id;
  }

  /** The ownership check, held up while it saves a wake for a message that has none: it first locks the task's row. */
  const checkSavesWaiting = async () => (await db.execute(sql`
    select 1 from pg_stat_activity where wait_event_type = 'Lock'
      and query like 'select "status", "assignee_agent_id", "conversation_agent_id" from "issues"%for update'`) as unknown as unknown[]).length;

  async function scenario() {
    const c = await company(), worker = await nativeAgent(c), issueId = await c.task(worker);
    const taskRuns = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, c.companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const before = new Set((await taskRuns()).map(run => run.id));
    const issueRuns = async () => (await taskRuns()).filter(run => !before.has(run.id));
    const taskWakes = () => db.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, c.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))
      .orderBy(agentWakeupRequests.requestedAt);
    const post = (body: string) => api("POST", `/issues/${issueId}/comments`, { body });
    const release = () => rmSync(join(providerDir, "HOLD"), { force: true });
    const drained = async () => {
      const runs = await issueRuns();
      return runs.length > 0 && runs.every(run => !["queued", "running", "scheduled_retry"].includes(run.status))
        && !(await taskWakes()).some(wake => ["queued", "deferred_issue_execution"].includes(wake.status));
    };
    const settle = async () => {
      release();
      await waitForCondition("run ended and wakes settled", drained, STEP_MS + 30_000);
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: c.companyId });
      await waitForCondition("queue still drained after recovery", drained, STEP_MS);
      return (await issueRuns()).map(run => run.status);
    };
    writeFileSync(join(providerDir, "HOLD"), "");
    return { c, issueId, post, release, settle, taskWakes, issueRuns };
  }

  // The provider gets the id in the opening but plain text on steer. Match each unique body
  // back to its POST, counting a frame once even if it includes both request and history.
  realProcessIt.each(["route first", "check first", "edited"])("%s: steer only a new message or revision", async order => {
    const t = await scenario();
    const { c, issueId } = t;
    const body = `Check the bridge. ${randomUUID()}`;
    const edited = `Updated bridge. ${randomUUID()}`;
    try {
      const resume = proxy.hold(query => query.includes('insert into "issue_comments"'));
      const posted = t.post(body);
      posted.catch(() => undefined);
      let prior = 1;
      try {
        if (order === "route first") {
          await waitForCondition("committed comment", async () => (await db.select({ id: issueComments.id }).from(issueComments)
            .where(eq(issueComments.issueId, issueId))).length === 1, STEP_MS);
          await db.transaction(async tx => {
            await tx.execute(sql`set local deadlock_timeout = '10min'`);
            const [{ holder }] = await tx.execute(sql`select pg_backend_pid() as holder`) as unknown as [{ holder: number }];
            await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
            resume();
            await waitForCondition("route blocked", async () => (await wakesWaitingOn(holder)).length === 1, STEP_MS);
            // Also exercise a deadlock victim on branches that retry wake admission.
            if (process.env.TEST_RETRIED_WAKE === "1") {
              const [first] = await wakesWaitingOn(holder);
              await tx.execute(sql`savepoint victim`);
              await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, c.companyId)).for("update");
              await tx.execute(sql`rollback to savepoint victim`);
              await waitForCondition("retry blocked", async () => (await wakesWaitingOn(holder)).some(
                row => row.pid !== first!.pid || row.began !== first!.began), STEP_MS);
            }
            await waitForCondition("ownership check blocked behind route", async () => await checkSavesWaiting() === 1, STEP_MS + 30_000);
            expect(await wakesWaitingOn(holder)).toHaveLength(1);
          });
        } else {
          await waitForCondition("ownership run opened", () => heard(body).includes("turn/start"), STEP_MS + 30_000);
          expect((await t.taskWakes()).some(w => JSON.stringify(w.payload).includes("wake_lost"))).toBe(true);
          if (order === "edited") await db.update(issueComments).set({ body: edited, updatedAt: new Date() })
            .where(and(eq(issueComments.issueId, issueId), eq(issueComments.body, body)));
          prior = (await t.taskWakes()).length;
        }
      } finally { resume(); }
      const { id } = await posted;
      await waitForCondition("both wakes landed", async () => (await t.taskWakes()).length > prior, STEP_MS);
      await waitForCondition("opening", () => heard(id).includes("turn/start"), STEP_MS);
      const late = `And the third span. ${randomUUID()}`;
      await t.post(late);
      await waitForCondition("distinct message steered", () => heard(late).includes("turn/steer"), STEP_MS);
      const runs = await t.settle();
      expect(heard(id)).toEqual(["turn/start"]);
      if (order === "edited") expect(heard(edited)).toEqual(["turn/steer"]);
      expect({ runs, heard: heard(body), later: heard(late) })
        .toEqual({ runs: ["succeeded"], heard: ["turn/start"], later: ["turn/steer"] });
    } finally { t.release(); }
  }, CASE_MS);

  realProcessIt("a failed start followed by a second message from the same writer", async () => {
    const t = await scenario();
    const first = `Read the first note. ${randomUUID()}`, second = `Read the second note. ${randomUUID()}`;
    const fail = join(providerDir, "FAIL");
    try {
      writeFileSync(fail, "");
      const a = await t.post(first);
      await waitForCondition("first run failed before its turn", async () => (await t.issueRuns()).some(r => r.status === "failed"), STEP_MS);
      expect(heard(first)).toEqual([]);
      rmSync(fail, { force: true });
      const b = await t.post(second);
      await waitForCondition("both messages reached the provider", () => heard(second).length > 0 && heard(first).length > 0, STEP_MS + 60_000);
      const runs = await t.settle();
      expect([heard(a.id), heard(b.id)]).toEqual([["turn/start"], ["turn/start"]]);
      expect(runs.sort()).toEqual(["failed", "succeeded"]);
      expect(heard(first)).toHaveLength(1);
      expect(heard(second)).toHaveLength(1);
    } finally {
      rmSync(fail, { force: true });
      t.release();
    }
  }, CASE_MS);

  realProcessIt("a crash after the seal commits and before the turn starts", async () => {
    const t = await scenario();
    const body = `Remember the red span. ${randomUUID()}`;
    const resume = proxy.hold(query => query.includes('"firstTurnDispatchCommitted":true'));
    try {
      const { id } = await t.post(body);
      await waitForCondition("seal visible", async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, t.c.companyId), sql`${heartbeatRuns.contextSnapshot} ? 'firstTurnQueuedInput'`))).length > 0, STEP_MS);
      server!.kill("SIGKILL");
      await exited;
      expect(heard(body)).toEqual([]);
      resume();
      await startServer();
      await waitForCondition("recovered opening", () => heard(body).length > 0, STEP_MS);
      const runs = await t.settle();
      expect(runs).toEqual(["succeeded"]);
      expect(heard(body)).toEqual(["turn/start"]);
      expect(heard(id)).toEqual(["turn/start"]);
      expect(heard(`· comment ${id} ·`), "not appended again as queued input").toEqual([]);
    } finally { resume(); t.release(); }
  }, CASE_MS + READY_MS);
});
