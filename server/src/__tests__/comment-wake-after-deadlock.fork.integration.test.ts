// test-budget:allow-standalone-db: fork-only integration test for a comment's wake that is lost when PostgreSQL ends its transaction
// as a deadlock victim; the owning route suites are upstream files that fork cases may not extend
//
// The product runs as its own server process, unmodified, on its own routes, with its scheduler and its ownership check on.
// Outside it, the test owns only locks in the database:
// - a lock on the comments table, which stops the insert of a comment while the route's transaction holds the task's row;
// - a transaction that waits for that row, so it has it as soon as the comment commits, before the wake asks for it. It then asks
//   for the company's row. The wake holds the company's row and waits for the task's row, so the two are a cycle. The test's
//   transaction has a long deadlock_timeout, so the wake is the victim;
// - in case 4c, a lock on the runs table instead, which stops the wake later, when it saves its run. The test then asks for the
//   company's row in the same way;
// - in case 5, the transaction that wins the deadlock also closes the task.
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { realProcessIt, waitForCondition } from "./helpers/native-restart.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const LOST = "failed to wake agent on issue comment";
/** Hang guards, far above a normal step. */
const CASE_MS = 180_000, STEP_MS = 60_000, READY_MS = 180_000;
/** A wake that comes "at once" is there before the ownership check can act, which is 30 seconds after the comment. */
const AT_ONCE_MS = 20_000;
/** A case that counts tries stops here, so that an endless retry fails and does not hang. */
const MOST_TRIES = 10;
/** How often a whole transaction is tried when PostgreSQL ends it as a deadlock victim each time. */
const DEADLOCK_TRIES = 3;

async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  return port;
}

type Tx = Parameters<Parameters<ReturnType<typeof createDb>["transaction"]>[0]>[0];

function latch() {
  let release!: () => void;
  const released = new Promise<void>(resolve => { release = resolve; });
  return { released, release };
}

describe("a comment whose wake is chosen as a deadlock victim", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let testHome: ReturnType<typeof createIsolatedTestHome> | undefined;
  let root = "", origin = "", server: ChildProcess | undefined, exited: Promise<void> | undefined;
  const output: string[] = [], companyIds: string[] = [];
  const secret = randomUUID(), oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("comment-wake-deadlock-");
    const admin = createDb(database.connectionString);
    // The server's own transactions look for a deadlock after this long. The test must close its cycle within it.
    const [{ name }] = await admin.execute<{ name: string }>(sql`select current_database() as name`) as unknown as [{ name: string }];
    await admin.execute(sql.raw(`alter database "${name}" set deadlock_timeout = '3s'`));
    await admin.$client.end();
    db = createDb(database.connectionString);
    testHome = createIsolatedTestHome();
    root = testHome.home;
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    await writeFile(join(root, "config.json"), JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(root, "backups") } },
      logging: { mode: "file", logDir: join(root, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    server = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test",
        PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: process.env.PAPERCLIP_INSTANCE_ID ?? "default",
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_AGENT_JWT_SECRET: secret,
        PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`, PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
        BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
        HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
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
  }, READY_MS + 60_000);

  afterAll(async () => {
    // The agents' programs are children of the server. Cancel their runs first, so that none is left behind.
    for (const companyId of server && db ? companyIds : []) {
      for (const run of await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")))) {
        await fetch(`${origin}/api/heartbeat-runs/${run.id}/cancel`, { method: "POST" });
      }
    }
    server?.kill("SIGTERM");
    await exited;
    await db?.$client.end();
    await database?.cleanup();
    // The server keeps some of its folders read only, which a plain removal cannot empty.
    testHome?.cleanup();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
  }, 120_000);

  async function api<T = { id: string }>(method: string, path: string, body?: unknown, headers: Record<string, string> = {}): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { "content-type": "application/json", ...headers },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 400)}${response.status < 500 ? "" : `\n${output.slice(-80).join("\n")}`}`).toBe(true);
    return (text ? JSON.parse(text) : null) as T;
  }

  /** A company of its own for each case, so that each case reads only its own rows. */
  async function company() {
    const companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    companyIds.push(companyId);
    // The agent's program only waits: a run of it stays running until the test cancels it.
    async function agent(name: string) {
      const [row] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "active", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e", "setInterval(() => {}, 1000)"] },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, permissions: {} }).returning({ id: agents.id });
      return row!.id;
    }
    /** A task that its agent worked on before: the ownership check looks only at a task that had a run. */
    async function task(status: "in_progress" | "in_review", assigneeAgentId: string) {
      const issueId = (await api("POST", `/companies/${companyId}/issues`, // Its own title: a task with the title of another one can be taken for it.
        { title: `Check the bridge ${randomUUID()}`, status: "backlog", priority: "medium" })).id;
      // A task in progress with no run is waiting for something, here a check tomorrow. Without it, another sweep of the server
      // takes it for a task that was left behind and wakes its agent itself.
      await db.update(issues).set({ status, assigneeAgentId,
        ...(status === "in_progress" ? { monitorNextCheckAt: new Date(Date.now() + 24 * 60 * 60_000) } : {}) }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const before = new Date(Date.now() - 2 * 60 * 60_000);
      await db.insert(heartbeatRuns).values({ companyId, agentId: assigneeAgentId, issueId, status: "succeeded", invocationSource: "assignment",
        startedAt: before, finishedAt: before, createdAt: before, contextSnapshot: { issueId, taskId: issueId } });
      return issueId;
    }
    const wakesFor = (issueId: string, commentId: string) => db.select({ id: agentWakeupRequests.id, reason: agentWakeupRequests.reason,
      status: agentWakeupRequests.status, runId: agentWakeupRequests.runId, requestedAt: agentWakeupRequests.requestedAt }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
        sql`(${agentWakeupRequests.payload}->>'commentId' = ${commentId}
          or coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb) ? ${commentId})`));
    /** The runs that this comment's wakes made. */
    async function runsFor(issueId: string, commentId: string) {
      const ids = new Set((await wakesFor(issueId, commentId)).flatMap(wake => wake.runId ? [wake.runId] : []));
      return (await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)))).filter(run => ids.has(run.id));
    }
    return { companyId, agent, task, wakesFor, runsFor };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  /** An agent with a run of its own, which can comment on another agent's task. */
  async function commentingAgent(c: Company) {
    const agentId = await c.agent("Reviewer");
    const run = await api<{ id: string }>("POST", `/agents/${agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual" });
    await waitForCondition("the commenting agent's run is running", async () => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, c.companyId), eq(heartbeatRuns.id, run.id))))[0]?.status === "running", STEP_MS);
    const token = createLocalAgentJwt(agentId, c.companyId, "process", run.id);
    expect(token, "agent token").toBeTruthy();
    return { authorization: `Bearer ${token}`, "x-paperclip-run-id": run.id };
  }

  /** The backends that wait for the task's row in the wake's own lock statement, and are held up by this backend. */
  const wakesWaitingOn = async (holder: number) => await db.execute<{ pid: number; began: string }>(sql`
    select pid, xact_start::text as began from pg_stat_activity
    where wait_event_type = 'Lock' and query like '%"conversation_boundary_comment_id"%from "issues"%for update'
      and ${holder} = any(pg_blocking_pids(pid))`) as unknown as { pid: number; began: string }[];

  /** The backends that wait to save a run, and are held up by this backend. */
  const runSavesWaitingOn = async (holder: number) => await db.execute<{ pid: number; began: string }>(sql`
    select pid, xact_start::text as began from pg_stat_activity
    where wait_event_type = 'Lock' and query like 'insert into "heartbeat_runs"%'
      and ${holder} = any(pg_blocking_pids(pid))`) as unknown as { pid: number; began: string }[];

  /** True once the server has logged that it lost the wake of a comment on this task. */
  const lostLogged = (issueId: string) => output.some(line => line.includes(LOST) && line.includes(issueId));

  /** The lock that this backend waits for, if it waits for one. */
  const waitsForLock = async (pid: number) => ((await db.execute(sql`
    select 1 from pg_stat_activity where pid = ${pid} and wait_event_type = 'Lock'`)) as unknown as unknown[]).length > 0;

  /**
   * Posts a comment and takes the task's row between the comment's commit and its wake. Then `during` runs in the transaction that
   * holds the row, while the route goes on to its wake. That transaction commits when `during` returns.
   */
  async function commentWhileHoldingTask(c: Company, issueId: string, headers: Record<string, string>,
    during: (tx: Tx, holder: number) => Promise<void>) {
    const body = `Please look at the second span. ${randomUUID()}`;
    const gateTaken = latch(), openGate = latch();
    // Lets the comment table be read, and stops an insert into it.
    const gate = db.transaction(async tx => {
      await tx.execute(sql`lock table issue_comments in share mode`);
      gateTaken.release();
      await openGate.released;
    });
    await gateTaken.released;
    const posted = api("POST", `/issues/${issueId}/comments`, { body }, headers);
    posted.catch(() => undefined);
    try {
      await waitForCondition("the insert of the comment waits", async () => ((await db.execute(sql`
        select 1 from pg_locks where relation = 'issue_comments'::regclass and not granted`)) as unknown as unknown[]).length > 0, STEP_MS);
      await db.transaction(async tx => {
        await tx.execute(sql`set local deadlock_timeout = '10min'`);
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`) as unknown as [{ pid: number }];
        // Waits behind the comment's transaction, which holds the row.
        const taken = Promise.resolve(tx.select({ id: issues.id }).from(issues)
          .where(and(eq(issues.companyId, c.companyId), eq(issues.id, issueId))).for("update"));
        taken.catch(() => undefined);
        await waitForCondition("the test waits for the task's row", () => waitsForLock(pid), STEP_MS);
        openGate.release();
        await gate;
        await taken;
        await during(tx, pid);
      });
    } finally {
      openGate.release();
      await gate;
    }
    const comment = await posted;
    const [row] = await db.select({ id: issueComments.id, createdAt: issueComments.createdAt, authorType: issueComments.authorType })
      .from(issueComments)
      .where(and(eq(issueComments.companyId, c.companyId), eq(issueComments.issueId, issueId), eq(issueComments.body, body)));
    expect(row!.id).toBe(comment.id);
    return row!;
  }

  /** Closes the cycle: asks for the company's row while the wake holds it and waits for the task. Returns when the wake is gone. */
  async function makeWakeTheVictim(tx: Tx, companyId: string) {
    await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("update");
  }

  /**
   * Ends every try of the wake as a deadlock victim, as soon as `waiting` shows it held up by this transaction, until the server
   * logs the wake as lost. Returns the number of tries.
   */
  async function deadlockEveryTry(tx: Tx, companyId: string, issueId: string, waiting: () => Promise<{ pid: number; began: string }[]>) {
    const seen = new Set<string>();
    while (seen.size < MOST_TRIES) {
      let next = false;
      await waitForCondition("another try of the wake waits, or the wake is logged as lost", async () => {
        next = (await waiting()).some(one => !seen.has(`${one.pid} ${one.began}`) && !!seen.add(`${one.pid} ${one.began}`));
        return next || lostLogged(issueId);
      }, STEP_MS);
      if (!next) break;
      // Take the company's row and give it back, so that the next try can take its first lock. What held this try up stays held.
      await tx.execute(sql`savepoint one_try`);
      await makeWakeTheVictim(tx, companyId);
      await tx.execute(sql`rollback to savepoint one_try`);
    }
    return seen.size;
  }

  /** A comment whose first wake PostgreSQL ends as the victim of a deadlock. */
  async function commentWithDeadlockedWake(c: Company, issueId: string, headers: Record<string, string> = {}) {
    return commentWhileHoldingTask(c, issueId, headers, async (tx, holder) => {
      await waitForCondition("the wake waits for the task's row", async () => (await wakesWaitingOn(holder)).length === 1, STEP_MS);
      // The test's transaction cannot get the company's row unless the wake's transaction is rolled back: the wake waits for us.
      await makeWakeTheVictim(tx, c.companyId);
    });
  }

  /**
   * Makes the check run past its 30 seconds. A second person's comment with no wake, saved after the case's comment, is one that the
   * check does repair. When it has its run, the check has also looked at the case's comment.
   */
  async function ownershipCheckRanSince(c: Company, caseIssueId: string) {
    const agentId = await c.agent("Witness");
    const issueId = await c.task("in_progress", agentId);
    expect(issueId).not.toBe(caseIssueId);
    const [witness] = await db.insert(issueComments).values({ companyId: c.companyId, issueId, authorType: "user", authorUserId: "local-board",
      body: "A comment that was saved with no wake." }).returning({ id: issueComments.id });
    await waitForCondition("the ownership check wakes the witness", async () => (await c.runsFor(issueId, witness!.id)).length > 0, STEP_MS + 30_000);
    // No route saved the witness, so only the check could wake it.
    expect(output.some(line => line.includes("ownership reconciliation report")), "the check reported what it found").toBe(true);
  }

  /** What the comment got: whether at once, and, after the ownership check ran, how many wakes and runs. */
  async function outcome(c: Company, issueId: string, comment: { id: string; createdAt: Date }) {
    const deadline = comment.createdAt.getTime() + AT_ONCE_MS;
    let atOnce = false;
    await waitForCondition("the comment's run, a lost wake, or the comment's deadline", async () => {
      if (Date.now() > deadline) return true;
      if ((await c.runsFor(issueId, comment.id)).length === 0) return lostLogged(issueId);
      // The run's createdAt dates the transaction, not when the committed run became visible.
      atOnce = Date.now() <= deadline;
      return true;
    }, STEP_MS);
    await ownershipCheckRanSince(c, issueId);
    // The check gives a comment 30 seconds for its own wake. This one is older than that.
    expect(Date.now() - comment.createdAt.getTime()).toBeGreaterThan(30_000);
    const wakes = await c.wakesFor(issueId, comment.id), runs = await c.runsFor(issueId, comment.id);
    const [task] = await db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, c.companyId), eq(issues.id, issueId)));
    console.log(JSON.stringify({ issueId, taskStatus: task!.status, lostWakeLogged: lostLogged(issueId), atOnce, wakes: wakes.map(wake => ({
      reason: wake.reason, status: wake.status, runId: wake.runId, secondsAfterComment: Math.round((wake.requestedAt.getTime() - comment.createdAt.getTime()) / 100) / 10 })),
      runs: runs.length }));
    return { atOnce, wakes: wakes.length, runs: runs.length };
  }

  realProcessIt("1: an agent's comment that wakes another agent still gives one wake and one run at once", async () => {
    const c = await company(), issueId = await c.task("in_progress", await c.agent("Worker")), headers = await commentingAgent(c);
    const comment = await commentWithDeadlockedWake(c, issueId, headers);
    expect(comment.authorType).toBe("agent");
    expect(await outcome(c, issueId, comment)).toEqual({ atOnce: true, wakes: 1, runs: 1 });
  }, CASE_MS);

  realProcessIt("2: a person's comment on a task in review still gives one wake and one run at once", async () => {
    const c = await company(), issueId = await c.task("in_review", await c.agent("Worker"));
    const comment = await commentWithDeadlockedWake(c, issueId);
    expect(await outcome(c, issueId, comment)).toEqual({ atOnce: true, wakes: 1, runs: 1 });
  }, CASE_MS);

  realProcessIt("3: a person's comment on a task in progress is woken at once, and the check adds no second wake", async () => {
    const c = await company(), issueId = await c.task("in_progress", await c.agent("Worker"));
    const comment = await commentWithDeadlockedWake(c, issueId);
    expect(await outcome(c, issueId, comment)).toEqual({ atOnce: true, wakes: 1, runs: 1 });
  }, CASE_MS);

  realProcessIt("4a (control): another database error in the same place is not tried again", async () => {
    const c = await company(), issueId = await c.task("in_review", await c.agent("Worker"));
    let tries = 0;
    const comment = await commentWhileHoldingTask(c, issueId, {}, async (_tx, holder) => {
      const seen = new Set<string>();
      // The task's row stays held, so a second try would be seen waiting here and no log line would come.
      await waitForCondition("the wake ends", async () => {
        for (const waiting of await wakesWaitingOn(holder)) {
          if (seen.has(`${waiting.pid} ${waiting.began}`)) continue;
          seen.add(`${waiting.pid} ${waiting.began}`);
          await db.execute(sql`select pg_cancel_backend(${waiting.pid})`);
        }
        return lostLogged(issueId) || seen.size >= MOST_TRIES;
      }, STEP_MS);
      tries = seen.size;
    });
    console.log(JSON.stringify({ issueId, case: "4a", tries, lostWakeLogged: lostLogged(issueId) }));
    expect({ tries, lost: lostLogged(issueId), wakes: (await c.wakesFor(issueId, comment.id)).length }).toEqual({ tries: 1, lost: true, wakes: 0 });
  }, CASE_MS);

  realProcessIt("4b: a deadlock on every try is tried three times, then ends with the log line", async () => {
    const c = await company(), issueId = await c.task("in_review", await c.agent("Worker"));
    let tries = 0;
    const comment = await commentWhileHoldingTask(c, issueId, {}, async (tx, holder) => {
      tries = await deadlockEveryTry(tx, c.companyId, issueId, () => wakesWaitingOn(holder));
    });
    await waitForCondition("the lost wake is logged", () => lostLogged(issueId), STEP_MS);
    console.log(JSON.stringify({ issueId, case: "4b", tries, lostWakeLogged: lostLogged(issueId) }));
    expect(tries).toBe(DEADLOCK_TRIES);
    expect(await c.wakesFor(issueId, comment.id)).toEqual([]);
    expect(output.some(line => line.includes("deadlock detected"))).toBe(true);
  }, CASE_MS);

  realProcessIt("4c (control): a deadlock after the wake's decision has started is not tried again", async () => {
    const c = await company(), issueId = await c.task("in_review", await c.agent("Worker"));
    const body = `Please look at the second span. ${randomUUID()}`;
    let tries = 0, posted: Promise<unknown> | undefined;
    await db.transaction(async tx => {
      await tx.execute(sql`set local deadlock_timeout = '10min'`);
      // Lets runs be read, and stops a run from being saved. The wake saves its run only after it has decided to start one.
      await tx.execute(sql`lock table heartbeat_runs in share mode`);
      const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`) as unknown as [{ pid: number }];
      posted = api("POST", `/issues/${issueId}/comments`, { body });
      posted.catch(() => undefined);
      tries = await deadlockEveryTry(tx, c.companyId, issueId, () => runSavesWaitingOn(pid));
    });
    await posted;
    const [comment] = await db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.companyId, c.companyId), eq(issueComments.issueId, issueId), eq(issueComments.body, body)));
    console.log(JSON.stringify({ issueId, case: "4c", tries, lostWakeLogged: lostLogged(issueId) }));
    expect({ tries, lost: lostLogged(issueId), wakes: (await c.wakesFor(issueId, comment!.id)).length }).toEqual({ tries: 1, lost: true, wakes: 0 });
  }, CASE_MS);

  realProcessIt("5: a task that is closed before the second try does not start its agent", async () => {
    const c = await company(), agentId = await c.agent("Worker");
    const closed: { status: "done" | "cancelled"; issueId: string; commentId: string }[] = [];
    for (const status of ["done", "cancelled"] as const) {
      const issueId = await c.task("in_progress", agentId);
      // The transaction that wins the deadlock is the one that closes the task, so the second try finds it closed.
      const comment = await commentWhileHoldingTask(c, issueId, {}, async (tx, holder) => {
        await waitForCondition("the wake waits for the task's row", async () => (await wakesWaitingOn(holder)).length === 1, STEP_MS);
        await makeWakeTheVictim(tx, c.companyId);
        await tx.update(issues).set({ status, ...(status === "done" ? { completedAt: new Date() } : { cancelledAt: new Date() }) })
          .where(and(eq(issues.companyId, c.companyId), eq(issues.id, issueId)));
      });
      closed.push({ status, issueId, commentId: comment.id });
    }
    await ownershipCheckRanSince(c, closed[0]!.issueId);
    // The second try can save a run, as a wake does that waited for the close without a deadlock. The server then ends that run
    // before it starts the agent's program.
    const found = await Promise.all(closed.map(async ({ status, issueId, commentId }) => {
      const [task] = await db.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, c.companyId), eq(issues.id, issueId)));
      const ids = new Set((await c.runsFor(issueId, commentId)).map(run => run.id));
      const runs = (await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, pid: heartbeatRuns.processPid }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, c.companyId), eq(heartbeatRuns.issueId, issueId)))).filter(run => ids.has(run.id));
      return { closedAs: status, task: task!.status, lost: lostLogged(issueId), agentStarted: runs.some(run => run.pid !== null),
        runsLeft: runs.filter(run => run.status !== "cancelled").length };
    }));
    console.log(JSON.stringify({ case: "5", found }));
    expect(found).toEqual(["done", "cancelled"].map(status => (
      { closedAs: status, task: status, lost: false, agentStarted: false, runsLeft: 0 })));
  }, CASE_MS);
});
