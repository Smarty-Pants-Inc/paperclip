import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: the attention feed asks, for each failed run it may show, whether the agent has run the same task since. What
// that costs may not grow with the runs the agent had before the failure. The real server runs as its own process over a
// seeded database, its attention route sends the statement, and pg_stat_statements says what the statement read.

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const OLD_RUNS = 3_000;
const DAY = 86_400_000;
// Buffers for one call, over all the failed runs of one feed. With the index on the context's task, only that task's runs
// are read. Without it, the agent's rows are still read, up to one buffer each depending on the index the planner takes
// (about 21,000 here at most), but the old runs' contexts are not: unpacking them reads over 100,000.
const INDEXED_BOUND = 1_000;
const UNINDEXED_BOUND = 40_000;
// heartbeat_runs_<name>: indexes the schema declares that a serving database has had to drop.
const OPTIONAL_RUN_INDEXES = ["company_active_status_created_idx", "company_agent_created_id_idx", "company_bound_issue_updated_idx",
  "company_context_issue_created_idx", "company_cost_pending_idx", "company_ctx_issue_secret_redactions_idx",
  "company_late_receipt_pending_idx", "company_legacy_issue_secret_redactions_idx", "company_live_recovery_action_idx",
  "company_retry_of_active_idx", "legacy_interrupt_queue_idx", "native_succeeded_unpresented_idx",
  "secret_redaction_ctx_issue_idx", "secret_redaction_paperclip_issue_idx"];

/** What the agent ran after the failed run, and so whether the feed still shows the failure. */
const CASES = [
  { name: "no later run", shown: true },
  { name: "an agent with no other run", shown: true },
  { name: "a later run of the task", shown: false },
  { name: "a later run that names the task only by taskId", shown: false },
  { name: "a later native run", shown: false },
  { name: "two later runs in one instant", shown: false },
  { name: "a run of the task in the same instant as the failure", shown: true },
  { name: "a later run of another task", shown: true },
  { name: "another agent's later run of the task", shown: true },
] as const;
type Case = (typeof CASES)[number]["name"];

describe.each([
  { database: "the schema as migrated", dropRunIndexes: false },
  { database: "fewer run indexes", dropRunIndexes: true },
])("what the newer-run check of a real server's attention feed reads: $database", ({ dropRunIndexes }) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let base: string;
  let child: ChildProcess | undefined;
  let exited = false;
  const output: string[] = [];
  // Failures newer than the agent's long history, and failures older than it.
  const recent = { companyId: randomUUID(), prefix: "RCT", failedAt: new Date(Date.now() - 3_600_000), shown: [] as string[] };
  const old = { companyId: randomUUID(), prefix: "OLD", failedAt: new Date(Date.now() - 20 * DAY), shown: [] as string[] };

  /** One failed run on its own open task, with no automatic retry left, and what ran after it. */
  async function seedCase(company: typeof recent, busyId: string, otherId: string, name: Case) {
    const { companyId, failedAt } = company;
    const taskId = randomUUID(), runId = randomUUID();
    let agentId = busyId;
    if (name === "an agent with no other run") {
      agentId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name, role: "engineer" });
    }
    await db.insert(issues).values({ id: taskId, companyId, title: name, status: "in_progress", assigneeAgentId: agentId });
    const run = (context: Record<string, unknown>, at: Date, by = agentId) => ({
      id: randomUUID(), companyId, agentId: by, invocationSource: "automation", status: "succeeded",
      contextSnapshot: context, createdAt: at, startedAt: at, updatedAt: at, finishedAt: at,
    });
    await db.insert(heartbeatRuns).values({ ...run({ issueId: taskId }, failedAt), id: runId, status: "failed", error: "adapter failed" });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "lifecycle",
      message: "Bounded retry exhausted after 4 scheduled attempts; no further automatic retry will be queued" });
    const later = new Date(failedAt.getTime() + 60_000);
    const after = {
      "a later run of the task": [run({ issueId: taskId }, later)],
      "a later run that names the task only by taskId": [run({ taskId }, later)],
      "a later native run": [{ ...run({}, later), runtimeMode: "native" as const, runtimeModeResolvedAt: later,
        nativeIssueId: taskId, issueId: taskId }],
      "two later runs in one instant": [run({ issueId: taskId }, later), run({ taskId }, later)],
      "a run of the task in the same instant as the failure": [run({ issueId: taskId }, failedAt)],
      "a later run of another task": [run({ issueId: randomUUID() }, later)],
      "another agent's later run of the task": [run({ issueId: taskId }, later, otherId)],
    }[name as string];
    if (after) await db.insert(heartbeatRuns).values(after);
    if (CASES.find(entry => entry.name === name)!.shown) company.shown.push(runId);
  }

  async function seedCompany(company: typeof recent) {
    const { companyId, prefix } = company;
    const busyId = randomUUID(), otherId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Made-up company ${prefix}`, issuePrefix: prefix });
    await db.insert(agents).values([
      { id: busyId, companyId, name: "Busy", role: "engineer", runtimeConfig: { heartbeat: { wakeOnDemand: false } } },
      { id: otherId, companyId, name: "Other", role: "engineer", runtimeConfig: { heartbeat: { wakeOnDemand: false } } },
    ]);
    // The busy agent's history, ten to five days old, each context too large to be kept in its row.
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot, created_at, started_at, finished_at)
      select ${companyId}::uuid, ${busyId}::uuid, 'succeeded',
        jsonb_build_object('issueId', gen_random_uuid()::text,
          'pad', (select string_agg(md5(g::text || ':' || part::text), '') from generate_series(1, 600) part)),
        at, at, at
      from (select g, now() - interval '10 days' + g * interval '2 minutes' as at
        from generate_series(1, ${sql.raw(String(OLD_RUNS))}) g) history`);
    for (const { name } of CASES) await seedCase(company, busyId, otherId, name);
  }

  /** Many other agents, so that one agent's runs are a small part of the table, as they are on a serving database. */
  async function seedOtherAgents() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Made-up company ELS", issuePrefix: "ELS" });
    await db.execute(sql`insert into agents (company_id, name, role)
      select ${companyId}::uuid, 'Elsewhere ' || g, 'engineer' from generate_series(1, 60) g`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot, created_at, started_at, finished_at)
      select company_id, id, 'succeeded', jsonb_build_object('issueId', gen_random_uuid()::text),
        now() - interval '10 days', now() - interval '10 days', now() - interval '10 days'
      from agents, generate_series(1, 300) where company_id = ${companyId}::uuid`);
  }

  /** The failed runs one company's feed shows, and what its newer-run statement read. */
  async function readFeed(company: typeof recent) {
    await db.execute(sql`select pg_stat_statements_reset()`);
    const response = await fetch(`${base}/api/companies/${company.companyId}/attention?all=true&includeDismissed=true`);
    expect(response.status).toBe(200);
    const feed = await response.json() as { items: Array<{ sourceKind: string; subject: { id: string } }> };
    const [read] = await db.execute(sql`
      select sum(calls)::int as calls, (sum(shared_blks_hit + shared_blks_read) / sum(calls))::int as buffers
      from pg_stat_statements where dbid = (select oid from pg_database where datname = current_database()) and calls > 0
        and query not like 'EXPLAIN%' and query like '%probe.issue_id%'`
    ) as unknown as Array<{ calls: number | null; buffers: number | null }>;
    expect(read!.calls, "newer-run statements the feed sent").toBeGreaterThan(0);
    return {
      shown: feed.items.filter(item => item.sourceKind === "failed_run").map(item => item.subject.id).sort(),
      buffers: read!.buffers!,
    };
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("attention-newer-run-reads-", { trackPlanning: true });
    db = createDb(database.connectionString);
    await seedOtherAgents();
    await seedCompany(recent);
    await seedCompany(old);
    if (dropRunIndexes) for (const index of OPTIONAL_RUN_INDEXES) await db.execute(sql.raw(`drop index if exists heartbeat_runs_${index}`));
    // Fresh statistics and a set visibility map, so that the plan does not depend on when autovacuum runs.
    await db.execute(sql`vacuum analyze`);
    // The helper preloads the module with planning counts. Count execution only.
    await db.execute(sql.raw("alter database paperclip set pg_stat_statements.track_planning = off"));
    await db.execute(sql`create extension if not exists pg_stat_statements`);

    home = await mkdtemp(join(tmpdir(), "attention-newer-run-reads-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    base = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "attention-newer-run-reads",
        PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
        DATABASE_URL: database.connectionString, DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_PUBLIC_URL: base,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_ENABLED: "false",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline:\n${output.slice(-40).join("\n")}`)), 180_000);
      child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready:\n${output.slice(-40).join("\n")}`)); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 400));
          if (output.length > 400) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
  }, 300_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
  }, 120_000);

  it("shows the same failures, and does not unpack the runs from before them", async () => {
    const read = await readFeed(recent);
    console.log(`failures after the history: ${read.buffers} buffers a call`);
    expect(read.shown).toEqual([...recent.shown].sort());
    expect(read.buffers, "buffers a call").toBeLessThan(dropRunIndexes ? UNINDEXED_BOUND : INDEXED_BOUND);
  }, 120_000);

  it("shows the same failures when the history came after them", async () => {
    const read = await readFeed(old);
    console.log(`failures before the history: ${read.buffers} buffers a call`);
    expect(read.shown).toEqual([...old.shown].sort());
    // Here every run of the history is newer than the failure. Only the index on the context's task, which this
    // database may have had to drop, keeps them from being unpacked.
    if (!dropRunIndexes) expect(read.buffers, "buffers a call").toBeLessThan(INDEXED_BOUND);
  }, 120_000);
});
