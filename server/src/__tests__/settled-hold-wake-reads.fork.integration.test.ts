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
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: the server looks at each saved wake again and again, and among other things for a settled hold the wake waited
// behind. What that read costs may not grow with the agent's finished tasks or the company's status decisions. The real
// server runs as its own process over a seeded database, and its saved-wake worker sends the statement. One saved wake at
// a time is signalled by its id, so what the statement read and whether it found a hold, taken from
// pg_stat_statements, belong to that wake.

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const HISTORY = 6_000;
// Mean buffers for each call. A walk of the agent's tasks or of the company's decision effects reads hundreds.
const BUFFER_BOUND = 100;
// heartbeat_runs_<name>: indexes the schema declares that a serving database has had to drop.
const OPTIONAL_RUN_INDEXES = ["company_active_status_created_idx", "company_agent_created_id_idx", "company_bound_issue_updated_idx",
  "company_context_issue_created_idx", "company_cost_pending_idx", "company_ctx_issue_secret_redactions_idx",
  "company_late_receipt_pending_idx", "company_legacy_issue_secret_redactions_idx", "company_live_recovery_action_idx",
  "company_retry_of_active_idx", "legacy_interrupt_queue_idx", "native_succeeded_unpresented_idx",
  "secret_redaction_ctx_issue_idx", "secret_redaction_paperclip_issue_idx"];
const DISPATCH_ACTOR = "native-status-wake-dispatch:";

type Kind = "plain comment" | "names the hold" | "waited on a dependency" | "status-decision retry";

describe.each([
  { database: "the schema as migrated", dropRunIndexes: false },
  { database: "fewer run indexes", dropRunIndexes: true },
])("the settled-hold read of a saved wake on a real server process: $database", ({ dropRunIndexes }) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let child: ChildProcess | undefined;
  let exited = false;
  const output: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID();

  /** Status decisions reference work assessments, which this read never touches: write them with the checks off. */
  const writeDecisions = (statements: string[]) => db.transaction(async tx => {
    await tx.execute(sql`set local session_replication_role = replica`);
    for (const statement of statements) await tx.execute(sql.raw(statement));
  });

  async function seedHistory() {
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: "MUC" });
    // Wakes on demand are off, so a wake that found its hold stays saved and starts no run.
    await db.insert(agents).values({ id: agentId, companyId, name: "Busy", role: "engineer", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
    await db.execute(sql`insert into issues (company_id, title, description, status, assignee_agent_id)
      select ${companyId}::uuid, 'Finished ' || g, repeat(md5(g::text), 40), 'done', ${agentId}::uuid
      from generate_series(1, ${sql.raw(String(HISTORY))}) g`);
    await db.execute(sql`insert into issue_recovery_actions (company_id, source_issue_id, kind, status, cause, fingerprint, next_action, evidence)
      select company_id, id, 'active_run_watchdog', 'resolved', 'seeded', 'seeded', 'none', jsonb_build_object('runId', gen_random_uuid())
      from issues where company_id = ${companyId}::uuid`);
    await writeDecisions([
      `insert into status_decisions (company_id, issue_id, run_id, assessment_id, decision_version, policy_version, from_status,
         to_status, reason_code, decision_json, decision_digest, application_state)
       select company_id, id, gen_random_uuid(), gen_random_uuid(), 1, 'seeded', 'in_progress', 'done', 'seeded', '{}', id::text, 'applied'
       from issues where company_id = '${companyId}'`,
      `insert into status_decision_effects (company_id, issue_id, decision_id, ordinal, effect_kind, target_type, target_id,
         idempotency_key, payload)
       select company_id, issue_id, id, 0, 'notify', 'issue', issue_id::text, id::text, jsonb_build_object('body', repeat('x', 600))
       from status_decisions where company_id = '${companyId}'`,
    ]);
  }

  /** One saved wake on a new open task whose failed run a hold has since settled. */
  async function saveWake(kind: Kind, taskIdInPayload: (taskId: string) => string | undefined) {
    // The task id starts with a letter, so writing it in capitals always changes it.
    const taskId = `a${randomUUID().slice(1)}`, runId = randomUUID(), holdId = randomUUID(), wakeId = randomUUID(), decisionId = randomUUID();
    const commentId = randomUUID(), started = new Date(Date.now() - 120_000), ended = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: taskId, companyId, title: kind, status: "in_progress", assigneeAgentId: agentId });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId: taskId, authorUserId: "board", body: "Please look." });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "failed", runtimeMode: "native",
      runtimeModeResolvedAt: started, nativeIssueId: taskId, issueId: taskId, contextSnapshot: { issueId: taskId },
      createdAt: started, startedAt: started, finishedAt: ended });
    await db.insert(issueRecoveryActions).values({ id: holdId, companyId, sourceIssueId: taskId, kind: "active_run_watchdog",
      status: "resolved", cause: "seeded", fingerprint: "seeded", nextAction: "none", evidence: { runId } });
    if (kind === "status-decision retry") await writeDecisions([
      `insert into status_decisions (id, company_id, issue_id, run_id, assessment_id, decision_version, policy_version, from_status,
         to_status, reason_code, decision_json, decision_digest, application_state)
       values ('${decisionId}', '${companyId}', '${taskId}', '${runId}', gen_random_uuid(), 1, 'seeded', 'in_progress', 'in_progress',
         'seeded', '{}', 'retry', 'applied')`,
      `insert into status_decision_effects (company_id, issue_id, decision_id, ordinal, effect_kind, target_type, target_id,
         idempotency_key, payload)
       values ('${companyId}', '${taskId}', '${decisionId}', 0, 'schedule_retry', 'agent_wakeup_request', '${wakeId}', '${decisionId}', '{}')`,
    ]);
    const inPayload = taskIdInPayload(taskId), wakeReason = kind === "waited on a dependency" ? "issue_blockers_resolved" : "issue_commented";
    const written = new Date(Date.now() - 90_000);
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, status: "deferred_issue_execution",
      source: "automation", reason: kind === "plain comment" ? "issue_commented" : "issue_execution_deferred",
      requestedAt: written, createdAt: written, updatedAt: written, requestedByActorType: "system",
      requestedByActorId: kind === "status-decision retry" ? `${DISPATCH_ACTOR}${wakeId}` : null,
      idempotencyKey: kind === "status-decision retry" ? `native-status:${decisionId}:retry` : null,
      payload: {
        ...(inPayload === undefined ? {} : { issueId: inPayload }),
        ...(kind === "names the hold" ? { executionWait: { reason: "execution_recovery", recoveryActionId: holdId } } : {}),
        _paperclipWakeContext: { wakeReason, wakeCommentIds: [commentId] },
      } });
    return wakeId;
  }

  /** The settled-hold read of one saved wake: it names the company and the request, and joins the holds. */
  const settledHoldReads = async () => (await db.execute(sql`
    select calls::int as calls, rows::int as found, ((shared_blks_hit + shared_blks_read) / calls)::int as buffers
    from pg_stat_statements where dbid = (select oid from pg_database where datname = current_database()) and calls > 0
      and query not like 'EXPLAIN%' and query like '%inner join "issue_recovery_actions"%' and query like '%retry_decision%'
      and query like '%"agent_wakeup_requests"."company_id" = $% and "agent_wakeup_requests"."id" = $%'`)
  ) as unknown as Array<{ calls: number; found: number; buffers: number }>;

  /**
   * Saves one wake, signals the server to read that wake, and takes it out of the queue again. Every counted call
   * between the reset and the read is this wake's: the wake before it was already out of the queue.
   */
  async function readOf(kind: Kind, taskIdInPayload: (taskId: string) => string | undefined = taskId => taskId) {
    await db.execute(sql`select pg_stat_statements_reset()`);
    const wakeId = await saveWake(kind, taskIdInPayload);
    // What a server process sends when it commits work for one saved wake: a hint with its company and request ids.
    await db.execute(sql`select pg_notify('paperclip_work_v1', ${JSON.stringify({ version: 1, origin: "seeding-process",
      topic: "deferred-execution-receipts", hints: [JSON.stringify({ companyId, requestId: wakeId })] })})`);
    // A statement that raised an error is not counted, so a counted call also shows that it ran.
    await expect.poll(async () => (await settledHoldReads())[0]?.calls ?? 0, { timeout: 60_000, interval: 100 })
      .toBeGreaterThan(0);
    const reads = await settledHoldReads();
    await db.execute(sql`update agent_wakeup_requests set status = 'cancelled', finished_at = now() where id = ${wakeId}`);
    expect(reads).toHaveLength(1);
    const { calls, found, buffers } = reads[0]!;
    return { found: found / calls, buffers };
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("settled-hold-wake-reads-", { trackPlanning: true });
    db = createDb(database.connectionString);
    await seedHistory();
    if (dropRunIndexes) for (const index of OPTIONAL_RUN_INDEXES) await db.execute(sql.raw(`drop index if exists heartbeat_runs_${index}`));
    await db.execute(sql`analyze`);
    // The helper preloads the module with planning counts. Count execution only.
    await db.execute(sql.raw("alter database paperclip set pg_stat_statements.track_planning = off"));
    await db.execute(sql`create extension if not exists pg_stat_statements`);

    home = await mkdtemp(join(tmpdir(), "settled-hold-wake-reads-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "settled-hold-wake-reads",
        PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
        DATABASE_URL: database.connectionString, DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
        // Listen for the work another process commits, as a second server on this database would tell it.
        PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host,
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

  it("finds the settled hold of each kind of waiting wake without reading the history", async () => {
    const found: Record<string, number> = {}, buffers: Record<string, number> = {};
    for (const kind of ["plain comment", "names the hold", "waited on a dependency", "status-decision retry"] as const) {
      const read = await readOf(kind);
      found[kind] = read.found;
      buffers[kind] = read.buffers;
    }
    console.log(`buffers a call: ${JSON.stringify(buffers)}`);
    // All but the plain comment waited behind the hold.
    expect(found).toEqual({ "plain comment": 0, "names the hold": 1, "waited on a dependency": 1, "status-decision retry": 1 });
    for (const [kind, read] of Object.entries(buffers)) expect.soft(read, `${kind}: ${read} buffers a call`).toBeLessThan(BUFFER_BOUND);
  }, 240_000);

  it("finds nothing, and fails nothing, for a task id the database did not write", async () => {
    const payloads: Array<[string, (taskId: string) => string | undefined]> = [
      ["not a uuid", () => "not-a-task-id"],
      ["missing", () => undefined],
      ["in capitals", taskId => taskId.toUpperCase()],
    ];
    const found: Record<string, number> = {}, buffers: Record<string, number> = {};
    for (const kind of ["names the hold", "status-decision retry"] as const) {
      for (const [name, payload] of payloads) {
        const read = await readOf(kind, payload);
        found[`${kind}, ${name}`] = read.found;
        buffers[`${kind}, ${name}`] = read.buffers;
      }
    }
    console.log(`buffers a call, task ids not written by the database: ${JSON.stringify(buffers)}`);
    expect(found).toEqual(Object.fromEntries(Object.keys(found).map(name => [name, 0])));
    for (const [name, read] of Object.entries(buffers)) expect.soft(read, `${name}: ${read} buffers a call`).toBeLessThan(BUFFER_BOUND);
  }, 360_000);
});
