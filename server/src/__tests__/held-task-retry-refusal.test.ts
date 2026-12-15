// Fork-only: an ordinary Retry on a task under a board hold (on the task or a parent) is accepted,
// waits on the hold, and runs once after release. Only a Retry that would start saved-work recovery is refused.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
import { randomUUID } from "node:crypto";
import { symlink } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { beforeAll, describe, expect, it } from "vitest";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_MAINTENANCE_BOOT_TEST_DATABASE_URL");
const databaseSupport = await maintenanceDatabaseSupport(externalDatabaseUrl);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping held-task Retry tests: ${databaseSupport.reason ?? "unsupported environment"}`);
const heldTest = it.extend<{ databaseUrl: string }>({
  databaseUrl: async ({}, use) => {
    const temporary = externalDatabaseUrl ? undefined : await startEmbeddedPostgresTestDatabase("held-task-retry-");
    const databaseUrl = externalDatabaseUrl ?? temporary!.connectionString;
    try {
      if (externalDatabaseUrl) {
        if (!new URL(databaseUrl).pathname.endsWith("_test")) throw new Error("Held-task Retry tests require an owned disposable _test database");
        const fixture = createDb(databaseUrl, { maxConnections: 1 });
        try {
          const tables = await fixture.$client<{ tablename: string }[]>`select tablename from pg_tables where schemaname='public'`;
          if (tables.length) await fixture.$client.unsafe(`truncate ${tables.map(table => `"${table.tablename.replaceAll('"', '""')}"`).join(",")} cascade`);
        } finally { await fixture.$client.end(); }
      }
      await use(databaseUrl);
    } finally { await temporary?.cleanup(); }
  },
});

async function settleClock(server: Awaited<ReturnType<typeof startMaintenanceServer>>) {
  for (let step = 0; step < 60; step++) {
    if (server.proxy.pending === 0 && (await server.snapshot()).idle.active === 0) return server.settled(100);
    if (server.proxy.pending === 0) await server.advance(1_000);
    await delay(50);
  }
  return server.settled();
}

async function until(label: string, check: () => Promise<boolean>) {
  const deadline = Date.now() + 45_000;
  while (!await check()) {
    if (Date.now() >= deadline) throw new Error(`Did not observe ${label}`);
    await delay(25);
  }
}

type ProcessFailure = "bootstrap" | "exit";

async function withFailure(
  databaseUrl: string,
  failure: ProcessFailure,
  run: (context: Awaited<ReturnType<typeof failProcess>>) => Promise<void>,
) {
  const server = await startMaintenanceServer(databaseUrl);
  const db = createDb(databaseUrl, { maxConnections: 3 });
  try {
    await run(await failProcess(server, db, failure));
  } finally {
    // Closing the gate connection first also frees the worker on assertion failure.
    try {
      await db.$client.end({ timeout: 1 });
    } finally {
      await server.stop();
      if (externalDatabaseUrl) {
        const cleanup = createDb(databaseUrl, { maxConnections: 1 });
        try {
          await cleanup.$client.unsafe(`drop trigger if exists retry_completion_gate on agent_wakeup_requests;
            drop trigger if exists retry_dispatch_gate on agent_wakeup_requests;
            drop trigger if exists retry_release_gate on activity_log;
            drop function if exists held_retry_gate()`);
        } finally { await cleanup.$client.end(); }
      }
    }
  }
}

async function failProcess(
  server: Awaited<ReturnType<typeof startMaintenanceServer>>,
  db: ReturnType<typeof createDb>,
  failure: ProcessFailure,
) {
  const sql = db.$client;
  await server.settled(100);
  const company = await server.api<{ id: string }>("POST", "/companies", { name: "Retry during completion" });
  const other = randomUUID();
  for (const id of ["local-board", other]) {
    await db.insert(authUsers).values({ id, name: "Operator", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: id, status: "active", membershipRole: "owner" }).onConflictDoNothing();
  }
  const board = await boardAuthService(db).createNamedBoardApiKey({ userId: other, name: "Retry operator" });
  // A temporarily unavailable executable produces a retryable bootstrap failure.
  // Unlike exit 1, no process started. Restore it before clicking Retry.
  const command = failure === "bootstrap" ? `${server.directory}/node` : process.execPath;
  const script = failure === "bootstrap" ? "console.log('held-retry-proof')" : `
    const fs = require('node:fs');
    const marker = ${JSON.stringify(server.directory + "/started")};
    if (!fs.existsSync(marker)) {
      fs.writeFileSync(marker, 'first');
      process.exit(1);
    } else console.log('held-retry-proof');`;
  const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Process", adapterType: "process", status: "idle", lifecycleState: "ready",
    adapterConfig: { command, args: ["-e", script], cwd: process.cwd() },
    runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
  const [parent] = await db.insert(issues).values({ companyId: company.id, title: "Parent", status: "todo", responsibleUserId: "local-board" }).returning();
  await server.settled(100);
  const [task] = await db.insert(issues).values({ companyId: company.id, title: "Task", status: "todo", parentId: parent!.id,
    assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();

  // Completion publishes the failure before settling its wake and releasing the issue.
  const lock = await sql.reserve();
  await lock`select pg_advisory_lock(13680444)`;
  await sql.unsafe(`create function held_retry_gate() returns trigger language plpgsql as $$begin
    perform pg_advisory_xact_lock(tg_argv[0]::bigint); return new; end$$;
    create trigger retry_completion_gate before update on agent_wakeup_requests
    for each row when (new.status = 'failed') execute function held_retry_gate('13680444')`);
  const source = await server.api<{ id: string }>("POST", `/agents/${agent!.id}/heartbeat/invoke`, { payload: { issueId: task!.id } });
  await until("source wake waiting to settle", async () => (await sql`select 1 from pg_locks where locktype='advisory' and objid=13680444 and not granted`).length > 0);
  const [failed] = await sql`select status, responsible_user_id, result_json->'executionRecovery' as recovery,
    result_json->>'failureCause' as cause from heartbeat_runs where id=${source.id}`;
  expect(failed?.responsible_user_id).toBe("local-board");
  expect(failed).toMatchObject(failure === "bootstrap"
    ? { status: "failed", recovery: { kind: "bootstrap", providerWorkStarted: false } }
    : { status: "failed", recovery: null, cause: "exit_code_1" });
  if (failure === "bootstrap") await symlink(process.execPath, command);
  const finish = async () => {
    await lock`select pg_advisory_unlock(13680444)`;
    lock.release();
    await until("source completion", async () => (await sql`select 1 from agents a, issues i, agent_wakeup_requests w
      where a.id=${agent!.id} and (a.status <> 'running' or exists (select 1 from heartbeat_runs where retry_of_run_id=${source.id}))
        and i.id=${task!.id} and i.execution_run_id is distinct from ${source.id}::uuid
        and w.id=(select wakeup_request_id from heartbeat_runs where id=${source.id}) and w.status='failed'`).length > 0);
  };
  const retry = async () => {
    const response = await fetch(`http://127.0.0.1:${server.port}/api/issues/${task!.id}/retry`, {
      method: "POST", signal: AbortSignal.timeout(30_000), headers: { "Content-Type": "application/json", Authorization: `Bearer ${board.token}` },
      body: JSON.stringify({ observedRunId: source.id, idempotencyKey: randomUUID() }),
    });
    const receipt = await response.json() as { accepted: boolean; requestId: string };
    expect(response.status, JSON.stringify(receipt)).toBe(202);
    expect(receipt.accepted).toBe(true);
    return receipt.requestId;
  };
  const read = async (id: string) => (await sql`select w.id, w.status, w.error, w.run_id,
    w.payload->'executionWait'->>'reason' as reason, i.status as issue
    from agent_wakeup_requests w, issues i where w.id=${id} and i.id=${task!.id}`)[0]!;
  const runs = async () => sql`select h.id, h.status, h.retry_of_run_id,
    h.context_snapshot->>'wakeReason' as reason, h.context_snapshot->>'taskRetryRequestId' as retry,
    h.responsible_user_id as actor, c.responsible_user_id as identity, c.status as identity_status, c.cause, h.stdout_excerpt
    from heartbeat_runs h left join run_identity_contexts c on h.active_identity_context_id=c.id where h.agent_id=${agent!.id} order by h.created_at`;
  const succeeded = async (id: string) => {
    await until("Retry outcome", async () => ["cancelled", "skipped", "failed"].includes((await read(id)).status) ||
      (await runs()).some(row => row.retry === id && ["succeeded", "failed"].includes(row.status)));
    const rows = await runs();
    const receipt = await read(id);
    expect(receipt).toMatchObject({ status: "coalesced", run_id: expect.any(String) });
    expect(rows.filter(row => row.retry === id)).toMatchObject([{ id: receipt.run_id, status: "succeeded", actor: other, identity: other,
      identity_status: "accepted", cause: "task_retry", stdout_excerpt: expect.stringContaining("held-retry-proof") }]);
    return rows;
  };
  const hold = async (root = task!.id, mode = "pause") => {
    const { hold } = await server.api<{ hold: { id: string } }>("POST", `/issues/${root}/tree-holds`, { mode, reason: "Custody review" });
    return `/issues/${root}/tree-holds/${hold.id}/release`;
  };
  const release = async (path: string, wakeAgents: boolean) => {
    const response = await fetch(`http://127.0.0.1:${server.port}/api${path}`, {
      method: "POST", headers: { "Content-Type": "application/json" }, signal: AbortSignal.timeout(60_000),
      body: JSON.stringify({ reason: "Review done", metadata: { wakeAgents } }),
    });
    const result = await response.json() as { releasedByUserId: string; wakeFailures?: unknown };
    expect(response.status, JSON.stringify(result)).toBe(200);
    expect(result.releasedByUserId).toBe("local-board");
    expect(result.wakeFailures).toBeUndefined();
  };
  return { db, sql, server, source, parent: parent!, task: task!, retry, read, runs, finish, succeeded, hold, release };
}

describeDatabase("Retry on a held task", () => {
  beforeAll(async () => {
    await prepareMaintenanceRuntime();
  }, 150_000);

  for (const failure of ["bootstrap", "exit"] as const) {
    heldTest(`reserves an unheld Retry through the ${failure} recovery tail`, async ({ databaseUrl }) => {
      await withFailure(databaseUrl, failure, async ({ sql, retry, read, finish, succeeded, runs }) => {
        // Stop dispatch at the admission budget read, before it takes the issue lock.
        const parked = await sql.begin(async tx => {
          await tx`lock table budget_policies in access exclusive mode`;
          const id = await retry();
          expect(await read(id)).toMatchObject({ status: "deferred_issue_execution", run_id: null, issue: "todo" });
          await until("dispatch waiting on budget read", async () => (await sql`select 1 from pg_locks where relation='budget_policies'::regclass and not granted`).length > 0);
          await finish();
          expect(await runs()).toHaveLength(1);
          return read(id);
        });
        expect(parked).toMatchObject({ status: "deferred_issue_execution", run_id: null, issue: "todo" });
        await succeeded(parked.id);
      });
    }, 150_000);
  }

  heldTest("refuses a late automatic claim after a manual Retry binds", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, finish, retry, read, source, succeeded }) => {
      const id = await retry();
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: expect.any(String) });
      // Give the actual scheduler the failure the sweep saw, after dispatch won the lock.
      const claim = await heartbeatService(db).scheduleBoundedRetry(source.id);
      expect(claim).toMatchObject({ outcome: "not_scheduled", errorCode: "task_retry_pending" });
      await finish();
      const rows = await succeeded(id);
      expect(rows.filter(row => row.retry_of_run_id === source.id)).toHaveLength(0);
    });
  }, 150_000);

  heldTest("uses the requester when Retry joins the first operator's scheduled run", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ hold, finish, release, retry, runs, source, succeeded }) => {
      const path = await hold();
      await finish();
      await release(path, false);
      const scheduled = async () => (await runs()).find(row => row.retry_of_run_id === source.id && row.status === "scheduled_retry");
      await until("scheduled successor", async () => Boolean(await scheduled()));
      const successor = await scheduled();
      const id = await retry();
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === successor!.id)).toMatchObject({ status: "succeeded", retry: id });
    });
  }, 150_000);

  for (const order of ["Resume first", "Retry first", "overlapping pauses", "explicit Cancel"] as const) {
    heldTest(`keeps Retry parked through the failed run's drain: ${order}`, async ({ databaseUrl }) => {
      await withFailure(databaseUrl, "exit", async ({ sql, server, task, parent, retry, read, hold, release, finish, runs, succeeded }) => {
        let path = await hold();
        const id = await retry();
        const parked = { status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" };
        expect(await read(id)).toMatchObject(parked);
        await finish();
        expect(await read(id)).toMatchObject(parked);
        const view = await server.api<{ interruption: { retryWait: { message: string } } }>("GET", `/issues/${task.id}`);
        expect(view.interruption.retryWait.message).toContain("Custody review");
        if (order === "explicit Cancel") {
          await hold(parent.id, "cancel");
          expect(await read(id)).toMatchObject({ status: "cancelled", run_id: null });
          expect(await runs()).toHaveLength(1);
          return;
        }
        if (order === "overlapping pauses") {
          const outer = await hold(parent.id);
          expect(await read(id)).toMatchObject(parked);
          await release(path, true);
          expect(await read(id)).toMatchObject(parked);
          expect(await runs()).toHaveLength(1);
          path = outer;
        }
        if (order === "Retry first") {
          // Release commits before its activity write and optional plain wake.
          await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
            for each row when (new.action='issue.tree_hold_released') execute function held_retry_gate('13680446')`);
          const ready = Promise.withResolvers<void>();
          const gate = sql.begin(async tx => {
            await tx`select pg_advisory_xact_lock(13680446)`;
            ready.resolve();
            await until("Resume waiting after release", async () => (await sql`select 1 from pg_locks
              where locktype='advisory' and objid=13680446 and not granted`).length > 0);
            await succeeded(id);
          });
          await Promise.all([gate, ready.promise.then(() => release(path, true))]);
        } else if (order === "Resume first") {
          // Release backdates the receipt to make it due. Only gate the worker's
          // forward timestamp change before dispatch, not the release itself.
          await sql.unsafe(`create trigger retry_dispatch_gate before update on agent_wakeup_requests
            for each row when (new.reason='task_retry' and new.status='deferred_issue_execution'
              and new.updated_at > old.updated_at) execute function held_retry_gate('13680446')`);
          await sql.begin(async tx => {
            await tx`select pg_advisory_xact_lock(13680446)`;
            await release(path, true);
            expect(await read(id)).toMatchObject(parked);
            expect(await runs()).toHaveLength(1);
          });
        } else await release(path, true);
        const rows = await succeeded(id);
        expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
      });
    }, 150_000);
  }

  for (const where of ["task", "parent"] as const) {
    heldTest(`parks an ordinary Retry under a subtree hold on the ${where} and runs it once after release`, async ({ databaseUrl, expect }) => {
      const server = await startMaintenanceServer(databaseUrl, { clock: true });
      const fixture = createDb(databaseUrl, { maxConnections: 1 });
      try {
        await settleClock(server);
        const company = await server.api<{ id: string }>("POST", "/companies", { name: "Held Retry" });
        await fixture.insert(authUsers).values({ id: "local-board", name: "Local operator", email: "held-retry-local@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
        await fixture.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" }).onConflictDoNothing();
        const [agent] = await fixture.insert(agents).values({ companyId: company.id, name: "Held process", adapterType: "process", status: "idle", lifecycleState: "ready",
          adapterConfig: { command: process.execPath, args: ["-e", "console.log('held-retry-proof')"], cwd: process.cwd() },
          runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
        const [parent] = await fixture.insert(issues).values({ companyId: company.id, title: "Held parent", status: "todo", responsibleUserId: "local-board" }).returning();
        // Under a held parent, the hold is placed before the task exists, so the task is not one of its members.
        const parentHold = where === "parent"
          ? await server.api<{ hold: { id: string } }>("POST", `/issues/${parent!.id}/tree-holds`, { mode: "pause", reason: "Custody hold for the review" })
          : null;
        const [task] = await fixture.insert(issues).values({ companyId: company.id, title: "Held task", status: "todo", parentId: parent!.id,
          assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();
        const [source] = await fixture.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent!.id, issueId: task!.id, status: "failed", finishedAt: new Date(), responsibleUserId: "local-board", errorCode: "process_failed",
          contextSnapshot: { issueId: task!.id }, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
        const taskHold = parentHold
          ?? await server.api<{ hold: { id: string } }>("POST", `/issues/${task!.id}/tree-holds`, { mode: "pause", reason: "Custody hold for the review" });
        const holdRoot = where === "task" ? task! : parent!;
        await settleClock(server);

        // An ordinary Retry (no saved-work recovery to start) is accepted under the hold and waits on it.
        const retry = await server.api<{ accepted: boolean; requestId: string }>("POST", `/issues/${task!.id}/retry`, { observedRunId: source!.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await settleClock(server);
        const [parked] = await fixture.$client`select status, run_id, payload->'executionWait'->>'reason' as reason from agent_wakeup_requests where id=${retry.requestId}`;
        expect(parked).toMatchObject({ status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" });
        const view = await server.api<{ interruption: { canRetry: boolean; retryRefusal?: { code: string; message: string };
          retryWait?: { reason: string; message: string } } | null }>("GET", `/issues/${task!.id}`);
        expect(view.interruption?.retryRefusal).toBeUndefined();
        // The page names the hold the Retry waits on and says that release runs it.
        expect(view.interruption?.retryWait).toMatchObject({ reason: "issue_tree_hold_active" });
        expect(view.interruption!.retryWait!.message).toContain(where === "task"
          ? "(reason: Custody hold for the review) and runs once the hold is released"
          : "waits on a hold on a parent task and runs once that hold is released");
        if (where === "parent") expect(JSON.stringify(view)).not.toContain("Custody hold for the review");

        await server.api("POST", `/issues/${holdRoot.id}/tree-holds/${taskHold.hold.id}/release`, { reason: "Review done", metadata: { wakeAgents: false } });
        await server.realtime();
        let executed: Record<string, unknown> | undefined;
        for (let step = 0; step < 300; step++) {
          await delay(100);
          [executed] = await fixture.$client`select status, stdout_excerpt from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
          if (executed?.status === "succeeded") break;
        }
        await server.freeze();
        expect(executed, JSON.stringify(executed)).toMatchObject({ status: "succeeded", stdout_excerpt: expect.stringContaining("held-retry-proof") });
        const [count] = await fixture.$client`select count(*)::integer as count from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
        expect(count!.count).toBe(1);
      } finally { await server.stop(); await fixture.$client.end(); }
    }, 150_000);
  }
});
