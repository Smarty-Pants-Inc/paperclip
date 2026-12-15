// Fork-only: an ordinary Retry on a task under a board hold (on the task or a parent) is accepted,
// waits on the hold, and runs once after release. Only a Retry that would start saved-work recovery is refused.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
import { randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, rmSync } from "node:fs";
import { symlink, unlink, writeFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { agents, authUsers, companyMemberships, createDb, issues } from "@paperclipai/db";
import { beforeAll, describe, expect, it } from "vitest";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { createMaintenanceArtifacts, maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_MAINTENANCE_BOOT_TEST_DATABASE_URL");
const databaseSupport = await maintenanceDatabaseSupport(externalDatabaseUrl);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping held-task Retry tests: ${databaseSupport.reason ?? "unsupported environment"}`);
export const heldTest = it.extend<{ databaseUrl: string }>({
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

export function describeHeldRetry(cases: () => void) {
  describeDatabase("Retry on a held task", () => {
    beforeAll(async () => {
      // Vitest forks can share a checkout. Only one may stage the Runner's
      // exclusive-create tarballs at a time. Share its build, never the DB.
      const build = new URL(`../../node_modules/.cache/held-retry-${process.ppid}/`, import.meta.url);
      const ready = new URL("ready", build);
      if (!mkdirSync(build, { recursive: true })) {
        await until("sibling maintenance runtime build", async () => existsSync(ready));
        return;
      }
      const clean = () => rmSync(build, { recursive: true, force: true });
      try {
        await prepareMaintenanceRuntime();
        await writeFile(ready, "");
        return clean;
      } catch (error) {
        clean();
        throw error;
      }
    }, 150_000);
    cases();
  });
}

export async function until(label: string, check: () => Promise<boolean>) {
  const deadline = Date.now() + 45_000;
  while (!await check()) {
    if (Date.now() >= deadline) throw new Error(`Did not observe ${label}`);
    await delay(25);
  }
}

type ProcessFailure = "bootstrap" | "exit" | "second bootstrap" | "exit with deferred comment";

export async function withFailure(
  databaseUrl: string,
  failure: ProcessFailure,
  run: (context: Awaited<ReturnType<typeof failProcess>>) => Promise<void>,
) {
  const files = await createMaintenanceArtifacts();
  // Each maintenance boot gets a new home. Preserve the local test instance's
  // encryption key across both boots, just like the database and process files.
  const childPreload = pathToFileURL(`${files.directory}/instance.cjs`);
  await writeFile(childPreload, `process.env.PAPERCLIP_SECRETS_MASTER_KEY = '${randomBytes(32).toString("hex")}';`, { mode: 0o600 });
  let server: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined;
  const boot = async () => {
    await server?.stop();
    server = await startMaintenanceServer(databaseUrl, { childPreload });
    return server;
  };
  const db = createDb(databaseUrl, { maxConnections: 3 });
  try {
    await run(await failProcess(await boot(), db, failure, files.directory, boot));
  } finally {
    // Closing the gate connection first also frees the worker on assertion failure.
    try {
      await db.$client.end({ timeout: 1 });
    } finally {
      try { await server?.stop(); } finally {
        await unlink(childPreload);
        await files.dispose();
      }
      if (externalDatabaseUrl) {
        const cleanup = createDb(databaseUrl, { maxConnections: 1 });
        try {
          await cleanup.$client.unsafe(`drop trigger if exists retry_completion_gate on heartbeat_run_events;
            drop trigger if exists retry_dispatch_gate on agent_wakeup_requests;
            drop trigger if exists retry_release_gate on activity_log;
            drop trigger if exists retry_expedite_gate on heartbeat_runs;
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
  directory: string,
  startAgain: () => Promise<Awaited<ReturnType<typeof startMaintenanceServer>>>,
) {
  const sql = db.$client;
  const restart = async () => {
    server = await startAgain();
    return server.pid;
  };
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
  const temporaryCommand = `${directory}/node`;
  const deferComment = failure === "exit with deferred comment";
  const command = failure === "exit" || deferComment ? process.execPath : temporaryCommand;
  if (failure === "second bootstrap") await symlink(process.execPath, temporaryCommand);
  const script = failure === "bootstrap" ? "console.log('held-retry-proof')" : `
    const fs = require('node:fs');
    const marker = ${JSON.stringify(directory + "/started")};
    if (!fs.existsSync(marker)) {
      fs.writeFileSync(marker, 'first');
      if (${deferComment}) {
        const finish = () => { if (fs.existsSync(marker + '.ready')) process.exit(1); };
        fs.watch(${JSON.stringify(directory)}, finish);
        finish();
      } else process.exit(1);
    } else console.log('held-retry-proof');`;
  const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Process", adapterType: "process", status: "idle", lifecycleState: "ready",
    adapterConfig: { command, args: ["-e", script], cwd: process.cwd() },
    runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
  const [parent] = await db.insert(issues).values({ companyId: company.id, title: "Parent", status: "todo", responsibleUserId: "local-board" }).returning();
  await server.settled(100);
  const [task] = await db.insert(issues).values({ companyId: company.id, title: "Task", status: "todo", parentId: parent!.id,
    assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();

  // Gate the failed lifecycle event after the terminal write but before issue
  // release. The wake itself can stay claimed until after the retry handoff.
  const gate = async (key: number) => {
    const lock = await sql.reserve();
    await lock`select pg_advisory_lock(${key})`;
    return async () => {
      await lock`select pg_advisory_unlock(${key})`;
      lock.release();
    };
  };
  const waiting = (key: number) => until(`waiter on ${key}`, async () => (await sql`select 1 from pg_locks
    where locktype='advisory' and objid=${key} and not granted`).length > 0);
  const open = await gate(13680444);
  await sql.unsafe(`create function held_retry_gate() returns trigger language plpgsql as $$begin
    perform pg_advisory_xact_lock(tg_argv[0]::bigint); return new; end$$;
    create trigger retry_completion_gate before insert on heartbeat_run_events
    for each row when (new.event_type = 'lifecycle' and new.message = 'run failed') execute function held_retry_gate('13680444')`);
  const source = await server.api<{ id: string }>("POST", `/agents/${agent!.id}/heartbeat/invoke`, { payload: { issueId: task!.id } });
  let deferredCommentId: string | undefined;
  if (deferComment) {
    try {
      await until("source running", async () => (await sql`select status from heartbeat_runs where id=${source.id}`)[0]?.status === "running");
      const comment = await server.api<{ id: string }>("POST", `/issues/${task!.id}/comments`, { body: "Please review the timeline first." });
      await until("earlier comment deferred", async () => (await sql`select 1 from agent_wakeup_requests where agent_id=${agent!.id}
        and status='deferred_issue_execution' and payload->>'commentId'=${comment.id}`).length === 1);
      deferredCommentId = comment.id;
    } finally { await writeFile(`${directory}/started.ready`, "ready"); }
  }
  await waiting(13680444);
  const [failed] = await sql`select status, responsible_user_id, result_json->'executionRecovery' as recovery,
    result_json->>'failureCause' as cause from heartbeat_runs where id=${source.id}`;
  expect(failed?.responsible_user_id).toBe("local-board");
  expect(failed).toMatchObject(failure === "bootstrap"
    ? { status: "failed", recovery: { kind: "bootstrap", providerWorkStarted: false } }
    : { status: "failed", recovery: null, cause: "exit_code_1" });
  if (failure === "bootstrap") await symlink(process.execPath, command);
  if (failure === "second bootstrap") await unlink(temporaryCommand);
  // Allocating a lifecycle event locks its run. Let the scheduler take the
  // issue lock and wait for this exact event before releasing the gate.
  const claimAtCompletion = async (id: string, resume: () => Promise<void>) => {
    const [claim] = await Promise.all([
      heartbeatService(db).scheduleBoundedRetry(id),
      until("scheduler waiting on failed run", async () => (await sql`select 1 from pg_locks event
        join pg_stat_activity waiter on event.pid = any(pg_blocking_pids(waiter.pid))
        where event.locktype='advisory' and event.objid=13680444 and not event.granted
          and waiter.datname=current_database() and waiter.query like 'select id from heartbeat_runs%for update%'`).length > 0)
        .then(resume),
    ]);
    return claim;
  };
  const waitForFailedWake = () => until("failed wake settled", async () => (await sql`select 1 from agent_wakeup_requests
    where id=(select wakeup_request_id from heartbeat_runs where id=${source.id}) and status='failed'`).length > 0);
  const finish = async ({ waitForWake = true } = {}) => {
    await open();
    await until("source completion", async () => (await sql`select 1 from agents a, issues i
      where a.id=${agent!.id} and (a.status <> 'running' or exists (select 1 from heartbeat_runs where retry_of_run_id=${source.id}))
        and i.id=${task!.id} and i.execution_run_id is distinct from ${source.id}::uuid`).length > 0);
    if (waitForWake) await waitForFailedWake();
  };
  type RetryClick = { observedRunId?: string; asOriginal?: boolean; idempotencyKey?: string };
  // The answer as given, for a click that may be refused.
  const click = async ({ observedRunId = source.id, asOriginal = false, idempotencyKey = randomUUID() }: RetryClick = {}) => {
    const response = await fetch(`http://127.0.0.1:${server.port}/api/issues/${task!.id}/retry`, {
      method: "POST", signal: AbortSignal.timeout(30_000), headers: { "Content-Type": "application/json", ...(asOriginal ? {} : { Authorization: `Bearer ${board.token}` }) },
      body: JSON.stringify({ observedRunId, idempotencyKey }),
    });
    return { status: response.status, receipt: await response.json() as { accepted: boolean; requestId: string; stale?: boolean } };
  };
  const retry = async (options: RetryClick = {}) => {
    const { status, receipt } = await click(options);
    expect(status, JSON.stringify(receipt)).toBe(202);
    expect(receipt.accepted).toBe(true);
    return receipt.requestId;
  };
  const read = async (id: string) => (await sql`select w.id, w.status, w.error, w.run_id,
    w.payload->'executionWait'->>'reason' as reason, w.payload#>>'{executionWait,holdId}' as hold_id, i.status as issue
    from agent_wakeup_requests w, issues i where w.id=${id} and i.id=${task!.id}`)[0]!;
  const runs = async () => sql`select h.id, h.status, h.retry_of_run_id, h.started_at, h.result_json->'executionRecovery' as recovery,
    h.context_snapshot#>>'{activeTreeHold,holdId}' as hold_id, h.context_snapshot->'treeHoldInteraction' as interaction,
    h.context_snapshot->>'wakeCommentId' as comment,
    h.context_snapshot->>'wakeReason' as reason, h.context_snapshot->>'taskRetryRequestId' as retry,
    h.responsible_user_id as actor, c.responsible_user_id as identity, c.status as identity_status, c.cause, h.stdout_excerpt
    from heartbeat_runs h left join run_identity_contexts c on h.active_identity_context_id=c.id where h.agent_id=${agent!.id} order by h.created_at`;
  const succeeded = async (id: string) => {
    await until("Retry outcome", async () => ["cancelled", "skipped", "failed"].includes((await read(id)).status) ||
      (await runs()).some(row => row.retry === id && ["succeeded", "failed", "cancelled"].includes(row.status)));
    const rows = await runs();
    const receipt = await read(id);
    expect(receipt).toMatchObject({ status: "coalesced", run_id: expect.any(String) });
    expect(rows.filter(row => row.retry === id)).toMatchObject([{ id: receipt.run_id, status: "succeeded", actor: other, identity: other,
      identity_status: "accepted", cause: "task_retry", stdout_excerpt: expect.stringContaining("held-retry-proof") }]);
    return rows;
  };
  const hold = async (root = task!.id, mode = "pause") => {
    const { hold } = await server.api<{ hold: { id: string } }>("POST", `/issues/${root}/tree-holds`, { mode, reason: "Custody review" });
    return { id: hold.id, root };
  };
  const release = async ({ id, root }: { id: string; root: string }, wakeAgents: boolean) => {
    const response = await fetch(`http://127.0.0.1:${server.port}/api/issues/${root}/tree-holds/${id}/release`, {
      method: "POST", headers: { "Content-Type": "application/json" }, signal: AbortSignal.timeout(60_000),
      body: JSON.stringify({ reason: "Review done", metadata: { wakeAgents } }),
    });
    const result = await response.json() as { releasedByUserId: string; wakeFailures?: unknown };
    expect(response.status, JSON.stringify(result)).toBe(200);
    expect(result.releasedByUserId).toBe("local-board");
    expect(result.wakeFailures).toBeUndefined();
  };
  const backoff = async () => {
    // Let the real stranded-task check schedule the automatic successor.
    const pause = await hold();
    await finish();
    await release(pause, false);
    const scheduled = async () => (await runs()).find(row => row.retry_of_run_id === source.id && row.status === "scheduled_retry");
    await until("scheduled successor", async () => Boolean(await scheduled()));
    return (await scheduled())!.id as string;
  };
  return { db, sql, server, restart, source, parent: parent!, task: task!, click, retry, read, runs,
    finish, waitForFailedWake, succeeded, hold, release, gate, waiting, backoff, temporaryCommand,
    deferredCommentId, releaseCompletion: open, claimAtCompletion };
}

export function registerDrainOrders(...orders: Array<"Resume first" | "Retry first" | "overlapping pauses" | "explicit Cancel">) {
  for (const order of orders) {
    heldTest(`keeps Retry parked through the failed run's drain: ${order}`, async ({ databaseUrl }) => {
      await withFailure(databaseUrl, "exit", async ({ sql, server, task, parent, retry, read, hold,
        release, finish, runs, succeeded, gate, waiting }) => {
        let pause = await hold();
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
          await hold(parent.id, "restore");
          await release(pause, false);
          const restored = await server.api<{ interruption: unknown }>("GET", `/issues/${task.id}`);
          expect(restored.interruption).toMatchObject({ canRetry: true, retryWait: { reason: "board_cancelled_retry" } });
          const fresh = await retry();
          expect(fresh).not.toBe(id);
          await succeeded(fresh);
          return;
        }
        if (order === "overlapping pauses") {
          const outer = await hold(parent.id);
          expect(await read(id)).toMatchObject(parked);
          await release(pause, true);
          expect(await read(id)).toMatchObject(parked);
          expect(await runs()).toHaveLength(1);
          pause = outer;
        }
        if (order === "Retry first") {
          // Release commits before its activity write and optional plain wake.
          await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
            for each row when (new.action='issue.tree_hold_released') execute function held_retry_gate('13680446')`);
          const resume = await gate(13680446);
          await Promise.all([release(pause, true), waiting(13680446).then(() => succeeded(id)).then(resume)]);
        } else if (order === "Resume first") {
          // Release backdates the receipt to make it due. Only gate the worker's
          // forward timestamp change before dispatch, not the release itself.
          await sql.unsafe(`create trigger retry_dispatch_gate before update on agent_wakeup_requests
            for each row when (new.reason='task_retry' and new.status='deferred_issue_execution'
              and new.updated_at > old.updated_at) execute function held_retry_gate('13680446')`);
          const dispatch = await gate(13680446);
          await release(pause, true);
          expect(await read(id)).toMatchObject(parked);
          expect(await runs()).toHaveLength(1);
          await dispatch();
        } else await release(pause, true);
        const rows = await succeeded(id);
        expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
      });
    }, 150_000);
  }
}
