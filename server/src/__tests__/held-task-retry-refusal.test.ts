// Fork-only: an ordinary Retry on a task under a board hold (on the task or a parent) is accepted,
// waits on the hold, and runs once after release. Only a Retry that would start saved-work recovery is refused.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
import { randomBytes, randomUUID } from "node:crypto";
import { symlink, unlink, writeFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { beforeAll, describe, expect, it } from "vitest";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { createMaintenanceArtifacts, maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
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

type ProcessFailure = "bootstrap" | "exit" | "second bootstrap" | "exit with deferred comment";

async function withFailure(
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
  const retry = async ({ observedRunId = source.id, asOriginal = false, idempotencyKey = randomUUID() }:
    { observedRunId?: string; asOriginal?: boolean; idempotencyKey?: string } = {}) => {
    const response = await fetch(`http://127.0.0.1:${server.port}/api/issues/${task!.id}/retry`, {
      method: "POST", signal: AbortSignal.timeout(30_000), headers: { "Content-Type": "application/json", ...(asOriginal ? {} : { Authorization: `Bearer ${board.token}` }) },
      body: JSON.stringify({ observedRunId, idempotencyKey }),
    });
    const receipt = await response.json() as { accepted: boolean; requestId: string };
    expect(response.status, JSON.stringify(receipt)).toBe(202);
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
  return { db, sql, server, restart, source, parent: parent!, task: task!, retry, read, runs,
    finish, waitForFailedWake, succeeded, hold, release, gate, waiting, backoff, temporaryCommand,
    deferredCommentId, releaseCompletion: open, claimAtCompletion };
}

describeDatabase("Retry on a held task", () => {
  beforeAll(async () => {
    await prepareMaintenanceRuntime();
  }, 150_000);

  for (const failure of ["bootstrap", "exit"] as const) {
    heldTest(`reserves an unheld Retry through the ${failure} recovery tail`, async ({ databaseUrl }) => {
      await withFailure(databaseUrl, failure, async ({ sql, retry, read, finish, waitForFailedWake, succeeded, runs }) => {
        // Stop dispatch at the admission budget read, before it takes the issue lock.
        const parked = await sql.begin(async tx => {
          await tx`lock table budget_policies in access exclusive mode`;
          const id = await retry();
          expect(await read(id)).toMatchObject({ status: "deferred_issue_execution", run_id: null, issue: "todo" });
          await until("dispatch waiting on budget read", async () => (await sql`select 1 from pg_locks where relation='budget_policies'::regclass and not granted`).length > 0);
          // The cleanup that settles the original wake can itself need a
          // budget read. Check issue release here and settlement after unlock.
          await finish({ waitForWake: false });
          expect(await runs()).toHaveLength(1);
          return read(id);
        });
        expect(parked).toMatchObject({ status: "deferred_issue_execution", run_id: null, issue: "todo" });
        await waitForFailedWake();
        await succeeded(parked.id);
      });
    }, 150_000);
  }

  heldTest("keeps a person's Retry when completion promotes an earlier deferred board comment", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit with deferred comment", async ({ sql, retry, read, releaseCompletion, runs, succeeded, deferredCommentId }) => {
      // The agent can stay busy across both turns. Wait for the actual
      // promotion, not an idle interval between the comment and the Retry.
      const id = await sql.begin(async tx => {
        await tx`lock table budget_policies in access exclusive mode`;
        const request = await retry();
        expect(await read(request)).toMatchObject({ status: "deferred_issue_execution", run_id: null });
        await releaseCompletion();
        await until("earlier comment promoted", async () => (await runs()).some(row => row.comment === deferredCommentId));
        return request;
      });
      const rows = await succeeded(id);
      expect(rows.filter(row => row.comment === deferredCommentId)).toMatchObject([
        { status: "succeeded", actor: "local-board", reason: "issue_commented", retry: null },
      ]);
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(3);
    });
  }, 150_000);

  heldTest("refuses a late automatic claim after a manual Retry binds", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ claimAtCompletion, finish, retry, read, source, succeeded }) => {
      const id = await retry();
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: expect.any(String) });
      // Give the actual scheduler the failure the sweep saw, after dispatch won the lock.
      const claim = await claimAtCompletion(source.id, finish);
      expect(claim).toMatchObject({ outcome: "not_scheduled", errorCode: "task_retry_pending" });
      const rows = await succeeded(id);
      expect(rows.filter(row => row.retry_of_run_id === source.id)).toHaveLength(0);
    });
  }, 150_000);

  heldTest("uses the requester when Retry joins the first operator's scheduled run", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ backoff, retry, succeeded }) => {
      const scheduledId = await backoff();
      const id = await retry();
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
    });
  }, 150_000);

  heldTest("backoff: keeps the joined successor until the last hold is released", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, parent, backoff, hold, release, retry, runs, read, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      const dispatch = createRunDispatch(db);
      const parked = async (holdId: string) => {
        expect(await read(id)).toMatchObject({ status: "coalesced", run_id: scheduledId,
          reason: "issue_tree_hold_active", hold_id: holdId });
        expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "scheduled_retry", retry: id, started_at: null });
        expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
      };
      await parked(pause.id);
      const outer = await hold(parent.id);
      await release(pause, true);
      await until("dispatch parked on the remaining hold", async () => (await read(id)).hold_id === outer.id);
      await parked(outer.id);
      await release(outer, true);
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ retry: id, status: "succeeded" });
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
    });
  }, 150_000);

  heldTest("backoff: an ordinary held join shows the wait and runs without Wake agents", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ server, task, backoff, hold, release, retry, read, runs, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      const view = await server.api<{ interruption: { retryWait?: { message: string } } }>("GET", `/issues/${task.id}`);
      expect(view.interruption.retryWait?.message).toContain("Custody review");
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: scheduledId, reason: "issue_tree_hold_active" });
      expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "scheduled_retry", retry: id, started_at: null });
      await release(pause, false);
      const rows = await succeeded(id);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
    });
  }, 150_000);

  heldTest("parked Retry survives a person's comment interaction during the pause", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, task, server, gate, waiting, hold, release, retry, read, runs, finish, succeeded }) => {
      // A new board comment is refused during Pause. Admit the comment just
      // before Pause; let the real route deliver its interaction during it.
      await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
        for each row when (new.action='issue.comment_added') execute function held_retry_gate('13680445')`);
      const send = await gate(13680445);
      const parked = { status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" };
      const [comment, { pause, id }] = await Promise.all([
        server.api<{ id: string }>("POST", `/issues/${task.id}/comments`, { body: "How is the review going?" }),
        waiting(13680445).then(async () => {
          const pause = await hold();
          const id = await retry();
          await finish();
          expect(await read(id)).toMatchObject(parked);
          await send();
          return { pause, id };
        }),
      ]);
      await until("comment answered during pause", async () => (await runs()).some(row => row.comment === comment.id && row.status === "succeeded"));
      expect((await runs()).filter(row => row.comment === comment.id)).toMatchObject([
        { interaction: true, hold_id: pause.id, actor: "local-board", retry: null },
      ]);
      expect(await read(id)).toMatchObject(parked);
      await release(pause, true);
      const rows = await succeeded(id);
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(3);
    });
  }, 150_000);

  heldTest("parked Retry survives an agent's comment interaction during the pause", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, sql, task, server, hold, release, retry, read, runs, finish, succeeded }) => {
      // Unlike the board composer, another agent may post during Pause.
      // Use its own live run so the HTTP route checks the real attribution.
      const script = `
        fetch('http://127.0.0.1:${server.port}/api/issues/${task.id}/comments', {
          method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + process.env.PAPERCLIP_API_KEY,
            'X-Paperclip-Run-Id': process.env.PAPERCLIP_RUN_ID },
          body: JSON.stringify({ body: 'How is the review going?' })
        }).then(async response => {
          const result = await response.json();
          if (!response.ok) throw new Error(response.status + ': ' + result.error);
          console.log('submitted', result.id);
        });`;
      const [author] = await db.insert(agents).values({ companyId: task.companyId, name: "Reviewer", adapterType: "process",
        status: "idle", lifecycleState: "ready", adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      const pause = await hold();
      const id = await retry();
      await finish();
      const parked = { status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" };
      expect(await read(id)).toMatchObject(parked);
      const posting = await server.api<{ id: string }>("POST", `/agents/${author!.id}/heartbeat/invoke`, {});
      const authorRun = async () => (await sql`select status, error_code from heartbeat_runs where id=${posting.id}`)[0]!;
      await until("agent comment posted", async () => ["failed", "succeeded", "cancelled"].includes((await authorRun()).status));
      expect(await authorRun()).toMatchObject({ status: "succeeded" });
      const comments = await sql`select id from issue_comments where issue_id=${task.id}
        and created_by_run_id=${posting.id} and author_agent_id=${author!.id}`;
      expect(comments).toHaveLength(1);
      const commentId = comments[0]!.id;
      await until("agent comment answered during pause", async () => (await runs()).some(row => row.comment === commentId && row.status === "succeeded"));
      expect((await runs()).filter(row => row.comment === commentId)).toMatchObject([
        { interaction: true, hold_id: pause.id, retry: null },
      ]);
      expect(await read(id)).toMatchObject(parked);
      await release(pause, true);
      const rows = await succeeded(id);
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(3);
    });
  }, 150_000);

  for (const lostSignal of [true, false]) {
    heldTest(lostSignal ? "backoff: startup recovers a release missed while stopped" : "backoff: restart while parked then release", async ({ databaseUrl }) => {
      await withFailure(databaseUrl, "exit", async ({ db, server, task, restart, backoff, hold, release, retry, read, runs, succeeded }) => {
        const scheduledId = await backoff();
        const pause = await hold();
        const id = await retry();
        const dispatch = createRunDispatch(db);
        expect(await read(id)).toMatchObject({ run_id: scheduledId, hold_id: pause.id, reason: "issue_tree_hold_active" });
        expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
        if (lostSignal) {
          // No dispatcher can receive this signal. Read the deadline with the
          // hold ID still present on the receipt, before starting a new process.
          await server.stop();
          await issueTreeControlService(db).releaseHold(task.companyId, task.id, pause.id, {
            actor: { actorId: "local-board", actorType: "user", userId: "local-board" }, reason: "Release while stopped",
          });
          const due = await dispatch.nextScheduledRetryAt({ cutoff: null });
          expect((await read(id)).hold_id).toBe(pause.id);
          expect(due).not.toBeNull();
          expect(due!).toBeLessThanOrEqual(Date.now());
          expect(await restart()).not.toBe(server.pid);
        } else {
          expect(await restart()).not.toBe(server.pid);
          expect((await read(id)).hold_id).toBe(pause.id);
          expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
          expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "scheduled_retry", started_at: null });
          await release(pause, false);
        }
        const rows = await succeeded(id);
        expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
        expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
      });
    }, 150_000);
  }

  heldTest("backoff: Restore cannot revive a joined Retry after explicit Cancel", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, server, task, parent, backoff, hold, release, retry, read, runs, succeeded }) => {
      const view = async () => (await server.api<{ interruption: unknown }>("GET", `/issues/${task.id}`)).interruption;
      expect(await view()).toMatchObject({ state: "failed", canRetry: true });
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      expect(await read(id)).toMatchObject({ run_id: scheduledId, reason: "issue_tree_hold_active" });
      await hold(parent.id, "cancel");
      expect((await read(id)).issue).toBe("cancelled");
      await hold(parent.id, "restore");
      expect((await read(id)).issue).toBe("todo");
      expect(await read(id)).toMatchObject({ status: "cancelled", run_id: scheduledId });
      expect(await view()).not.toHaveProperty("retryWait.reason", "issue_tree_hold_active");
      await release(pause, false);
      await until("joined run settlement", async () => (await runs()).some(row => row.id === scheduledId &&
        ["cancelled", "failed", "succeeded"].includes(row.status)));
      expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
      expect(await view()).toMatchObject({ state: "failed", canRetry: true, retryWait: {
        reason: "board_cancelled_retry", message: expect.stringContaining("Press Retry"),
      } });
      // Exercise the real promotion path across a minute of deadlines without
      // sleeping. Only a new click can run, and it cannot reuse the cancelled row.
      const future = await createRunDispatch(db).promoteDueScheduledRetries({ now: new Date(Date.now() + 60_000), cutoff: null });
      expect(future.runIds).not.toContain(scheduledId);
      const again = await retry({ observedRunId: scheduledId });
      expect(again).not.toBe(id);
      const rows = await succeeded(again);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
    });
  }, 150_000);

  heldTest("backoff: release between join and promotion does not wake twice", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, backoff, hold, release, retry, runs, gate, waiting, succeeded }) => {
      const scheduledId = await backoff();
      const pause = await hold();
      // Delay the expedite write until release commits, then let the exact
      // successor finish before the releaser attempts the plain wake.
      await sql.unsafe(`create trigger retry_expedite_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.status='scheduled_retry'
          and new.context_snapshot->>'retryNowRequestedAt' is not null) execute function held_retry_gate('13680445');
        create trigger retry_release_gate before insert on activity_log
          for each row when (new.action='issue.tree_hold_released') execute function held_retry_gate('13680446')`);
      const promote = await gate(13680445);
      const resume = await gate(13680446);
      const [id] = await Promise.all([
        retry().then(async requestId => {
          await succeeded(requestId);
          await until("original automatic wake settled", async () => (await sql`select 1 from agent_wakeup_requests w
            join heartbeat_runs r on w.id=r.wakeup_request_id where r.id=${scheduledId} and w.status='completed'`).length > 0);
          const [claim] = await sql`select w.finished_at = r.finished_at and w.finished_at >= h.released_at as settled
            from agent_wakeup_requests w join heartbeat_runs r on r.id=w.run_id join issue_tree_holds h on h.id=${pause.id}
            where w.id=${requestId} and r.id=${scheduledId}`;
          await resume();
          expect(claim?.settled).toBe(true);
          return requestId;
        }),
        waiting(13680445).then(() => release(pause, true)),
        waiting(13680446).then(promote),
      ]);
      const rows = await runs();
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "succeeded", retry: id });
      expect(rows.filter(row => row.reason !== "issue_disposition_repair")).toHaveLength(2);
    });
  }, 150_000);

  heldTest("backoff: competing clicks return the request that owns the scheduled run", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, backoff, retry, gate, waiting, succeeded }) => {
      const scheduledId = await backoff();
      // Keep the issue lock through the first claim until the second click is waiting for it.
      await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
        for each row when (new.action='issue.retry_requested') execute function held_retry_gate('13680445')`);
      const commit = await gate(13680445);
      const competing = { asOriginal: true, idempotencyKey: randomUUID() };
      const [winner, joined] = await Promise.all([
        retry(),
        waiting(13680445).then(() => retry(competing)),
        until("second admission waiting on first", async () => (await sql`select 1 from pg_stat_activity a
          join pg_locks b on b.pid = any(pg_blocking_pids(a.pid))
          where b.locktype='advisory' and b.objid=13680445 and not b.granted`).length > 0).then(commit),
      ]);
      expect(joined).toBe(winner);
      expect(await retry(competing)).toBe(winner);
      expect((await succeeded(winner)).find(row => row.id === scheduledId)).toMatchObject({ retry: winner, status: "succeeded" });
    });
  }, 150_000);

  heldTest("backoff: replaces a previous generation's inherited Retry with the new request", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "second bootstrap", async ({ claimAtCompletion, gate, waiting, temporaryCommand,
      hold, retry, finish, release, runs, read, succeeded }) => {
      const pause = await hold();
      const first = await retry({ asOriginal: true });
      await finish();
      const settle = await gate(13680444);
      await release(pause, false);
      await waiting(13680444);
      const failedRetry = (await runs()).find(row => row.retry === first)!;
      expect(failedRetry).toMatchObject({ status: "failed", actor: "local-board",
        recovery: { kind: "bootstrap", providerWorkStarted: false } });
      await symlink(process.execPath, temporaryCommand);
      const claim = await claimAtCompletion(failedRetry.id, settle);
      expect(claim.outcome).toBe("scheduled");
      const child = (await runs()).find(row => row.retry_of_run_id === failedRetry.id)!;
      expect(child).toMatchObject({ status: "scheduled_retry", retry: first });
      const id = await retry({ observedRunId: failedRetry.id });
      expect(id).not.toBe(first);
      expect(await read(id)).toMatchObject({ status: "coalesced", run_id: child.id });
      expect((await runs()).find(row => row.id === child.id)).toMatchObject({ retry: id });
      await succeeded(id);
    });
  }, 150_000);

  for (const order of ["Resume first", "Retry first", "overlapping pauses", "explicit Cancel"] as const) {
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
