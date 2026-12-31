// Fork-only: a refused waiter's handed-back messages over the real HTTP block / resolve / release path.
// Real server, real Postgres and the board's real HTTP routes; nothing mocked. The waiter is a native run waiting on a
// gone warm owner (as native-refused-waiter-saved-comment.fork.integration.test.ts seeds it). It ends at its bound
// through the production live-recovery re-check (claimNativeSessionResumptions), which writes the end receipt and hands
// the person's messages back. Everything after that is the server's own: its saved-receipt worker and release drain.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, controllerInstances, createDb,
  environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { afterAll, beforeAll, describe, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "../services/native-runtime/native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "../services/native-runtime/native-recovery-wait-codes.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_MAINTENANCE_BOOT_TEST_DATABASE_URL");
const databaseSupport = await maintenanceDatabaseSupport(externalDatabaseUrl);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping hand-back HTTP tests: ${databaseSupport.reason ?? "unsupported environment"}`);
const handbackTest = it.extend<{ databaseUrl: string }>({
  databaseUrl: async ({}, use) => {
    const temporary = externalDatabaseUrl ? undefined : await startEmbeddedPostgresTestDatabase("handback-http-");
    const databaseUrl = externalDatabaseUrl ?? temporary!.connectionString;
    try {
      if (externalDatabaseUrl) {
        if (!new URL(databaseUrl).pathname.endsWith("_test")) throw new Error("Hand-back HTTP tests require an owned disposable _test database");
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

type Server = Awaited<ReturnType<typeof startMaintenanceServer>>;
async function settleClock(server: Server) {
  for (let step = 0; step < 60; step++) {
    if (server.proxy.pending === 0 && (await server.snapshot()).idle.active === 0) return server.settled(100);
    if (server.proxy.pending === 0) await server.advance(1_000);
    await delay(50);
  }
  return server.settled();
}
/** Passes of the server's own workers on its clock. */
async function drain(server: Server, seconds: number) {
  for (let step = 0; step < seconds; step++) {
    await server.advance(1_000);
    await delay(20);
  }
  await settleClock(server);
}
/**
 * Advances the server's clock a second at a time until `done` holds, without waiting for the whole server to go quiet:
 * once the saved messages get their run, that run keeps the server busy (there is no provider here, so it fails and its
 * recovery runs), and a slower host never sees quiet.
 */
async function advanceUntil(server: Server, seconds: number, done: () => Promise<boolean>) {
  for (let step = 0; step < seconds; step++) {
    if (await done()) return true;
    await server.advance(1_000);
    await delay(50);
  }
  for (let poll = 0; poll < 100; poll++) {
    if (await done()) return true;
    await delay(200);
  }
  return false;
}

describeDatabase("a refused waiter's handed-back messages over the board's real HTTP routes", () => {
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    await prepareMaintenanceRuntime();
  }, 150_000);
  afterAll(() => { home?.cleanup(); vi.unstubAllEnvs(); });

  handbackTest("stay saved after the board resolves the task's recovery as blocked, then run once after in_review", async ({ databaseUrl, expect }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await server.api<{ id: string }>("POST", "/companies", { name: "Hand-back HTTP" });
      await fixture.insert(authUsers).values({ id: "local-board", name: "Local operator", email: "handback-http-local@example.test",
        createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      await fixture.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: "local-board",
        status: "active", membershipRole: "owner" }).onConflictDoNothing();
      const [environment] = await fixture.insert(environments).values({ name: `Sandbox ${randomUUID()}`, driver: "sandbox",
        config: { provider: "daytona" } }).returning();
      const [agent] = await fixture.insert(agents).values({ companyId: company.id, name: "Task agent", status: "active",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", cwd: home.home },
        defaultEnvironmentId: environment!.id }).returning();
      const [task] = await fixture.insert(issues).values({ companyId: company.id, title: "Hand-back task", status: "todo",
        assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();

      // The task's previous native run (the warm owner the waiter waits on), on gone controller boots, and the task's
      // session pointer naming it.
      const hours = (n: number) => n * 3_600_000;
      const goneBoot = async () => {
        const bootId = randomUUID();
        const at = new Date(Date.now() - hours(2));
        await fixture.insert(controllerInstances).values({ bootId, processSpace: `space-${bootId}`, pid: 4242, startedAt: at,
          renewedAt: at, leaseExpiresAt: at, stoppedAt: at });
        return bootId;
      };
      const rowBoot = await goneBoot(), ownerBoot = await goneBoot();
      const nativeSessionId = randomUUID(), ownerRunId = randomUUID(), waiterId = randomUUID();
      const checkpoint = { sessionId: "kept-provider-session", providerSessionId: "kept-provider-session",
        providerIdentity: { kind: "codex", id: "kept-provider-session" } };
      const ownerAt = new Date(Date.now() - hours(3));
      await fixture.insert(heartbeatRuns).values({ id: ownerRunId, companyId: company.id, agentId: agent!.id, status: "succeeded",
        runtimeMode: "native", nativeIssueId: task!.id, issueId: task!.id, nativeSessionId, scopeKind: "issue",
        contextSnapshot: { issueId: task!.id }, invocationSource: "assignment", startedAt: ownerAt, createdAt: ownerAt,
        finishedAt: new Date(ownerAt.getTime() + 60_000),
        runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
          sessionCheckpoint: { ...checkpoint, identity: { companyId: company.id, issueId: task!.id, agentId: agent!.id,
            sessionId: nativeSessionId, runId: ownerRunId } } } });
      await fixture.insert(nativeRunFinalizations).values({ runId: ownerRunId, companyId: company.id, issueId: task!.id, phase: "committed" });
      await fixture.insert(agentTaskSessions).values({ companyId: company.id, agentId: agent!.id, adapterType: "paperclip_runner",
        taskKey: task!.id, sessionParamsJson: { sessionId: nativeSessionId }, sessionDisplayId: nativeSessionId, lastRunId: ownerRunId });

      // 1. The board blocks the task (real route). The person then writes into that block.
      await server.api("PATCH", `/issues/${task!.id}`, { status: "blocked",
        unblockDescriptor: { owner: "board", action: "Decide on the stalled run." } });
      // The server's clock may run ahead of this process's: the messages come after the block as the server recorded it.
      const [block] = await fixture.$client<{ at: Date }[]>`select max(created_at) as at from activity_log
        where entity_type = 'issue' and entity_id = ${task!.id}`;
      const written = new Date(Math.max(Date.now(), new Date(block!.at).getTime() + 1_000));
      const [first, second] = await fixture.insert(issueComments).values([
        { companyId: company.id, issueId: task!.id, authorType: "user", authorUserId: "local-board", body: "TEST: please continue", createdAt: written },
        { companyId: company.id, issueId: task!.id, authorType: "user", authorUserId: "local-board", body: "TEST: and report back",
          createdAt: new Date(written.getTime() + 1) },
      ]).returning();
      const ids = [second!.id, first!.id]; // the person's queued order: B before A
      const context = { issueId: task!.id, source: "issue.comment", wakeReason: "issue_commented", wakeCommentId: first!.id,
        commentId: first!.id, wakeCommentIds: ids };

      // 2. The board resolves the task's recovery action for the waiter as blocked (real route); the status stays blocked.
      const [action] = await fixture.insert(issueRecoveryActions).values({ companyId: company.id, sourceIssueId: task!.id, ownerType: "board",
        kind: "active_run_watchdog", cause: "native_retained_owner_wait", fingerprint: `wait-${waiterId}`,
        nextAction: "Decide on the stalled run.", evidence: { runId: waiterId } }).returning();
      await server.api("POST", `/issues/${task!.id}/recovery-actions/resolve`, { actionId: action!.id, outcome: "blocked",
        sourceIssueStatus: "blocked", resolutionNote: "Still blocked on the board's decision." });
      const [resolved] = await fixture.$client`select status, outcome from issue_recovery_actions where id=${action!.id}`;
      expect(resolved).toMatchObject({ status: "resolved", outcome: "blocked" });

      // 3. The waiter those messages started: a native run refused on its gone warm owner, its own claimed wake carrying
      // the messages, past its bound. The production live-recovery re-check ends it there and hands the messages back.
      const startedAt = new Date(written.getTime() + 1_000);
      await fixture.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, task!.id)).for("update");
        await tx.insert(heartbeatRuns).values({ id: waiterId, companyId: company.id, agentId: agent!.id, status: "running", runtimeMode: "native",
          nativeIssueId: task!.id, issueId: task!.id, nativeSessionId, scopeKind: "issue", contextSnapshot: context, invocationSource: "on_demand",
          startedAt, createdAt: startedAt, responsibleUserId: "local-board",
          runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
        const [claim] = await tx.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent!.id, source: "automation",
          triggerDetail: "system", reason: "issue_commented", status: "claimed", requestedByActorType: "user", requestedByActorId: "local-board",
          requestedAt: written, claimedAt: startedAt, runId: waiterId,
          payload: { issueId: task!.id, commentId: first!.id, mutation: "comment", _paperclipWakeContext: context } }).returning();
        await tx.update(heartbeatRuns).set({ wakeupRequestId: claim!.id }).where(eq(heartbeatRuns.id, waiterId));
        await tx.update(issues).set({ executionRunId: waiterId, executionLockedAt: startedAt }).where(eq(issues.id, task!.id));
        await tx.insert(nativeRunFinalizations).values({ runId: waiterId, companyId: company.id, issueId: task!.id, phase: "retryable_failure",
          nextAttemptAt: new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS), failureCode: NATIVE_RETAINED_OWNER_WAIT,
          recoveryState: "awaiting_runner_reattach", leaseOwner: null, leaseExpiresAt: new Date(startedAt.getTime() + 60_000),
          controllerBootId: rowBoot, recoveryHistory: [{ at: new Date(startedAt.getTime() + 60_000).toISOString(), restartKind: "graceful",
            disposition: "restart_suspended", reason: "SIGTERM", processPid: null, processStartedAt: null }],
          failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
            message: "Waiting for the retained native controller owner to release its lease.",
            providerSessionEstablished: false, providerEventsExist: false,
            waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBoot, since: startedAt.toISOString() } } });
      });
      const pastBound = new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS + 1_000);
      expect(await claimNativeSessionResumptions({ db: fixture, runnerInstanceId: "handback-http-recheck", runIds: [waiterId],
        deferIneligible: false, now: pastBound }), "the waiter ends at its bound, not resumed").toEqual([]);
      const [ended] = await fixture.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiterId));
      const [receiptRow] = await fixture.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${waiterId}`));
      expect({ waiter: ended?.status, receipt: receiptRow?.status }, "the end and its hand-back").toEqual({ waiter: "failed", receipt: "deferred_issue_execution" });
      const receiptId = receiptRow!.id;

      const carrying = async () => (await fixture.$client<{ id: string; status: string; ids: string[] | null }[]>`
        select id, status, array(select jsonb_array_elements_text(coalesce(context_snapshot->'wakeCommentIds', '[]'::jsonb))) as ids
        from heartbeat_runs where company_id=${company.id} and id not in (${waiterId}, ${ownerRunId})`).filter(row => (row.ids ?? []).some(id => ids.includes(id)));
      const receipt = async () => (await fixture.$client<{ status: string; run_id: string | null; ids: string[] }[]>`
        select status, run_id, array(select jsonb_array_elements_text(payload->'_paperclipWakeContext'->'wakeCommentIds')) as ids
        from agent_wakeup_requests where id=${receiptId}`)[0];
      // On failure, the record's own state (no content): the receipt, the task and the task's runs.
      const facts = async () => JSON.stringify({
        receipt: (await fixture.$client`select status, error, reason, run_id, updated_at from agent_wakeup_requests where id=${receiptId}`)[0],
        task: (await fixture.$client`select status, status_version, execution_run_id, assignee_agent_id is not null as assigned,
          assignee_user_id is not null as user_assignee from issues where id=${task!.id}`)[0],
        runs: await fixture.$client`select id, status, runtime_mode, error_code, invocation_source from heartbeat_runs where company_id=${company.id}`,
        holds: await fixture.$client`select status, outcome from issue_recovery_actions where source_issue_id=${task!.id}`,
      });

      // 4. The server's own workers, under the board's blocked outcome: no run, the receipt saved in order.
      await drain(server, 75);
      expect({ runs: (await carrying()).length, receipt: await receipt() }, await facts()).toEqual({ runs: 0,
        receipt: { status: "deferred_issue_execution", run_id: null, ids } });

      // 5. The board releases the task to in_review (real route; no wake from this move). The workers give one run.
      await server.api("PATCH", `/issues/${task!.id}`, { status: "in_review" });
      await advanceUntil(server, 6 * 31, async () => (await receipt())?.run_id != null);
      const after = await receipt();
      const runs = await carrying();
      const fromReceipt = await fixture.$client<{ n: number }[]>`select count(*)::int as n from heartbeat_runs
        where company_id=${company.id} and wakeup_request_id=${receiptId}`;
      const [promoted] = after?.run_id ? await fixture.$client<{ status: string; error_code: string | null }[]>`
        select status, error_code from heartbeat_runs where id=${after.run_id}` : [];
      // Delivered once, in the person's order, as the receipt's own run (the run may not succeed: no provider here). The
      // clock advance that waited for it did not fail it (for example by outrunning its controller lease).
      expect({ runs: runs.map(run => run.ids), receiptRun: after?.run_id === runs[0]?.id, fromReceipt: fromReceipt[0]?.n,
        receipt: after?.status, promotedFailed: promoted?.status === "failed", promotedError: promoted?.error_code ?? null }, await facts())
        .toEqual({ runs: [ids], receiptRun: true, fromReceipt: 1, receipt: expect.not.stringMatching(/^deferred_issue_execution$/),
          promotedFailed: false, promotedError: null });
    } finally { await server.stop(); await fixture.$client.end(); }
  }, 240_000);
});
