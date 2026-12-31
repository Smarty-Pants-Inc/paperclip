import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueRecoveryActions,
  issues } from "@paperclipai/db";
import { ENVIRONMENT_PROVIDER_WAIT, environmentProviderWaitCeilingMs, readEnvironmentProviderWait } from "../services/environment-provider-wait.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { waitForCondition } from "./helpers/native-restart.js";
import { shareWork } from "./helpers/shared-work.fork.js";

// A task waits for its environment provider: up to twelve tries in thirty minutes. A try that is due can stand in Paperclip's own
// line, here because the agent has one place and works on another task. Nobody asks the provider meanwhile.
const minutes = (count: number) => count * 60_000;
describe("a try for the environment provider that stands in Paperclip's own line", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let folder: string;
  const userId = "task-owner";
  let companyCount = 0;
  let stopSharing: (() => Promise<void>) | undefined;
  beforeAll(async () => {
    folder = await mkdtemp(join(tmpdir(), "own-line-"));
    temporary = await startEmbeddedPostgresTestDatabase("own-line-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: "owner@example.invalid", createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    await rm(folder, { recursive: true, force: true });
  }, 60_000);

  let openGate: (() => Promise<void>) | undefined;
  afterEach(async () => { await openGate?.(); await stopSharing?.(); stopSharing = undefined; });

  const outage = (unavailableUntil?: string) => new JsonRpcCallError({ code: -32000, message: "Sandbox creation failed (HTTP 502)",
    data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 502, ...(unavailableUntil ? { unavailableUntil } : {}) } } });

  /** A task whose quick retries are spent, so that it waits for its provider; the agent has one place. */
  async function waitingTask() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), otherId = randomUUID();
    const prefix = `OL${String.fromCharCode(65 + companyCount++)}`, gate = join(folder, prefix);
    openGate = () => writeFile(gate, "");
    await db.insert(companies).values({ id: companyId, name: "Own line", issuePrefix: prefix, defaultResponsibleUserId: userId,
      defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
      // Its work lasts until the gate opens.
      adapterConfig: { command: process.execPath, args: ["-e", `const fs = require("node:fs");
        const timer = setInterval(() => { if (fs.existsSync(${JSON.stringify(gate)})) { clearInterval(timer); console.log("task-turn"); } }, 20);`], cwd: process.cwd() } });
    await db.insert(issues).values([{ id: issueId, title: "Ship the notes" }, { id: otherId, title: "Sort the seeds" }].map((issue, index) => ({
      ...issue, companyId, status: "in_progress" as const, assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: index + 1,
      identifier: `${prefix}-${index + 1}` })));

    let refusals = 3, asked = 0;
    let named: string | undefined;
    const connect = () => {
      const local = environmentRuntimeService(db).getDriver("local")!;
      return heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local,
        async acquireRunLease(input) {
          if (input.issueId !== issueId) return local.acquireRunLease(input);
          asked += 1;
          if (refusals-- > 0) throw outage(named);
          return local.acquireRunLease(input);
        } }] }) });
    };
    let heartbeat = connect();
    // As two servers that share their database do it; one of them is enough here.
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") stopSharing = await shareWork(db, temporary.connectionString, heartbeat);
    const of = (id: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${id}`)).orderBy(asc(heartbeatRuns.createdAt));
    const wake = (id: string) => heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: id }, contextSnapshot: { issueId: id, taskId: id } });
    /** Until every run that could start has ended. */
    const settle = () => waitForCondition("the runs to end", async () => {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      return !(await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
        .some(run => run.status === "queued" || run.status === "running");
    }, 60_000);
    const scheduled = async () => (await of(issueId)).find(run => run.status === "scheduled_retry");
    const due = async () => {
      const run = await scheduled(), now = new Date();
      expect(run).toBeDefined();
      await db.update(heartbeatRuns).set({ scheduledRetryAt: now }).where(eq(heartbeatRuns.id, run!.id));
      await heartbeat.promoteDueScheduledRetries(now);
      return run!.id;
    };
    const next = async () => { const id = await due(); await settle(); return (await of(issueId)).find(run => run.id === id)!; };
    /** The wait began `ms` earlier. With `inLine` the try has been due since then too, as if it had stood in the line for that time. */
    const pass = (id: string, ms: number, inLine = false) => db.execute(sql`update heartbeat_runs set
      created_at = created_at - ${ms} * interval '1 millisecond',
      scheduled_retry_at = scheduled_retry_at - ${inLine ? ms : 0} * interval '1 millisecond',
      context_snapshot = jsonb_set(context_snapshot, '{environmentProviderWait,waitingSince}', to_jsonb(to_char(
        ((context_snapshot #>> '{environmentProviderWait,waitingSince}')::timestamptz - ${ms} * interval '1 millisecond') at time zone 'UTC',
        'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))) where id = ${id}`);
    await wake(issueId);
    await settle();
    await next();
    await next();
    expect(await scheduled()).toMatchObject({ scheduledRetryReason: "environment_provider_wait", scheduledRetryAttempt: 1 });
    let slot = 1;
    return { due, next, pass, settle, scheduled,
      asked: () => asked,
      providerRetries: async () => (await of(issueId)).filter(run =>
        run.status === "scheduled_retry" && run.scheduledRetryReason === "environment_provider_wait"),
      refuse: (times: number, until?: string) => { refusals = times; named = until; },
      async reload() {
        await stopSharing?.();
        stopSharing = undefined;
        await db.$client.end();
        db = createDb(temporary.connectionString, { maxConnections: 6 });
        heartbeat = connect();
        if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") stopSharing = await shareWork(db, temporary.connectionString, heartbeat);
      },
      run: async (id: string) => (await of(issueId)).find(run => run.id === id)!,
      /** The agent's only place is taken by its other task until `free`. */
      async occupy() {
        await rm(gate, { force: true });
        // Use fresh work each time; the previous blocking task has finished.
        const id = ++slot === 2 ? otherId : randomUUID();
        if (id !== otherId) await db.insert(issues).values({ id, title: "Sort the next batch", companyId, status: "in_progress",
          assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: slot, identifier: `${prefix}-${slot}` });
        await wake(id);
        await heartbeat.resumeQueuedRuns();
        await waitForCondition("the other task at work", async () => (await of(id)).some(run => run.status === "running"), 30_000);
        return async () => { await writeFile(gate, ""); await settle(); };
      },
      page: async () => taskInterruptionPresentation(db, (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!),
      async handedOver() {
        await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
        return (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
          eq(issueRecoveryActions.status, "active")))).map(hold => ({ owner: hold.ownerType, words: hold.nextAction }));
      } };
  }

  it("goes on asking the provider when the try stood in the line for longer than the whole wait", async () => {
    const f = await waitingTask();
    await f.pass((await f.scheduled())!.id, minutes(5));
    const free = await f.occupy();
    f.refuse(1);
    const id = await f.due(), asked = f.asked();
    expect((await f.run(id)).status).toBe("queued");
    await f.pass(id, minutes(151), true);
    const since = readEnvironmentProviderWait((await f.run(id)).contextSnapshot)!.waitingSince;
    await free();
    expect(f.asked()).toBe(asked + 1);
    expect((await f.run(id)).status).toBe("failed");
    const retry = await f.scheduled();
    expect(retry).toMatchObject({ scheduledRetryReason: "environment_provider_wait", scheduledRetryAttempt: 2 });
    // The wait keeps its start, and what is left of it is what was left before the line.
    const wait = readEnvironmentProviderWait(retry!.contextSnapshot)!;
    expect(wait.waitingSince).toBe(since);
    const left = environmentProviderWaitCeilingMs(wait) - Date.now();
    expect(left).toBeGreaterThan(minutes(20));
    expect(left).toBeLessThanOrEqual(minutes(25));
    expect(await f.page()).toMatchObject({ state: "working", canRetry: false, retryWait: { reason: "environment_provider_wait" } });
    // The provider is back, and the agent has nothing else to do.
    expect(await f.next()).toMatchObject({ status: "succeeded" });
  }, 180_000);

  it("asks a person when the provider has been away for thirty minutes beside the line", async () => {
    const f = await waitingTask();
    await f.pass((await f.scheduled())!.id, ENVIRONMENT_PROVIDER_WAIT.ceilingMs + 1_000);
    const free = await f.occupy();
    f.refuse(1);
    const id = await f.due();
    await f.pass(id, minutes(37), true);
    await free();
    expect((await f.run(id)).status).toBe("failed");
    expect(await f.scheduled()).toBeUndefined();
    expect(await f.handedOver()).toEqual([{ owner: "system",
      words: "The sandbox service was unavailable, so no agent work started. Press Retry once it is available again." }]);
  }, 180_000);

  it("adds up the line of every try and begins anew at a later time that the provider names", async () => {
    const f = await waitingTask();
    // Read only persisted retry context. Each fresh service must recover it without the previous queue.
    const state = (row: typeof heartbeatRuns.$inferSelect) =>
      row.contextSnapshot!.environmentProviderWait as { waitingSince: string; ownLineMs?: number; unavailableUntil?: string };
    const late = async (delay: number, until?: string) => {
      await f.reload();
      const due = (await f.scheduled())!;
      const asked = f.asked();
      f.refuse(1, until);
      const free = await f.occupy();
      expect(await f.due()).toBe(due.id);
      expect((await f.run(due.id)).status).toBe("queued");
      await f.pass(due.id, delay, true);
      await free();
      const failed = await f.run(due.id);
      expect(failed.status).toBe("failed");
      expect(f.asked()).toBe(asked + 1);
      const pending = await f.providerRetries();
      expect(pending).toHaveLength(1);
      const [next] = pending;
      expect(next).toMatchObject({ retryOfRunId: due.id, scheduledRetryReason: "environment_provider_wait",
        scheduledRetryAttempt: due.scheduledRetryAttempt! + 1 });
      const saved = state(next!);
      expect(saved.waitingSince).toBe(state(failed).waitingSince);
      if (!until) {
        const elapsed = failed.startedAt!.getTime() - failed.scheduledRetryAt!.getTime();
        expect(elapsed).toBeGreaterThanOrEqual(delay);
        expect(saved.ownLineMs).toBe((state(due).ownLineMs ?? 0) + elapsed);
      }
      return next!;
    };
    await f.pass((await f.scheduled())!.id, minutes(2));
    await late(minutes(40));
    await late(minutes(10));
    await late(0);
    const until = new Date(Date.now() + minutes(20)).toISOString();
    const named = await late(minutes(5), until);
    expect(named.scheduledRetryAt!.toISOString()).toBe(until);
    expect(state(named).unavailableUntil).toBe(until);
    expect(state(named).ownLineMs).toBeUndefined();

    // Advance the fixture's provider clock past its declared reopening. Only
    // time in line after that reopening belongs to the new window.
    const reopened = new Date(Date.now() - minutes(12)).toISOString();
    await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
      '{environmentProviderWait,unavailableUntil}', to_jsonb(${reopened}::text)) where id = ${named.id}`);
    await db.execute(sql`update heartbeat_runs set result_json = jsonb_set(result_json,
      '{providerFailure,retryAt}', to_jsonb(${reopened}::text)) where id = ${named.retryOfRunId}`);
    const after = await late(minutes(10));
    expect(state(after).unavailableUntil).toBe(reopened);
    expect(state(after).ownLineMs).toBeLessThan(minutes(12));
    await f.reload();
    expect(await f.next()).toMatchObject({ id: after.id, status: "succeeded" });
    expect(await f.providerRetries()).toHaveLength(0);
  }, 180_000);
});
