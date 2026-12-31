// test-budget:allow-standalone-db: fork-only real-Postgres case of a deadlock between two connections (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb, environmentLeases,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { issueRoutes } from "../routes/issues.js";
import { cancellationResultJson } from "./run-cancellation.js";
import { heartbeatService } from "./heartbeat.js";
import { applyOwnershipReportBackstops } from "./native-runtime/native-finalization-reconciler.js";
import { createOwnershipReportState, runOwnershipReconciliationPass, USER_COMMENT_WITHOUT_WAKE } from "./recovery/ownership-invariant-report.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";

const refusedVersion = vi.hoisted(() => ({ issueId: "" }));
vi.mock("./claude-code-version-failure.js", async original => {
  const actual = await original<typeof import("./claude-code-version-failure.js")>();
  return { ...actual, readTaskClaudeCodeRetryBlock: async (...input: Parameters<typeof actual.readTaskClaudeCodeRetryBlock>) =>
    input[1].id === refusedVersion.issueId ? "This model requires a newer version." : actual.readTaskClaudeCodeRetryBlock(...input) };
});

// Fork: a person's message right after a Stop wakes the agent in one transaction that locks the task and then the stopped
// run. A write that settles that run locks them the other way round, for example the insert of a workspace operation,
// whose foreign keys lock the run and then the task. PostgreSQL ends one of the two. The message must be heard anyway.
const support = await getEmbeddedPostgresTestSupport();
const person = "board-person";

describe.skipIf(!support.supported).each([["one server", "false"], ["shared work", "true"]])("a person's message whose wake loses a deadlock (%s)", (_name, shared) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let outside: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
    database = await startEmbeddedPostgresTestDatabase("wake-deadlock-");
    db = createDb(database.connectionString);
    outside = createDb(database.connectionString, { maxConnections: 2 });
    // Refuses the first tries of a wake as PostgreSQL refuses the victim of a deadlock. A sequence survives the rollback.
    await outside.execute(sql.raw(`create sequence made_up_tries; create table made_up_refusals (n int not null, only_with text not null, starts boolean not null default false, code text not null default '40P01'); insert into made_up_refusals values (0, '');
      create function made_up_deadlock() returns trigger language plpgsql as $$ begin
        if new.status = 'queued' and strpos(new.context_snapshot::text, (select only_with from made_up_refusals)) > 0
          and (select n from made_up_refusals) > 0 and nextval('made_up_tries') <= (select n from made_up_refusals)
        then raise exception 'deadlock detected' using errcode = (select code from made_up_refusals); end if; return new; end $$;
      create trigger made_up_deadlock before insert on heartbeat_runs for each row execute function made_up_deadlock();
      create function made_up_start() returns trigger language plpgsql as $$ begin
        if old.status = 'queued' and new.status = 'running' and (select starts from made_up_refusals)
        then raise exception 'deadlock detected' using errcode = '40P01'; end if; return new; end $$;
      create trigger made_up_start before update on heartbeat_runs for each row execute function made_up_start()`));
  }, 90_000);
  afterEach(() => refuse(0));
  afterAll(async () => { vi.unstubAllEnvs(); await outside?.$client.end(); await db?.$client.end(); await database?.cleanup(); });
  const refuse = (tries: number, only = "", code = "40P01") =>
    outside.execute(sql.raw(`update made_up_refusals set n = ${tries}, only_with = '${only}', code = '${code}'; alter sequence made_up_tries restart`));

  /** A native run that was cut off, as it ended: its result committed, its sandbox gone, its task released by the real release. */
  async function stoppedRun() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID();
    const startedAt = new Date(Date.now() - 15 * 60_000), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Fork review", defaultResponsibleUserId: person,
      issuePrefix: `U${companyId.replaceAll("-", "").slice(0, 8)}` });
    await db.insert(authUsers).values({ id: person, name: "Person", email: `${person}@example.test`,
      createdAt: startedAt, updatedAt: startedAt }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review a pull request", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: person });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    const ended = { status: "cancelled", startedAt, finishedAt, runtimeMode: "native" as const, errorCode: "cancelled",
      error: "Native session cancelled", resultJson: {} };
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", startedAt, finishedAt, errorCode: "cancelled", error: ended.error,
      invocationSource: "assignment", triggerDetail: "system", completionContractId: contractId, nativePhase: "committed",
      runnerInstanceId: randomUUID(),
      contextSnapshot: { issueId },
      resultJson: cancellationResultJson(ended, "cancelled", { stopReason: "cancelled", prpRunTerminalState: "cancelled" },
        "cancelled", "Native session cancelled") });
    // The synthetic result the runner sends for a cut turn, accepted and committed.
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: sourceRunId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", canonicalSha256: resultId,
      resultJson: { summary: "The Pi run stopped before it completed.", terminal: { runTerminalState: "cancelled",
        turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" } } });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "committed", resultId,
      attempt: 1 });
    await db.update(issues).set({ executionRunId: sourceRunId }).where(eq(issues.id, issueId));
    const lease = { id: randomUUID(), companyId, heartbeatRunId: sourceRunId, provider: "boat", providerLeaseId: `box-${sourceRunId}` };
    await db.insert(environmentLeases).values({ ...lease, leasePolicy: "ephemeral", status: "released", releasedAt: finishedAt, cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => person,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    });
    await release({ companyId, runId: sourceRunId, now: new Date(), suppressImmediateRecovery: true });
    // Occupy the agent's only slot so a new turn is admitted (queued) without launching a provider.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    return { companyId, agentId, issueId, sourceRunId };
  }
  type Fixture = Awaited<ReturnType<typeof stoppedRun>>;

  async function comment(f: Fixture) {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: person,
      body: "Please go on with the other part." });
    // As the comment route does for a person's message on a blocked task.
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    return commentId;
  }
  /** The wake of the comment route. */
  const wake = (f: Fixture, commentId: string, on = db) => heartbeatService(on).wakeup(f.agentId, { source: "automation", triggerDetail: "system",
    reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
    payload: { issueId: f.issueId, commentId, mutation: "comment" },
    contextSnapshot: { source: "issue.comment", issueId: f.issueId, taskId: f.issueId, commentId, wakeCommentId: commentId, wakeReason: "issue_commented" } });
  /** The runs that carry the comment. */
  const heard = async (f: Fixture, commentId: string) => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    ne(heartbeatRuns.id, f.sourceRunId)))).filter(run => run.contextSnapshot && JSON.stringify(run.contextSnapshot).includes(commentId)).length;
  const saved = async (f: Fixture) => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(row => (row.payload?.executionWait as { reason?: string } | undefined)?.reason);
  /** What a server does with saved messages on its own. */
  const sweep = (f: Fixture) => heartbeatService(db).resumeExecutionWaitComments({ companyId: f.companyId });
  const waiting = (count = 1) => expect.poll(async () => (await outside.execute(sql`select 1 from pg_stat_activity where datname = current_database()
    and wait_event_type = 'Lock'`)).length, { timeout: 20_000, interval: 20 }).toBeGreaterThanOrEqual(count);

  it.each(["the run's own last write", "the insert of a workspace operation"])("is heard once when it loses against %s", async writer => {
    const f = await stoppedRun(), commentId = await comment(f);
    let answer!: Promise<unknown>;
    await outside.transaction(async tx => {
      // This side looks for a deadlock later, so that the wake is the one that PostgreSQL ends.
      await tx.execute(sql`set local deadlock_timeout = '20s'`);
      if (writer === "the run's own last write") await tx.update(heartbeatRuns).set({ updatedAt: new Date() }).where(eq(heartbeatRuns.id, f.sourceRunId));
      else await tx.insert(workspaceOperations).values({ companyId: f.companyId, heartbeatRunId: f.sourceRunId, phase: "workspace_recovery" });
      answer = wake(f, commentId).then(() => "woken", error => String((error as { cause?: unknown }).cause ?? error));
      await waiting();
      if (writer === "the run's own last write") await tx.update(issues).set({ updatedAt: new Date() }).where(eq(issues.id, f.issueId));
      else await tx.update(workspaceOperations).set({ issueId: f.issueId }).where(eq(workspaceOperations.heartbeatRunId, f.sourceRunId));
    });
    expect(await answer).toBe("woken");
    expect(await heard(f, commentId)).toBe(1);
    await sweep(f);
    expect(await heard(f, commentId)).toBe(1);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it("does not start a run when the transaction that wins the deadlock cancels the task", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    let answer!: Promise<unknown>;
    await outside.transaction(async tx => {
      await tx.execute(sql`set local deadlock_timeout = '20s'`);
      // The wake holds the task when it tries to insert the run. Cancel in the opposite order.
      await tx.execute(sql`lock table heartbeat_runs in share mode`);
      answer = wake(f, commentId).then(() => "settled", error => String(error));
      await waiting();
      await tx.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(eq(issues.id, f.issueId));
    });
    expect(await answer).toBe("settled");
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]?.status).toBe("cancelled");
    expect(await heard(f, commentId)).toBe(0);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it("is saved when every try loses, and heard once as soon as the way is free", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    await refuse(1_000);
    expect(await wake(f, commentId).then(() => "saved", error => String((error as { cause?: unknown }).cause ?? error))).toBe("saved");
    expect(await saved(f)).toEqual(["wake_lost"]);
    expect(await heard(f, commentId)).toBe(0);
    await refuse(0);
    await sweep(f);
    await sweep(f);
    expect(await heard(f, commentId)).toBe(1);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it.each([["40001", 5], ["23514", 1], ["55P03", 1]])("is asked for again only for a lost conflict: %s, %i tries", async (code, tries) => {
    const f = await stoppedRun(), commentId = await comment(f);
    await refuse(1_000, "", code);
    await wake(f, commentId).catch(() => null);
    expect((await outside.execute<{ tries: number }>(sql`select last_value::int as tries from made_up_tries`))[0]!.tries).toBe(tries);
    expect(await saved(f)).toEqual(tries > 1 ? ["wake_lost"] : []);
  }, 60_000);

  it("goes into one start with a message that comes while it still tries", async () => {
    const f = await stoppedRun(), first = await comment(f);
    await refuse(3, first);
    const answer = wake(f, first).then(() => "woken", error => String(error));
    await expect.poll(async () => (await outside.execute<{ is_called: boolean }>(sql`select is_called from made_up_tries`))[0]!.is_called, { interval: 5 }).toBe(true);
    const second = await comment(f);
    await wake(f, second);
    expect(await answer).toBe("woken");
    await sweep(f);
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    expect(runs.map(run => [...run.contextSnapshot?.wakeCommentIds as string[]].sort())).toEqual([[first, second].sort()]);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it("is not asked for twice when a step after its commit loses", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    // Free the agent, so that the wake goes on to start the run it has just saved; and refuse that start.
    await db.delete(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "running")));
    await outside.execute(sql`update made_up_refusals set starts = true`);
    try {
      expect(await wake(f, commentId).then(() => "woken", error => String((error as { cause?: unknown }).cause ?? error)))
        .toBe(shared === "true" ? "woken" : "PostgresError: deadlock detected"); // With shared work a worker starts the run.
      expect(await heard(f, commentId)).toBe(1);
      expect(await saved(f)).toEqual([]);
    } finally {
      await db.update(heartbeatRuns).set({ status: "cancelled" }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
      await outside.execute(sql`update made_up_refusals set starts = false`);
    }
  }, 60_000);

  it.each(["todo", "blocked"])("is found by the next server's pass when the server closes under the wake and the task is %s", async status => {
    const f = await stoppedRun(), commentId = await comment(f);
    // The end of the stopped run can block the task after the message has moved it on.
    await db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    const closing = new Proxy(db, { get(target, property, receiver) {
      if (property !== "transaction") return Reflect.get(target, property, receiver);
      return (...args: Parameters<typeof db.transaction>) => target.transaction(async tx => {
        const result = await args[0](tx) as { kind?: string } | undefined;
        if (result?.kind === "queued") throw Object.assign(new Error("write CONNECTION_ENDED"), { code: "CONNECTION_ENDED" });
        return result as never;
      }, args[1]);
    } });
    await expect(wake(f, commentId, closing)).rejects.toMatchObject({ code: "CONNECTION_ENDED" });
    expect(await heard(f, commentId)).toBe(0);
    for (let pass = 0; pass < 2; pass++) {
      const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), now: new Date(Date.now() + 31_000) });
      await applyOwnershipReportBackstops(db, report);
      await sweep(f);
    }
    expect(await heard(f, commentId)).toBe(1);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it.each(["was heard already", "waits for the stopped sandbox", "is kept without a wake on purpose"])("is left alone on a blocked task when it %s", async why => {
    const f = await stoppedRun(), commentId = await comment(f);
    if (why === "waits for the stopped sandbox") await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null, metadata: {} })
      .where(eq(environmentLeases.companyId, f.companyId));
    if (why === "is kept without a wake on purpose") refusedVersion.issueId = f.issueId;
    else await wake(f, commentId);
    const runs = why === "was heard already" ? 1 : 0, waits = why === "waits for the stopped sandbox" ? ["remote_cleanup"] : [];
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(0), finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    for (let pass = 1; pass <= 3; pass++) {
      const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), now: new Date(Date.now() + pass * 31_000) });
      await applyOwnershipReportBackstops(db, report);
      await sweep(f);
      expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: runs, saved: waits });
    }
  }, 60_000);

  /** What a person does on the task's page, through the page's own routes. */
  function page(f: Fixture) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [f.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return {
      change: (body: Record<string, unknown>) => request(app).patch(`/api/issues/${f.issueId}`).send(body).expect(200),
      write: async (body: string) => (await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body }).expect(201)).body.id as string,
    };
  }
  async function passes(f: Fixture, count: number) {
    for (let pass = 1; pass <= count; pass++) {
      const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), now: new Date(Date.now() + pass * 31_000) });
      await applyOwnershipReportBackstops(db, report);
      await sweep(f);
      // The server's whole pass: the one above only looks at messages behind a hold that still stands.
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  }
  /** A person's Blocked says what the task waits for. */
  const blocked = { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the bank." } };
  const comments = async (f: Fixture) => (await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
    eq(issueComments.authorUserId, person)))).map(row => row.id);

  async function scan(commentId: string) {
    const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), now: new Date(Date.now() + 31_000) });
    expect(report.violations).toContainEqual(expect.objectContaining({ reason: USER_COMMENT_WITHOUT_WAKE, recordId: commentId }));
    return report;
  }

  it("does not act on a scan made before a person closed the task and set it back to Blocked", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    const report = await scan(commentId);
    const { change } = page(f);
    await change({ status: "done" });
    await change(blocked);
    expect(await applyOwnershipReportBackstops(db, report)).toEqual({ retryNeeded: false });
    const receipts = await saved(f);
    await sweep(f);
    expect({ receipts, runs: await heard(f, commentId) }).toEqual({ receipts: [], runs: 0 });
  }, 60_000);

  it("writes one receipt when two servers find the same unheard comment on a blocked task", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    const first = await scan(commentId), second = await scan(commentId);
    let results!: Promise<{ retryNeeded: boolean }[]>;
    await db.transaction(async tx => {
      // Both writers must get past any unlocked checks before either can save a receipt.
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
      results = Promise.all([applyOwnershipReportBackstops(db, first), applyOwnershipReportBackstops(outside, second)]);
      await waiting(2);
    });
    expect(await results).toEqual([{ retryNeeded: false }, { retryNeeded: false }]);
    // The drain can coalesce duplicate receipts into a single run. Count them before it runs.
    expect(await saved(f)).toEqual(["wake_lost"]);
    await sweep(f);
    expect(await heard(f, commentId)).toBe(1);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it.each(["cancels the task, writes a closing word", "closes the task with a word", "writes on a task in review", "writes a word, closes the task"])(
    "starts nothing when the person %s and then sets it to Blocked", async order => {
    const f = await stoppedRun(), { change, write } = page(f);
    if (order.startsWith("cancels")) { await change({ status: "cancelled" }); await write("We no longer need this."); }
    if (order.startsWith("closes")) await change({ status: "done", comment: "Good enough, thank you." });
    if (order === "writes on a task in review") {
      await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
      await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: person, body: "I will look at it." });
    }
    // Its wake is lost, and before the pass finds it the person has closed the task.
    if (order.startsWith("writes a word")) { await comment(f); await change({ status: "done" }); }
    await change(blocked);
    const [commentId, ...more] = await comments(f);
    expect(more).toEqual([]);
    await passes(f, 3);
    expect({ heard: await heard(f, commentId!), saved: await saved(f) }).toEqual({ heard: 0, saved: [] });
  }, 60_000);

  it.each(["set to Blocked by hand after it", "reopened by it"])("is still found when its wake got lost and the task was %s", async how => {
    const f = await stoppedRun(), { change } = page(f);
    let commentId: string;
    if (how.startsWith("set")) { commentId = await comment(f); await change(blocked); }
    else {
      await change({ status: "done" });
      // The page's one step: the task goes back to to do, and the message stands on it. The page has its answer before the wake
      // is asked for, and the database refuses that wake.
      await refuse(1_000, "", "23514");
      await change({ status: "todo", comment: "One thing is still open." });
      commentId = (await comments(f))[0]!;
      await expect.poll(async () => (await outside.execute<{ over: boolean }>(sql`select is_called and not exists (select 1 from pg_stat_activity
        where datname = current_database() and pid <> pg_backend_pid() and state <> 'idle') as over from made_up_tries`))[0]!.over, { interval: 20, timeout: 20_000 }).toBe(true);
      await refuse(0);
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    }
    expect(await heard(f, commentId)).toBe(0);
    await expect.poll(async () => { await passes(f, 1); return { heard: await heard(f, commentId), saved: await saved(f) }; }, { timeout: 30_000 }).toEqual({ heard: 1, saved: [] });
    await passes(f, 2);
    expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: 1, saved: [] });
  }, 60_000);

  it("is never heard twice when the wake was saved and only its answer got lost", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    let lose = true;
    const lossy = new Proxy(db, { get(target, property, receiver) {
      if (property !== "transaction") return Reflect.get(target, property, receiver);
      return async (...args: Parameters<typeof db.transaction>) => {
        const result = await target.transaction(...args) as { kind?: string } | undefined;
        if (!lose || result?.kind !== "queued") return result;
        lose = false;
        throw Object.assign(new Error("write CONNECTION_CLOSED"), { code: "CONNECTION_CLOSED" });
      };
    } });
    await expect(wake(f, commentId, lossy)).rejects.toMatchObject({ code: "CONNECTION_CLOSED" });
    expect(lose).toBe(false);
    await sweep(f);
    expect(await heard(f, commentId)).toBe(1);
    expect(await saved(f)).toEqual([]);
  }, 60_000);
});
