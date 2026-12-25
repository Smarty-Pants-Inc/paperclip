// test-budget:allow-standalone-db: fork-only real-Postgres case of a deadlock between two connections (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb, environmentLeases,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createPostgresIssueWakeAdmission, createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { deliverConversationComments, undeliveredConversationComments } from "./agent-conversations.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { cancellationResultJson } from "./run-cancellation.js";
import { heartbeatService } from "./heartbeat.js";
import { completeIssueCommentReceipt } from "./issue-comment-receipt.js";
import { issueReferenceService } from "./issue-references.js";
import { issueService } from "./issues.js";
import { applyOwnershipReportBackstops } from "./native-runtime/native-finalization-reconciler.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "./recovery/ownership-invariant-report.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";

// A saved message whose earlier conversation cannot be confirmed: nobody may take it along.
const unconfirmed = vi.hoisted(() => ({ wakeId: "" }));
vi.mock("./fresh-continuation-fallback.js", async original => {
  const actual = await original<typeof import("./fresh-continuation-fallback.js")>();
  return { ...actual, savedInputSessionDecision: async (...input: Parameters<typeof actual.savedInputSessionDecision>) =>
    input[5] === unconfirmed.wakeId ? "wait" : actual.savedInputSessionDecision(...input) };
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
  const waiting = () => expect.poll(async () => (await outside.execute(sql`select 1 from pg_stat_activity where datname = current_database()
    and wait_event_type = 'Lock'`)).length, { timeout: 20_000, interval: 20 }).toBeGreaterThan(0);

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

  it("does not save a message without the fresh session the person asked for", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
    await refuse(5, commentId);
    const answer = heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system",
      reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: f.issueId, commentId, mutation: "comment" },
      contextSnapshot: { source: "issue.comment", issueId: f.issueId, taskId: f.issueId, commentId, wakeCommentId: commentId,
        wakeReason: "issue_commented", forceFreshSession: true } });
    await expect(answer).rejects.toMatchObject({ cause: { code: "40P01" } });
    expect((await outside.execute(sql`select last_value::int as tries from made_up_tries`))[0]!.tries).toBe(5);
    expect(await saved(f)).toEqual([]);
    expect(await heard(f, commentId)).toBe(0);
  }, 60_000);

  it.each([[100, 100], [1_000, 200], [0, 200]])("caps a retry without extending a lock timeout of %i ms", async (configured, expected) => {
    const { companyId, issueId } = await stoppedRun();
    const connection = createDb(database.connectionString, { maxConnections: 1 });
    try {
      await connection.execute(sql`select set_config('lock_timeout', ${String(configured)}, false)`);
      const timeout = sql`select setting::int as ms from pg_settings where name = 'lock_timeout'`;
      await createPostgresIssueWakeAdmission(connection)({ companyId, issueId, rowWaitMs: 200 }, async tx => {
        expect((await tx.execute(timeout))[0]!.ms).toBe(expected);
        return { kind: "skipped" };
      });
      expect((await connection.execute(timeout))[0]!.ms).toBe(configured);
    } finally {
      await connection.$client.end();
    }
  });

  it.each([["40001", 5], ["23514", 1], ["55P03", 5]])("is asked for again only for a lost conflict or a busy row: %s, %i tries", async (code, tries) => {
    const f = await stoppedRun(), commentId = await comment(f);
    await refuse(1_000, "", code);
    await wake(f, commentId).catch(() => null);
    expect((await outside.execute<{ tries: number }>(sql`select last_value::int as tries from made_up_tries`))[0]!.tries).toBe(tries);
    expect(await saved(f)).toEqual(tries > 1 ? ["wake_lost"] : []);
  }, 60_000);

  // A server that settles the stopped run holds its row meanwhile. Taking a message in waits for that row a second at most.
  describe("while somebody holds the stopped run's row", () => {
    let hurried: ReturnType<typeof createDb>, name = "";
    beforeAll(async () => {
      [{ name }] = await outside.execute<{ name: string }>(sql`select current_database() as name`) as unknown as [{ name: string }];
      await outside.execute(sql.raw(`alter database "${name}" set lock_timeout = '1s'`));
      hurried = createDb(database.connectionString);
    });
    afterAll(async () => { await hurried?.$client.end(); await outside.execute(sql.raw(`alter database "${name}" reset lock_timeout`)); });
    /** Holds the row until `enough`. */
    const whileHeld = (f: Fixture, enough: () => Promise<unknown>) => outside.transaction(async tx => {
      await tx.execute(sql`select 1 from heartbeat_runs where id = ${f.sourceRunId} for update`);
      await enough();
    });
    const waiters = async () => (await db.execute<{ pid: number; since: string }>(sql`select pid, xact_start::text as since from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`)).map(row => `${row.pid} ${row.since}`);
    /** The first try gave up. The later ones wait only for a moment each. */
    async function anotherTry() {
      let first: string | undefined;
      await expect.poll(async () => {
        const now = await waiters();
        first ??= now[0];
        return Boolean(first && !now.includes(first));
      }, { timeout: 20_000, interval: 20 }).toBe(true);
    }
    /** Both passes of a server over saved messages. */
    const bothSweeps = async (f: Fixture) => {
      await sweep(f);
      await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
    };
    const wakes = async (f: Fixture, commentId: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(row => JSON.stringify(row.payload).includes(commentId)).length;
    const free = (error: unknown) => String((error as { cause?: unknown }).cause ?? error);
    // The pass that looks for messages without a wake leaves a task in review or in the backlog out.
    const kinds = ["in_progress", "in_review", "blocked", "backlog"];
    async function on(status: string) {
      const f = await stoppedRun(), commentId = await comment(f);
      await db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
      return { f, commentId };
    }

    it.each(kinds)("is heard once when the row is free again after a try, on a task that is %s", async status => {
      const { f, commentId } = await on(status);
      let answer!: Promise<string>;
      await whileHeld(f, async () => {
        answer = wake(f, commentId, hurried).then(run => run ? "woken" : "kept for later", free);
        await anotherTry();
      });
      expect(await answer).toBe("woken");
      expect({ heard: await heard(f, commentId), wakes: await wakes(f, commentId) }).toEqual({ heard: 1, wakes: 1 });
      await sweep(f);
      expect({ heard: await heard(f, commentId), wakes: await wakes(f, commentId) }).toEqual({ heard: 1, wakes: 1 });
    }, 60_000);

    it.each(kinds)("is saved when the row stays busy, and heard once as soon as it is free, on a task that is %s", async status => {
      const { f, commentId } = await on(status);
      let answer = "";
      await whileHeld(f, async () => { answer = await wake(f, commentId, hurried).then(run => run ? "woken" : "kept for later", free); });
      expect(answer).toBe("kept for later");
      expect(await saved(f), "kept for later means that it is kept").toEqual(["wake_lost"]);
      await sweep(f);
      await sweep(f);
      expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: 1, saved: [] });
    }, 60_000);

    // That pass leaves a person's own conversation with the agent out too. It has a list of its own: what isn't delivered stays on it.
    describe("in a person's own conversation", () => {
      async function said(first: (f: Fixture) => Promise<void> = async () => {}) {
        const f = await stoppedRun(), commentId = randomUUID();
        await db.update(issues).set({ status: "in_progress", conversationAgentId: f.agentId, conversationUserId: person, conversationState: "active" }).where(eq(issues.id, f.issueId));
        await first(f);
        await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: person,
          body: "Please go on with the other part.", clientRequestId: randomUUID() });
        const deliver = (on = db) => deliverConversationComments(on, { id: f.issueId, companyId: f.companyId, conversationAgentId: f.agentId },
          (agentId, options) => heartbeatService(on).wakeup(agentId, options));
        const owed = async () => (await undeliveredConversationComments(db, f.companyId, f.issueId)).length;
        return { f, commentId, deliver, owed };
      }

      it("is heard once when the row is free again after a try", async () => {
        const { f, commentId, deliver, owed } = await said();
        let answer!: Promise<string>;
        await whileHeld(f, async () => {
          answer = deliver(hurried).then(String, free);
          await anotherTry();
        });
        expect(await answer).toBe("delivered");
        await deliver();
        expect({ heard: await heard(f, commentId), wakes: await wakes(f, commentId), owed: await owed() }).toEqual({ heard: 1, wakes: 1, owed: 0 });
      }, 60_000);

      it("is still owed when the row stays busy, and the server itself delivers it, once, although nobody writes again", async () => {
        const work = createDeliveryWorkCoordinator({ owner: hurried, canRun: () => true, onError: () => undefined });
        await heartbeatService(hurried).registerIssueStateRecoveryWork(work, () => true).ready;
        let release = () => {}, holding: Promise<unknown> = Promise.resolve();
        try {
          const { f, commentId, deliver, owed } = await said(f => new Promise<void>((held, failed) => {
            holding = whileHeld(f, () => { held(); return new Promise<void>(done => { release = done; }); });
            holding.catch(failed);
          }));
          expect(await deliver(hurried).then(String, free)).toBe("deferred");
          // The server comes back for it by itself. It finds the row busy still, and has to come once more.
          await expect.poll(waiters, { timeout: 45_000, interval: 20 }).not.toEqual([]);
          await expect.poll(waiters, { timeout: 10_000, interval: 20 }).toEqual([]);
          expect({ heard: await heard(f, commentId), wakes: await wakes(f, commentId), owed: await owed() }).toEqual({ heard: 0, wakes: 0, owed: 1 });
          release();
          await holding;
          await expect.poll(() => heard(f, commentId), { timeout: 65_000, interval: 250 }).toBe(1);
          await deliver();
          expect({ heard: await heard(f, commentId), wakes: await wakes(f, commentId), owed: await owed() }).toEqual({ heard: 1, wakes: 1, owed: 0 });
        } finally { release(); await holding.catch(() => undefined); await work.stop(); }
      }, 180_000);
    });

    it("is answered as kept, not as an error, when the task's own row gets busy as well", async () => {
      const f = await stoppedRun(), commentId = randomUUID();
      await db.update(issues).set({ status: "in_progress", conversationAgentId: f.agentId, conversationUserId: person, conversationState: "active" }).where(eq(issues.id, f.issueId));
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: person,
        body: "Please go on with the other part.", clientRequestId: randomUUID() });
      const deliver = (on = db) => deliverConversationComments(on, { id: f.issueId, companyId: f.companyId, conversationAgentId: f.agentId },
        (agentId, options) => heartbeatService(on).wakeup(agentId, options));
      let answer!: Promise<string>, second!: Promise<unknown>, taken!: () => void;
      const isTaken = new Promise<void>(resolve => { taken = resolve; });
      await whileHeld(f, async () => {
        answer = deliver(hurried).then(String, free);
        await anotherTry();
        // Queued behind the message's own try, it has the row as soon as that one gives up, and keeps it until the answer is there.
        second = outside.transaction(async tx => { await tx.execute(sql`select 1 from issues where id = ${f.issueId} for update`); taken(); await answer; });
        await isTaken;
      });
      expect(await answer).toBe("deferred");
      await second;
      expect(await deliver()).toBe("delivered");
      expect(await heard(f, commentId)).toBe(1);
    }, 60_000);

    it("ends in an error when nothing keeps it: the start of a task that was just assigned", async () => {
      const f = await stoppedRun(), issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId: f.companyId, title: "Another task", status: "todo", assigneeAgentId: f.agentId, responsibleUserId: person });
      await refuse(1_000, "", "55P03");
      const answer = await heartbeatService(db).wakeup(f.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", requestedByActorType: "system",
        payload: { issueId, mutation: "create" }, contextSnapshot: { issueId, taskId: issueId, source: "issue.create", wakeReason: "issue_assigned" } }).then(() => "answered", free);
      expect(answer).toContain("deadlock detected"); // The made-up refusal's text; its code is the busy row's.
      expect(await saved(f)).toEqual([]);
    }, 60_000);

    it("is saved too on a task that no run has worked on yet", async () => {
      const f = await stoppedRun(), issueId = randomUUID(), commentId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId: f.companyId, title: "Another task", status: "todo", assigneeAgentId: f.agentId, responsibleUserId: person });
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId, authorType: "user", authorUserId: person, body: "Please begin." });
      await refuse(1_000, "", "55P03");
      expect(await wake({ ...f, issueId }, commentId)).toBeNull();
      expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: 0, saved: ["wake_lost"] });
      await refuse(0);
      await bothSweeps(f);
      await bothSweeps(f);
      expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: 1, saved: [] });
    }, 60_000);

    /** What the comment route does with a person's words before it answers: it saves them, and then their entry in the task's history. */
    async function send(f: Fixture, body: string) {
      const comment = await issueService(hurried).addComment(f.issueId, body, { userId: person }, { clientRequestId: randomUUID() });
      await record(f, comment.id);
    }
    const record = (f: Fixture, commentId: string) => completeIssueCommentReceipt(hurried, issueReferenceService(hurried), { companyId: f.companyId, issueId: f.issueId, commentId,
      activity: () => ({ companyId: f.companyId, actorType: "user", actorId: person, action: "issue.comment_added", entityType: "issue", entityId: f.issueId, details: {} }) });
    const entries = async (f: Fixture) => (await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.comment_added")))).length;

    it("lets the next comment be written while a retry waits for the stopped run with a shorter lock timeout", async () => {
      const { f, commentId } = await on("in_progress");
      const url = new URL(database.connectionString);
      url.searchParams.set("lock_timeout", "100ms");
      const retrying = createDb(url.toString());
      // The later writer can wait longer than the configured limit, but not as long as the retry's default cap.
      url.searchParams.set("lock_timeout", "150ms");
      const writer = createDb(url.toString());
      try {
        const comments = issueService(writer);
        let answer!: Promise<string>, written = "";
        await whileHeld(f, async () => {
          answer = wake(f, commentId, retrying).then(run => run ? "woken" : "deferred", free);
          await anotherTry();
          await waiting(); // A retry holds the task row and is waiting for the stopped run.
          written = await comments.addComment(f.issueId, "One more detail.", { userId: person }, { clientRequestId: randomUUID() })
            .then(() => "saved", free);
        });
        expect(await answer).toBe("woken");
        expect(written).toBe("saved");
      } finally {
        await writer.$client.end();
        await retrying.$client.end();
      }
    }, 60_000);

    it("doesn't keep the person's next messages from being saved while it is tried again", async () => {
      const { f, commentId } = await on("in_progress"), answers: string[] = [];
      let answer!: Promise<string>;
      await whileHeld(f, async () => {
        answer = wake(f, commentId, hurried).then(run => run ? "woken" : "kept for later", free);
        await anotherTry();
        // Several senders, so that one of them meets each later try from its beginning.
        const until = Date.now() + 2_500;
        await Promise.all([1, 2, 3].map(async sender => { while (Date.now() < until) answers.push(await send(f, `Message of ${sender}`).then(() => "saved", free)); }));
      });
      expect(new Set(answers)).toEqual(new Set(["saved"]));
      expect(await entries(f)).toBe(answers.length);
      await answer;
    }, 60_000);

    it("is answered as saved when the task's own row is busy after it was saved, and its entry in the history follows", async () => {
      const { f, commentId } = await on("in_progress");
      let answered = "";
      await outside.transaction(async tx => {
        await tx.execute(sql`select 1 from issues where id = ${f.issueId} for update`);
        answered = await record(f, commentId).then(() => "saved", free);
      });
      expect(answered).toBe("saved");
      await expect.poll(() => entries(f), { timeout: 30_000 }).toBe(1);
    }, 60_000);

    it("keeps its receipt, without an error, when a saved message is offered again", async () => {
      const { f, commentId } = await on("in_progress");
      await refuse(1_000);
      await wake(f, commentId);
      await refuse(0);
      expect(await saved(f)).toEqual(["wake_lost"]);
      await whileHeld(f, () => heartbeatService(hurried).resumeExecutionWaitComments({ companyId: f.companyId }));
      expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: 0, saved: ["wake_lost"] });
      await bothSweeps(f);
      await bothSweeps(f);
      expect({ heard: await heard(f, commentId), saved: await saved(f) }).toEqual({ heard: 1, saved: [] });
    }, 60_000);
  });

  it("is saved beside another saved message that it may not take along", async () => {
    const f = await stoppedRun(), first = await comment(f);
    await refuse(1_000);
    await wake(f, first);
    await refuse(0);
    const [{ id }] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))) as [{ id: string }];
    unconfirmed.wakeId = id;
    try {
      const second = await comment(f);
      const answer = await wake(f, second).then(run => run ? "woken" : "kept for later", error => String(error));
      const kept = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
        .filter(row => JSON.stringify(row.payload).includes(second)).length;
      expect({ answer, kept, heard: await heard(f, second) }).toEqual({ answer: "kept for later", kept: 1, heard: 0 });
    } finally { unconfirmed.wakeId = ""; }
  }, 60_000);

  /** Which messages the waiting starts carry, in the order in which the agent reads them, and which one each start answers last. */
  const read = async (f: Fixture) => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued"))))
    .map(run => ({ messages: run.contextSnapshot?.wakeCommentIds, last: run.contextSnapshot?.wakeCommentId }));

  it("goes into one start with a message that comes while it still tries, and stands before it", async () => {
    const f = await stoppedRun(), first = await comment(f);
    await refuse(3, first);
    const answer = wake(f, first).then(() => "woken", error => String(error));
    await expect.poll(async () => (await outside.execute<{ is_called: boolean }>(sql`select is_called from made_up_tries`))[0]!.is_called, { interval: 5 }).toBe(true);
    const second = await comment(f);
    await wake(f, second);
    expect(await answer).toBe("woken");
    await sweep(f);
    expect(await read(f)).toEqual([{ messages: [first, second], last: second }]);
    expect(await saved(f)).toEqual([]);
  }, 60_000);

  it("is never overtaken: a later message is not let in before the one that still tries", async () => {
    const f = await stoppedRun(), first = await comment(f);
    await refuse(3, first);
    const answer = wake(f, first);
    await expect.poll(async () => (await outside.execute<{ is_called: boolean }>(sql`select is_called from made_up_tries`))[0]!.is_called, { interval: 5 }).toBe(true);
    // Its start would begin at once if the agent were free, without the message before it.
    const later = await wake(f, await comment(f));
    expect(later?.contextSnapshot?.wakeCommentIds).toContain(first);
    await answer;
  }, 60_000);

  it("stands before a later message that another server let in meanwhile, unless the person has put those in an order", async () => {
    const f = await stoppedRun(), [first, second, third, fourth] = [await comment(f), await comment(f), await comment(f), await comment(f)];
    await wake(f, second!);
    await wake(f, first!);
    expect(await read(f)).toEqual([{ messages: [first, second], last: second }]);
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ wakeCommentIds: [fourth, first, second], wakeCommentId: second, commentId: second })}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    await wake(f, third!);
    expect(await read(f)).toEqual([{ messages: [fourth, first, second, third], last: third }]);
  }, 60_000);

  it("does not keep a later message for ever when it never comes back itself", async () => {
    const f = await stoppedRun(), first = await comment(f), stuck = createDb(database.connectionString, { maxConnections: 4 });
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    try {
      await refuse(1, first);
      const answer = wake(f, first, stuck).then(() => "woken", error => String(error));
      await expect.poll(async () => (await outside.execute<{ is_called: boolean }>(sql`select is_called from made_up_tries`))[0]!.is_called, { interval: 5 }).toBe(true);
      // Its next try gets no connection as long as these are taken.
      const taken = Promise.all([1, 2, 3, 4].map(() => stuck.transaction(async () => { await released; })));
      const second = await comment(f);
      expect((await wake(f, second))?.contextSnapshot?.wakeCommentIds).toEqual([second]);
      release();
      await taken;
      expect(await answer).toBe("woken");
      expect(await read(f)).toEqual([{ messages: [first, second], last: second }]);
    } finally { release(); await stuck.$client.end(); }
  }, 60_000);

  it("is heard before a later one when both had to be saved", async () => {
    const f = await stoppedRun(), first = await comment(f);
    await refuse(1_000, first);
    const answer = wake(f, first).then(run => run ? "woken" : "kept for later");
    await expect.poll(async () => (await outside.execute<{ is_called: boolean }>(sql`select is_called from made_up_tries`))[0]!.is_called, { interval: 5 }).toBe(true);
    const second = await comment(f), later = wake(f, second).then(run => run ? "woken" : "kept for later");
    expect([await answer, await later]).toEqual(["kept for later", "kept for later"]);
    await refuse(0);
    await sweep(f);
    await sweep(f);
    expect(await read(f)).toEqual([{ messages: [first, second], last: second }]);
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

  it("is found by the next server's pass when the server closes under the wake", async () => {
    const f = await stoppedRun(), commentId = await comment(f);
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
