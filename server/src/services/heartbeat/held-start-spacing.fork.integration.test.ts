import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { adapterExecutionControls } from "../adapter-execution-control.js";
import { currentProcessSpaceHash } from "../controller-process-identity.js";
import { recordFreshContinuationCheck, settleCoalescedFreshContinuationHolds } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { buildIssueBlockersResolvedWakeStateKey, findExistingIssueBlockersResolvedWakeForReadyState } from "../issue-dependency-wakeups.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

type Coordinator = ReturnType<typeof createDeliveryWorkCoordinator>;
type Task = Parameters<Coordinator["register"]>[1];
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a start on hold that is tried again in vain", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("held-start-spacing-");
    db = createDb(database.connectionString);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  const children: ChildProcess[] = [];
  afterEach(async () => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    adapterExecutionControls.clear();
    for (const child of children.splice(0)) child.kill("SIGKILL");
    db.$client.options.debug = false;
    await db.update(agentWakeupRequests).set({ status: "cancelled" });
  });
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task with one ended run and one start on hold behind it. */
  async function seed(input: { behind: "hold" | "queue"; run: "stopped" | "failed" | "succeeded"; status?: string; from?: "agent" | "person"; hold?: "active" | "resolved" }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), commentId = randomUUID();
    const userId = `user-${companyId}`, at = new Date(Date.now() - 3_600_000), person = input.from === "person";
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: at, updatedAt: at });
    await db.insert(companies).values({ id: companyId, name: "Held", issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Report", status: input.status ?? "todo", assigneeAgentId: agentId, responsibleUserId: userId });
    const comment = (id: string, byPerson: boolean) => db.insert(issueComments).values({ id, companyId, issueId, body: "Note", createdAt: at,
      ...(byPerson ? { authorType: "user" as const, authorUserId: userId } : { authorType: "agent" as const, authorAgentId: agentId }) });
    await comment(commentId, person);
    // A release never promotes what waits behind a run that a person stopped.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: input.run === "stopped" ? "cancelled" : input.run,
      runtimeMode: "legacy", issueId, responsibleUserId: userId, contextSnapshot: { issueId }, createdAt: at, startedAt: at, finishedAt: at,
      resultJson: input.run === "stopped" ? { cancellation: { reason: "Stop", source: "operator", expected: true,
        initiator: { type: "user", id: userId }, recordedAt: at.toISOString() },
        executionCancellation: { state: "acknowledged", proof: "local_process_exit", acknowledgedAt: at.toISOString() } } : {} });
    const settled = input.hold !== "active";
    const [hold] = input.behind === "hold" ? await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: settled ? "resolved" : "active", outcome: settled ? "restored" : null, ownerType: "board",
      cause: "legacy_execution_requires_reconciliation", fingerprint: runId, nextAction: "Settle it.", evidence: { runId },
      resolvedAt: settled ? at : null, createdAt: at, updatedAt: at }).returning() : [];
    const start = async (byPerson: boolean, id: string) => (await db.insert(agentWakeupRequests).values({ companyId, agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: byPerson ? "user" : "agent", requestedByActorId: byPerson ? userId : agentId,
      requestedAt: at, createdAt: at, updatedAt: at, payload: { issueId, commentId: id, mutation: "comment",
        ...(hold ? { executionWait: { reason: "execution_recovery", recoveryActionId: hold.id } } : {}),
        _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: id, wakeCommentIds: [id] } } }).returning())[0]!;
    const wake = await start(person, commentId);
    const readWake = async (id = wake.id) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
    const newRuns = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId)));
    const settleHold = () => db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(),
      updatedAt: new Date() }).where(eq(issueRecoveryActions.id, hold!.id));
    return { companyId, agentId, issueId, runId, userId, wake, hold, comment, start, readWake, newRuns, settleHold };
  }

  /** One server's registered worker, one pass at a time, each 31 seconds after the last and after a hint for the whole company. */
  function server(companyId: string) {
    let task!: Task;
    vi.useFakeTimers({ toFake: ["Date"] });
    heartbeatService(db).registerDeferredReceiptWork({ register: (queue: string, value: Task) => {
      if (queue === DELIVERY_QUEUES.deferredExecutionReceipts) task = value;
      return { ready: Promise.resolve(), wake() {}, reschedule() {}, stop: async () => {} };
    } } as unknown as Coordinator, () => true);
    /** How often each pass released a run's queue, and how many statements it sent. */
    return async (count: number, hint: object = {}, each?: (query: string, params: unknown[]) => void) => {
      const releases: number[] = [], statements: number[] = [];
      for (let pass = 0; pass < count; pass++) {
        let sent = 0, released = 0;
        vi.setSystemTime(Date.now() + 31_000);
        db.$client.options.debug = (_connection, query, params) => { sent++; if (query.includes("'configurationIncomplete'")) released++;
          each?.(query, params); };
        task.onSettled?.(new Set([JSON.stringify({ companyId, ...hint })]));
        await task.run(new AbortController().signal);
        db.$client.options.debug = false;
        releases.push(released); statements.push(sent);
      }
      return { releases, statements };
    };
  }
  const none = (count: number) => Array<number>(count).fill(0);

  it.each([["hold", "done", 2], ["queue", "done", 1], ["hold", "blocked", 2], ["queue", "blocked", 1]] as const)(
    "is tried three times, then after 5, 15 and 30 minutes: behind a %s, task %s", async (behind, status, each) => {
    const f = await seed({ behind, run: "stopped", status }), passes = server(f.companyId);
    const seen = await passes(12);
    console.info(`statements a pass (${behind}, ${status}):`, seen.statements.join(" "));
    expect(seen.releases).toEqual([each, each, each, ...none(9)]);
    // A pass that skips the start leaves its row alone.
    const waiting = await f.readWake();
    expect(waiting).toMatchObject({ status: "deferred_issue_execution", runId: null });
    // 31 seconds a pass: 10 passes are over 5 minutes, 30 over 15 and 59 over 30.
    expect((await passes(1)).releases).toEqual([each]);
    expect((await passes(30)).releases).toEqual([...none(29), each]);
    expect((await passes(59)).releases).toEqual([...none(58), each]);
    expect((await passes(59)).releases).toEqual([...none(58), each]);
    expect(await f.newRuns()).toEqual([]);
  }, 120_000);

  it.each(["done", "cancelled"])("only compares a paused start on a %s task, then tries it as soon as the task reopens", async status => {
    const f = await seed({ behind: "queue", run: "stopped", status }), passes = server(f.companyId);
    expect((await passes(3)).releases).toEqual([1, 1, 1]);
    const queries: string[] = [];
    await passes(1, {}, query => queries.push(query));
    // Two company-wide loads (priority and ordinary), then just the comparison for this start.
    expect(queries).toEqual([expect.stringContaining("order by"), expect.stringContaining("order by"), expect.stringContaining("concat_ws")]);
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    expect((await passes(1)).releases).toEqual([1]);
    expect(await f.newRuns()).toEqual([]); // Reopening does not undo the person's Stop.
  }, 60_000);

  it.each(["the hold", "the task", "the agent", "a comment", "the start itself", "a hint that names it", "its run", "its run's lease"])(
    "is tried at the very next pass after a change: %s", async change => {
    const f = await seed({ behind: "hold", run: "stopped", status: "blocked" }), passes = server(f.companyId);
    // The database's own clock ends a lease, so this one ends in real time.
    const leaseEnds = vi.getRealSystemTime() + 4_000;
    if (change === "its run's lease") await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(leaseEnds) }).where(eq(heartbeatRuns.id, f.runId));
    expect((await passes(6)).releases).toEqual([2, 2, 2, 0, 0, 0]);
    if (change === "its run") await db.update(heartbeatRuns).set({ errorCode: "changed" }).where(eq(heartbeatRuns.id, f.runId));
    if (change === "its run's lease") await new Promise(done => setTimeout(done, leaseEnds + 200 - vi.getRealSystemTime()));
    if (change === "the hold") await f.settleHold();
    if (change === "the task") await db.update(issues).set({ priority: "high" }).where(eq(issues.id, f.issueId));
    if (change === "the agent") await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    if (change === "a comment") await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, body: "More",
      authorType: "agent", authorAgentId: f.agentId, createdAt: new Date() });
    if (change === "the start itself") await db.update(agentWakeupRequests).set({ payload: { ...f.wake.payload, note: "changed" } })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    const [next] = (await passes(1, change === "a hint that names it" ? { requestId: f.wake.id } : {})).releases;
    expect(next).toBeGreaterThan(0);
  }, 60_000);

  /** What the look reads and its writers change without its updated_at. */
  async function seedWritten() {
    const f = await seed({ behind: "hold", run: "stopped", status: "blocked" }), at = new Date(Date.now() - 3_600_000);
    const primaryId = randomUUID();
    await db.update(issueRecoveryActions).set({ evidence: { ...f.hold!.evidence, coalescedIntoRecoveryActionId: primaryId,
      continuationDelivery: "coalesced" } }).where(eq(issueRecoveryActions.id, f.hold!.id));
    await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId, status: "released",
      provider: "local", cleanupStatus: "success", releasedAt: at, metadata: { runnerTaskLease: true }, createdAt: at, updatedAt: at });
    const [older] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded", runtimeMode: "native", issueId: f.issueId,
      nativeIssueId: f.issueId, responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId }, createdAt: new Date(+at - 60_000), finishedAt: at }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: older!.id, phase: "committed", createdAt: at, updatedAt: at });
    const times = async () => [...await db.select({ at: issueRecoveryActions.updatedAt }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)),
      ...await db.select({ at: environmentLeases.updatedAt }).from(environmentLeases).where(eq(environmentLeases.issueId, f.issueId)),
      ...await db.select({ at: nativeRunFinalizations.updatedAt }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, f.issueId))];
    const check = (reason: string) => recordFreshContinuationCheck(db, { companyId: f.companyId, actionId: f.hold!.id },
      { kind: "exact_recovery_pending", reason, retryAt: new Date(Date.now() + 60_000), progressAt: Date.now() }, new Date());
    return { ...f, primaryId, times, check };
  }

  it.each(["a check of the hold with another answer", "the hold's delivery", "a stop recorded on the sandbox lease", "a detail of the completion record"])(
    "is tried at the very next pass after a change that sets no time: %s", async change => {
    const f = await seedWritten(), passes = server(f.companyId), before = await f.times();
    expect((await passes(6)).releases.map(count => count > 0)).toEqual([true, true, true, false, false, false]);
    if (change.startsWith("a check")) await f.check("saved_work_recovery_running");
    if (change.startsWith("the hold")) await settleCoalescedFreshContinuationHolds(db, { companyId: f.companyId, primaryId: f.primaryId, delivery: "invalidated" });
    if (change.startsWith("a stop")) await db.update(environmentLeases).set({ metadata: { runnerTaskLease: true, runnerTaskExecutionStopped: true } })
      .where(eq(environmentLeases.issueId, f.issueId));
    if (change.startsWith("a detail")) await db.update(nativeRunFinalizations).set({ failureDetail: { warmSessionClosed: true } })
      .where(eq(nativeRunFinalizations.issueId, f.issueId));
    expect(await f.times()).toEqual(before);
    expect((await passes(1)).releases[0]).toBeGreaterThan(0);
  }, 60_000);

  it("keeps its pause while a check of the hold only renews its own marks", async () => {
    const f = await seedWritten(), passes = server(f.companyId);
    await f.check("saved_work_recovery_running");
    const tries = [];
    for (let pass = 0; pass < 8; pass++) { await f.check("saved_work_recovery_running"); tries.push((await passes(1)).releases[0]! > 0); }
    expect(tries).toEqual([true, true, true, false, false, false, false, false]);
  }, 60_000);

  it.each(["person", "agent"] as const)("starts at the next pass once its hold settles, four minutes into the pause: from a %s", async from => {
    const f = await seed({ behind: "hold", run: from === "person" ? "failed" : "succeeded", from, hold: "active" }), passes = server(f.companyId);
    await passes(3 + 8);
    expect(await f.newRuns()).toEqual([]);
    await f.settleHold();
    await passes(1);
    expect((await f.newRuns()).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
    await passes(3);
    expect(await f.newRuns()).toHaveLength(1);
  }, 60_000);

  it("starts at the next pass when a reopened dependency finishes again behind a settled hold", async () => {
    const f = await seed({ behind: "hold", run: "failed", status: "in_progress" });
    const { companyId, issueId, runId } = f, blocker = randomUUID();
    await db.insert(issues).values({ id: blocker, companyId, title: "Figures", status: "done" });
    await db.insert(issueRelations).values({ companyId, issueId: blocker, relatedIssueId: issueId, type: "blocks" });
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    const key = { companyId, dependentIssueId: issueId, blockerIssueIds: [blocker] };
    await db.update(agentWakeupRequests).set({ reason: "issue_execution_deferred", requestedByActorType: "system", requestedByActorId: null,
      idempotencyKey: buildIssueBlockersResolvedWakeStateKey(key), payload: { issueId, resolvedBlockerIssueId: blocker,
        dependencyWait: { runId, statusVersion: 0, lastStatusDecisionId: null },
        _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: blocker } } })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, blocker));
    const passes = server(companyId);
    await passes(6);
    expect(await f.newRuns()).toEqual([]);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
    expect(await findExistingIssueBlockersResolvedWakeForReadyState(db, key)).toMatchObject({ id: f.wake.id });
    await passes(1);
    expect((await f.newRuns()).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
  }, 60_000);

  it.each(["a person's own request", "an agent's start that carries a person's message", "an agent's start beside a person's request"])(
    "is tried at every pass while a person waits for it: %s", async kind => {
    const own = kind.startsWith("a person"), f = await seed({ behind: "queue", run: "stopped", status: "done", from: own ? "person" : "agent" });
    const passes = server(f.companyId), id = randomUUID();
    if (kind.includes("carries")) {
      await f.comment(id, true);
      const context = f.wake.payload!._paperclipWakeContext as Record<string, unknown>;
      await db.update(agentWakeupRequests).set({ payload: { ...f.wake.payload, _paperclipWakeContext: { ...context, wakeCommentIds: [f.wake.payload!.commentId, id] } } })
        .where(eq(agentWakeupRequests.id, f.wake.id));
    }
    if (kind.includes("beside")) { await f.comment(id, true); await f.start(true, id); }
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(new Set(seen).size).toBe(1);
  }, 60_000);

  it("reads the holds of a task with many of them cheaply", async () => {
    const f = await seed({ behind: "hold", run: "stopped", status: "done" }), pass = server(f.companyId), at = new Date(Date.now() - 3_600_000);
    await db.insert(issueRecoveryActions).values(Array.from({ length: 50 }, (_, index) => ({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", status: "resolved", outcome: "restored", ownerType: "board", cause: "legacy_execution_requires_reconciliation",
      fingerprint: `old-${index}`, nextAction: "Settle it.", evidence: { runId: randomUUID(), text: Array.from({ length: 160 }, () => randomUUID()).join(" ") },
      resolvedAt: at, createdAt: at, updatedAt: at })));
    let look: { query: string; params: unknown[] } | undefined;
    await pass(1, {}, (query, params) => { if (query.includes("concat_ws") && params.includes(f.wake.id)) look = { query, params: [...params] }; });
    const [plan] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${look!.query}`, look!.params as never[]);
    const { Plan, "Execution Time": took } = plan!["QUERY PLAN"][0], pages = Plan["Shared Hit Blocks"] + Plan["Shared Read Blocks"];
    console.info("pages and ms a look, 50 holds of 6 kB:", pages, took);
    // Unpacking each hold once, not once for each part of it that is compared.
    expect(pages).toBeLessThan(300);
  }, 60_000);

  it("unpacks a long saved start once, however many comments of people its task has", async () => {
    const f = await seed({ behind: "queue", run: "stopped", status: "done" }), pass = server(f.companyId);
    await db.insert(issueComments).values(Array.from({ length: 400 }, () => ({ companyId: f.companyId, issueId: f.issueId, body: "Note",
      authorType: "user" as const, authorUserId: f.userId })));
    await db.update(agentWakeupRequests).set({ payload: { ...f.wake.payload, text: Array.from({ length: 800 }, () => randomUUID()).join(" ") } })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    let look: { query: string; params: unknown[] } | undefined;
    await pass(1, {}, (query, params) => { if (query.includes("concat_ws") && params.includes(f.wake.id)) look = { query, params: [...params] }; });
    const [plan] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${look!.query}`, look!.params as never[]);
    const { Plan } = plan!["QUERY PLAN"][0], pages = Plan["Shared Hit Blocks"] + Plan["Shared Read Blocks"];
    console.info("pages a look:", pages);
    // One unpacking of this start is about 10 pages; one for each comment were 2,091 here.
    expect(pages).toBeLessThan(300);
  }, 60_000);

  /** A start on hold only because the process of an ended run may still work, on this machine. */
  async function behindProcess(which: "its last run" | "an earlier run" | "before a stop") {
    const f = await seed({ behind: "queue", run: which === "its last run" ? "failed" : which === "before a stop" ? "stopped" : "succeeded" });
    const child = spawn("sleep", ["600"], { detached: true, stdio: "ignore" });
    children.push(child);
    await once(child, "spawn");
    const pid = child.pid!, at = new Date(Date.now() - 7_200_000), ended = { status: "failed", processPid: pid, processGroupId: pid,
      processStartedAt: new Date((await readProcessStartedAt(pid))!), processHostHash: currentProcessSpaceHash(),
      resultJson: { conversationContinuation: "continue_conversation_v1" } };
    if (which === "its last run") await db.update(heartbeatRuns).set(ended).where(eq(heartbeatRuns.id, f.runId));
    else await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, runtimeMode: "legacy", issueId: f.issueId,
      responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId }, createdAt: at, startedAt: at, finishedAt: at, ...ended });
    const started = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, f.wake.id))).length;
    return { ...f, pid, started, end: async () => { const gone = once(child, "exit"); child.kill("SIGKILL"); await gone; } };
  }

  it.each(["its last run", "an earlier run"] as const)("starts at the next pass once the process it waits for has ended: of %s", async which => {
    const f = await behindProcess(which), passes = server(f.companyId);
    const seen = (await passes(8)).releases;
    console.info(`releases a pass behind a process of ${which}:`, seen.join(" "));
    expect(await f.started()).toBe(0);
    await f.end();
    await passes(1);
    expect(await f.started()).toBe(1);
  }, 60_000);

  /** The seeded run stays last; put the others between it and the old process. */
  async function newerRuns(f: Awaited<ReturnType<typeof behindProcess>>, count: number) {
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, native_issue_id, responsible_user_id,
        context_snapshot, runtime_mode, status, created_at, finished_at)
      select ${f.companyId}, ${f.agentId}, ${f.issueId}, ${f.issueId}, ${f.userId}, jsonb_build_object('issueId', ${f.issueId}::text),
        'native', 'succeeded', at, at from (select now() - interval '90 minutes' + n * interval '1 millisecond' as at
          from generate_series(1, ${count}) n) runs`);
  }

  it.each(["issue", "native", "context"])("tries every pass and starts on process exit behind twenty newer runs: %s", async binding => {
    const f = await behindProcess("an earlier run"), sender = randomUUID();
    await db.insert(agents).values({ id: sender, companyId: f.companyId, name: "Sender", status: "idle", adapterType: "process" });
    await db.update(issueComments).set({ authorAgentId: sender }).where(eq(issueComments.issueId, f.issueId));
    await db.update(agentWakeupRequests).set({ requestedByActorId: sender }).where(eq(agentWakeupRequests.id, f.wake.id));
    if (binding === "native") await db.update(heartbeatRuns).set({ nativeIssueId: f.issueId, issueId: null, contextSnapshot: {}, processPid: null })
      .where(eq(heartbeatRuns.processPid, f.pid));
    if (binding === "context") await db.update(heartbeatRuns).set({ issueId: null, processGroupId: null }).where(eq(heartbeatRuns.processPid, f.pid));
    await newerRuns(f, 19);
    const passes = server(f.companyId), seen = (await passes(8)).releases;
    expect(await f.started()).toBe(0);
    await f.end();
    await passes(1);
    console.info(`releases behind twenty newer runs (${binding}):`, seen.join(" "));
    expect(await f.started()).toBe(1);
    expect(seen.every(count => count > 0)).toBe(true);
  }, 60_000);

  it("still pauses behind a stop when the older process is gone, without scanning the company's runs", async () => {
    const f = await behindProcess("before a stop");
    await db.update(heartbeatRuns).set({ contextSnapshot: {} }).where(eq(heartbeatRuns.processPid, f.pid));
    await newerRuns(f, 2_000);
    await db.execute(sql`analyze heartbeat_runs`);
    const passes = server(f.companyId);
    // Only issue_id names the task here. The stop keeps the message waiting even after exit.
    expect((await passes(5)).releases).toEqual([1, 1, 1, 1, 1]);
    await f.end();
    let look: { query: string; params: unknown[] } | undefined;
    const seen = await passes(6, {}, (query, params) => {
      if (query.includes("concat_ws") && params.includes(f.wake.id)) look = { query, params: [...params] };
    });
    expect(seen.releases).toEqual([1, 1, 1, 0, 0, 0]);
    const plan = await db.$client.unsafe(`explain (analyze, buffers) ${look!.query}`, look!.params as never[]);
    const lines = plan.map(row => row["QUERY PLAN"]).filter(line => line.includes("heartbeat_runs"));
    console.info("run reads with 2,000 newer runs:", lines);
    expect(lines.filter(line => /Index .*Scan .*heartbeat_runs/.test(line) && !line.includes("never executed")).length).toBeGreaterThanOrEqual(2);
    expect(lines.join("\n")).not.toContain("Seq Scan on heartbeat_runs");
  }, 60_000);

  it("starts once, at the next pass of either of two servers, when the process has ended", async () => {
    const f = await behindProcess("an earlier run"), [first, second] = [server(f.companyId), server(f.companyId)];
    await first(5); await second(5);
    expect(await f.started()).toBe(0);
    await f.end();
    await Promise.all([first(1), second(1)]);
    expect(await f.started()).toBe(1);
  }, 60_000);

  it("is tried at every pass while this server still works on an ended run of its task", async () => {
    const f = await seed({ behind: "queue", run: "stopped", status: "done" }), passes = server(f.companyId);
    adapterExecutionControls.set(f.runId, {} as never);
    expect((await passes(6)).releases).toEqual([1, 1, 1, 1, 1, 1]);
    adapterExecutionControls.delete(f.runId);
    expect((await passes(5)).releases).toEqual([1, 1, 1, 0, 0]);
  }, 60_000);

  it("is remembered by each server for itself, and starts once", async () => {
    const f = await seed({ behind: "queue", run: "stopped", status: "blocked" });
    const [first, second] = [server(f.companyId), server(f.companyId)];
    expect((await first(4)).releases).toEqual([1, 1, 1, 0]);
    expect((await second(4)).releases).toEqual([1, 1, 1, 0]);
    // The run no longer counts as stopped by a person, and the task is open again.
    await db.update(heartbeatRuns).set({ status: "succeeded", resultJson: {} }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    await Promise.all([first(1), second(1)]);
    expect((await f.newRuns()).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
  }, 60_000);
});
