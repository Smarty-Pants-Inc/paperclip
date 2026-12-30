import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issueTreeHolds, issues, issueWatchdogs, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { adapterExecutionControls } from "../adapter-execution-control.js";
import { currentProcessSpaceHash } from "../controller-process-identity.js";
import { heartbeatService } from "../heartbeat.js";
import { readProcessStartedAt } from "../hot-restart.js";
import { issueService } from "../issues.js";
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
    /** The saved start, with other marks in what it carries. */
    const rewrite = (change: { agentId?: string; context: Record<string, unknown> }) => db.update(agentWakeupRequests).set({
      ...(change.agentId ? { agentId: change.agentId } : {}), payload: { ...wake.payload,
        _paperclipWakeContext: { ...wake.payload!._paperclipWakeContext as Record<string, unknown>, ...change.context } } })
      .where(eq(agentWakeupRequests.id, wake.id));
    const readWake = async (id = wake.id) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
    const newRuns = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId)));
    const settleHold = () => db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(),
      updatedAt: new Date() }).where(eq(issueRecoveryActions.id, hold!.id));
    return { companyId, agentId, issueId, runId, userId, wake, hold, comment, start, rewrite, readWake, newRuns, settleHold };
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

  it.each([["hold", "done", 2], ["queue", "done", 1], ["queue", "cancelled", 1]] as const)(
    "is tried three times, then after 5, 15 and 30 minutes: behind a %s, task %s", async (behind, status, each) => {
    const f = await seed({ behind, run: "stopped", status }), passes = server(f.companyId);
    const seen = await passes(12);
    console.info(`statements a pass (${behind}, ${status}):`, seen.statements.join(" "));
    expect(seen.releases).toEqual([each, each, each, ...none(9)]);
    // After the tries: the two reads of the waiting starts and one comparison.
    expect(seen.statements.slice(3)).toEqual(Array(9).fill(3));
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

  it.each(["the task", "the start itself", "a hint that names it", "a person's message beside it"])(
    "is tried at the very next pass after a change, on a closed task: %s", async change => {
    const f = await seed({ behind: "queue", run: "stopped", status: "done" }), passes = server(f.companyId);
    expect((await passes(6)).releases).toEqual([1, 1, 1, 0, 0, 0]);
    if (change === "the task") await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    if (change === "the start itself") await db.update(agentWakeupRequests).set({ payload: { ...f.wake.payload, note: "changed" } })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    if (change.startsWith("a person")) { const id = randomUUID(); await f.comment(id, true); await f.start(true, id); }
    const [next] = (await passes(1, change === "a hint that names it" ? { requestId: f.wake.id } : {})).releases;
    expect(next).toBeGreaterThan(0);
  }, 60_000);

  /** What a start can wait behind, and the marks its writers renew. */
  async function seedWritten(status: string) {
    const f = await seed({ behind: "hold", run: "stopped", status }), at = new Date(Date.now() - 3_600_000);
    await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId, status: "released",
      provider: "local", cleanupStatus: "success", releasedAt: at, metadata: { runnerTaskLease: true }, createdAt: at, updatedAt: at });
    const [older] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded", runtimeMode: "native", issueId: f.issueId,
      nativeIssueId: f.issueId, responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId }, createdAt: new Date(+at - 60_000), finishedAt: at }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: older!.id, phase: "committed", createdAt: at, updatedAt: at });
    /** The agent goes on with its other work, and everything beside the closed task's own row is written. */
    const around = async (pass: number) => {
      await db.update(agents).set({ status: pass % 2 ? "idle" : "running" }).where(eq(agents.id, f.agentId));
      await db.update(issueRecoveryActions).set({ evidence: { ...f.hold!.evidence, systemRecoveryActiveAt: pass }, updatedAt: new Date() })
        .where(eq(issueRecoveryActions.id, f.hold!.id));
      await db.update(environmentLeases).set({ metadata: { runnerTaskLease: true, pass } }).where(eq(environmentLeases.issueId, f.issueId));
      await db.update(nativeRunFinalizations).set({ failureDetail: { pass } }).where(eq(nativeRunFinalizations.issueId, f.issueId));
      await db.update(heartbeatRuns).set({ updatedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    };
    return { ...f, around };
  }

  it("keeps its pause on a closed task while its agent works on something else and all beside the task changes", async () => {
    const f = await seedWritten("done"), passes = server(f.companyId), tries = [], statements = [];
    for (let pass = 0; pass < 10; pass++) { await f.around(pass); const seen = await passes(1); tries.push(seen.releases[0]! > 0); statements.push(seen.statements[0]); }
    expect(tries).toEqual([true, true, true, ...Array(7).fill(false)]);
    expect(statements.slice(3)).toEqual(Array(7).fill(3));
  }, 60_000);

  it.each([["hold", "todo"], ["hold", "in_progress"], ["hold", "in_review"], ["hold", "blocked"], ["queue", "todo"], ["queue", "blocked"]] as const)(
    "is tried at every pass on an open task: behind a %s, task %s", async (behind, status) => {
    const f = behind === "hold" ? await seedWritten(status) : await seed({ behind, run: "stopped", status }), passes = server(f.companyId);
    // A run this server still works on, and one it doesn't, are the same here.
    adapterExecutionControls.set(f.runId, {} as never);
    const seen = (await passes(6)).releases;
    adapterExecutionControls.delete(f.runId);
    seen.push(...(await passes(6)).releases);
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(new Set(seen).size).toBe(1);
  }, 60_000);

  it.each(["person", "agent"] as const)("starts at the next pass once its hold settles, four minutes into the wait: from a %s", async from => {
    const f = await seed({ behind: "hold", run: from === "person" ? "failed" : "succeeded", from, hold: "active" }), passes = server(f.companyId);
    await passes(3 + 8);
    expect(await f.newRuns()).toEqual([]);
    await f.settleHold();
    await passes(1);
    expect((await f.newRuns()).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
    await passes(3);
    expect(await f.newRuns()).toHaveLength(1);
  }, 60_000);

  it("starts at the next pass once a lease that names only its run is given back", async () => {
    const f = await seed({ behind: "queue", run: "succeeded" }), passes = server(f.companyId), at = new Date(Date.now() - 3_600_000);
    const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: null, heartbeatRunId: f.runId, status: "active",
      provider: "local", createdAt: at, updatedAt: at }).returning();
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(await f.newRuns()).toEqual([]);
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(), updatedAt: new Date() })
      .where(eq(environmentLeases.id, lease!.id));
    await passes(1);
    expect((await f.newRuns()).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
  }, 60_000);

  it("starts at the next pass once the lease of an interrupted preparation runs out by the clock", async () => {
    const f = await seed({ behind: "queue", run: "failed" }), passes = server(f.companyId);
    // Out between the eighth pass and the ninth; nothing is written then.
    await db.update(heartbeatRuns).set({ status: "interrupted", errorCode: "server_shutdown_interrupted", executionStage: "preparing",
      issueId: null, runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } }, resultJson: {},
      controllerBootId: randomUUID(), controllerLeaseExpiresAt: new Date(Date.now() + 8.5 * 31_000) }).where(eq(heartbeatRuns.id, f.runId));
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(await f.newRuns()).toEqual([]);
    await passes(1);
    expect((await f.newRuns()).map(run => run.wakeupRequestId)).toEqual([f.wake.id]);
  }, 60_000);

  it.each(["a person's own request", "an agent's start that carries a person's message", "an agent's start beside a person's request"])(
    "is tried at every pass while a person waits for it, on a closed task: %s", async kind => {
    const own = kind.startsWith("a person"), f = await seed({ behind: "queue", run: "stopped", status: "done", from: own ? "person" : "agent" });
    const passes = server(f.companyId), id = randomUUID();
    if (kind.includes("carries")) {
      await f.comment(id, true);
      await f.rewrite({ context: { wakeCommentIds: [f.wake.payload!.commentId, id] } });
    }
    if (kind.includes("beside")) { await f.comment(id, true); await f.start(true, id); }
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(new Set(seen).size).toBe(1);
  }, 60_000);

  /** Reads the comparison of one pass back with its plan: how many pages it touched. */
  async function pagesOfALook(f: Awaited<ReturnType<typeof seed>>) {
    let look: { query: string; params: unknown[] } | undefined;
    await server(f.companyId)(1, {}, (query, params) => { if (query.includes("concat_ws") && params.includes(f.wake.id)) look = { query, params: [...params] }; });
    const [plan] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${look!.query}`, look!.params as never[]);
    const { Plan } = plan!["QUERY PLAN"][0];
    return Plan["Shared Hit Blocks"] + Plan["Shared Read Blocks"];
  }

  it.each([["done", 300], ["todo", 60]] as const)("reads little for a long saved start, however many comments of people its task has: task %s", async (status, most) => {
    const f = await seed({ behind: "queue", run: "stopped", status });
    await db.insert(issueComments).values(Array.from({ length: 400 }, () => ({ companyId: f.companyId, issueId: f.issueId, body: "Note",
      authorType: "user" as const, authorUserId: f.userId })));
    await db.update(agentWakeupRequests).set({ payload: { ...f.wake.payload, text: Array.from({ length: 800 }, () => randomUUID()).join(" ") } })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    const pages = await pagesOfALook(f);
    console.info(`pages a look (${status}):`, pages);
    // One unpacking of this start is about 10 pages; one for each comment were 2,091 here.
    expect(pages).toBeLessThan(most);
  }, 60_000);

  /** A start on hold only because the process of an ended run may still work, on this machine. */
  async function behindProcess(which: "its last run" | "an earlier run", status?: string) {
    const f = await seed({ behind: "queue", run: which === "its last run" ? "failed" : "succeeded", status });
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
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(await f.started()).toBe(0);
    await f.end();
    await passes(1);
    expect(await f.started()).toBe(1);
  }, 60_000);

  it("starts once, at the next pass of either of two servers, when the process has ended", async () => {
    const f = await behindProcess("an earlier run"), [first, second] = [server(f.companyId), server(f.companyId)];
    await first(5); await second(5);
    expect(await f.started()).toBe(0);
    await f.end();
    await Promise.all([first(1), second(1)]);
    expect(await f.started()).toBe(1);
  }, 60_000);

  it.each(["person", "agent"] as const)("goes on at the next pass once a %s has reopened its closed task", async by => {
    const f = await behindProcess("an earlier run", "done"), passes = server(f.companyId);
    expect((await passes(6)).releases.map(count => count > 0)).toEqual([true, true, true, false, false, false]);
    await issueService(db).update(f.issueId, { status: "todo", ...(by === "person" ? { actorUserId: f.userId } : { actorAgentId: f.agentId }) });
    expect((await passes(1)).releases[0]).toBeGreaterThan(0);
    expect(await f.started()).toBe(0);
    await f.end();
    await passes(1);
    expect(await f.started()).toBe(1);
  }, 60_000);

  // Each of these begins a run although nobody touches the closed task's row, so none may be left to a pause.
  it.each(["an agent's message to take it up again", "a reopening by a comment", "a person's message", "the report of a finished first task",
    "a mention of another agent"])("starts from a closed task at the next pass once the way is clear: %s", async kind => {
    const f = await behindProcess("an earlier run", "done"), passes = server(f.companyId);
    if (kind.includes("again")) await f.rewrite({ context: { resumeIntent: true } });
    if (kind.includes("reopening")) await f.rewrite({ context: { wakeReason: "issue_reopened_via_comment" } });
    if (kind.includes("person")) await db.update(issueComments).set({ authorType: "user", authorAgentId: null, authorUserId: f.userId })
      .where(eq(issueComments.issueId, f.issueId));
    if (kind.includes("mention")) {
      const [other] = await db.insert(agents).values({ companyId: f.companyId, name: "Other", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
      await f.rewrite({ agentId: other!.id, context: { wakeReason: "issue_comment_mentioned" } });
    }
    if (kind.includes("report")) {
      const [child] = await db.insert(issues).values({ companyId: f.companyId, title: "Part", status: "done", parentId: f.issueId,
        assigneeAgentId: f.agentId, responsibleUserId: f.userId }).returning();
      await db.update(issues).set({ originKind: "onboarding_first_task" }).where(eq(issues.id, f.issueId));
      await db.update(agentWakeupRequests).set({ requestedByActorType: "system", reason: "issue_children_completed", payload: { issueId: f.issueId,
        _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_children_completed", completedChildIssueId: child!.id } } })
        .where(eq(agentWakeupRequests.id, f.wake.id));
    }
    const row = () => db.execute(sql`select xmin::text from issues where id = ${f.issueId}`), before = await row();
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect(await f.started()).toBe(0);
    expect(await row()).toEqual(before);
    await f.end();
    await passes(1);
    expect(await f.started()).toBe(1);
  }, 60_000);

  /** Another start than an agent's plain message, saved on the finished task: by whom, and why. */
  const savedAs = (f: Awaited<ReturnType<typeof behindProcess>>, by: "agent" | "system", wakeReason: string) => db.update(agentWakeupRequests).set({
    requestedByActorType: by, requestedByActorId: by === "system" ? "native-status-committer" : f.agentId, reason: "issue_execution_deferred",
    payload: { issueId: f.issueId, ...(by === "agent" ? { commentId: f.wake.payload!.commentId } : {}), _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, wakeReason,
      ...(by === "agent" ? { wakeCommentIds: [f.wake.payload!.commentId], source: "comment.mention" } : {}) } } }).where(eq(agentWakeupRequests.id, f.wake.id));

  it.each([["agent", "issue_comment_mentioned"], ["agent", "issue_assigned"], ["system", "issue_assigned"], ["system", "issue_children_completed"],
    ["system", "issue_blockers_resolved"]] as const)("is closed out at the next pass once the way is clear: from %s, %s", async (by, wakeReason) => {
    const f = await behindProcess("an earlier run", "done"), passes = server(f.companyId);
    await savedAs(f, by, wakeReason);
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    await f.end();
    await passes(1);
    expect((await f.readWake()).status).toBe("cancelled");
  }, 60_000);

  // An older start is saved on the finished task and what it waited for is gone. A person reopens the task, its agent's turn runs,
  // somebody writes, and the turn closes the task without having read it.
  it.each([["an agent that asks to take it up again", "system", "issue_children_completed"], ["a person, while the task's tree is paused", "agent", "issue_comment_mentioned"]] as const)(
    "hears who writes during the turn after a reopening: %s", async (who, by, wakeReason) => {
    const f = await behindProcess("an earlier run", "done"), passes = server(f.companyId), person = who.startsWith("a person");
    await savedAs(f, by, wakeReason);
    await passes(5);
    await f.end();
    await passes(1);
    const [turn] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", runtimeMode: "legacy",
      issueId: f.issueId, responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId }, createdAt: new Date(), startedAt: new Date() }).returning();
    await issueService(db).update(f.issueId, { status: "todo", actorUserId: f.userId });
    await db.update(issues).set({ status: "in_progress", executionRunId: turn!.id, checkoutRunId: turn!.id }).where(eq(issues.id, f.issueId));
    if (person) await db.insert(issueTreeHolds).values({ companyId: f.companyId, rootIssueId: f.issueId, mode: "pause", createdByActorType: "user", createdByUserId: f.userId });
    const [asking] = await db.insert(agents).values({ companyId: f.companyId, name: "Asking", status: "idle", adapterType: "process" }).returning();
    const id = randomUUID(), marks = person ? {} : { resumeIntent: true, followUpRequested: true };
    await db.insert(issueComments).values({ id, companyId: f.companyId, issueId: f.issueId, body: "Please look at this once more",
      ...(person ? { authorType: "user" as const, authorUserId: f.userId } : { authorType: "agent" as const, authorAgentId: asking!.id }) });
    await heartbeatService(db).wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: person ? "user" : "agent", requestedByActorId: person ? f.userId : asking!.id,
      payload: { issueId: f.issueId, commentId: id, mutation: "comment", ...marks },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: id, wakeCommentId: id, source: "issue.comment", wakeReason: "issue_commented", ...marks } });
    const begun = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    await passes(1);
    expect(await begun()).toEqual([]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, turn!.id));
    await db.update(issues).set({ status: "done", completedAt: new Date(), executionRunId: null, checkoutRunId: null }).where(eq(issues.id, f.issueId));
    await passes(3);
    const runs = await begun();
    expect(runs).toHaveLength(1);
    expect(JSON.stringify(runs[0]!.contextSnapshot)).toContain(id);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "todo", completedAt: null });
  }, 60_000);

  // The watchdog's review of a finished task begins only when no start is saved there any more.
  it("is closed out at the next pass once the way is clear where a watchdog waits to review the finished task", async () => {
    const f = await behindProcess("an earlier run", "done"), passes = server(f.companyId);
    await db.insert(issueWatchdogs).values({ companyId: f.companyId, issueId: f.issueId, watchdogAgentId: f.agentId });
    const seen = (await passes(8)).releases;
    expect(seen.every(count => count > 0), seen.join(" ")).toBe(true);
    expect((await f.readWake()).status).toBe("deferred_issue_execution");
    await f.end();
    await passes(1);
    expect((await f.readWake()).status).toBe("cancelled");
    expect(await f.started()).toBe(0);
  }, 60_000);

  it("is remembered by each server for itself, and starts once", async () => {
    const f = await seed({ behind: "queue", run: "stopped", status: "done" });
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
