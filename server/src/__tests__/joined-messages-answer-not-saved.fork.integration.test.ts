// test-budget:allow-standalone-db: fork-only cases for messages that joined a chat turn whose answer is not saved yet; they need two servers' pools on one database.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { activityLog, completionContracts, agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { CHAT_COMPLETION_WAKE_REASON, chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../services/controller-instance-lease.js";
import { recordRunPresentationDecision } from "../services/heartbeat/run-completion.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { registerDeferredReceiptWork } from "../services/heartbeat/deferred-receipt-work.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { ensureSteeredWakeRelease } from "../services/pending-steered-wake-release.js";
import { settleNativeTerminalWake } from "../services/native-runtime/native-run-projection.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";
import { recoveryService } from "../services/recovery/service.js";
import { releaseUncoveredSteeredWakes, restoreHeldOnClosedCards } from "../services/steered-wake-release.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person writes on while the agent works: PEAS and LEEKS join the turn that BEANS opened, ROSES waits. Between the turn's end and the saving of his answer
// another server sweeps the chat's lock and passes over the saved messages. "Not saved yet" is not "not answered". Real PostgreSQL, the real sweep, release and
// proof that a server lives; the test plays the turn's own server (it saves the answer, then releases the chat) and lets each turn that was started end well.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("messages that joined a chat turn whose answer is not saved yet", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>, other: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("answer-not-saved-");
    db = createDb(temporary.connectionString); other = createDb(temporary.connectionString);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); registerControllerInstanceDb(other);
    await db.insert(authUsers).values({ id: "person", name: "Owner", email: "garden@example.test", createdAt: new Date(), updatedAt: new Date() });
  }, 120_000);
  afterAll(async () => { resetControllerInstanceLeaseForTests(); vi.unstubAllEnvs(); for (const pool of [db, other]) await pool?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function turnEnded(status: "succeeded" | "failed" = "succeeded", options: { unread?: boolean | "all"; noWaiter?: boolean; openingUnanswered?: boolean; justNow?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "person", runId = randomUUID(), server = randomUUID(), began = Date.now() - (options.openingUnanswered && !options.justNow ? 760_000 : 300_000), names = new Map<string, string>();
    const at = (seconds: number) => new Date(began + seconds * 1_000);
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: companyId.slice(0, 8) });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", status: "running", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId,
      responsibleUserId: userId, conversationState: "active" }).returning();
    const issueId = issue!.id;
    const say = async (name: string, second: number, wakeStatus?: string) => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: name, createdAt: at(second), updatedAt: at(second) }).returning();
      names.set(message!.id, name); names.set(name, message!.id);
      if (!wakeStatus) return null;
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: wakeStatus, requestedAt: at(second),
        requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `conversation-comment:${message!.id}`, payload: { issueId, commentId: message!.id, _paperclipWakeContext: {
          issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } }).returning();
      return wake!.id;
    };
    /** The messages enter the run's turn and are acknowledged. */
    const joins = async (run: string, wakes: Record<string, string | null>) => {
      const acks: Record<string, unknown> = {};
      for (const [index, [name, queueId]] of Object.entries(wakes).entries()) {
        const id = names.get(name)!;
        acks[id] = { status: "acknowledged", queueId, turnId: "turn-1", acknowledgedAt: at(60 + index).toISOString(), afterEventSeq: 10 };
        if (options.unread && (name === "leeks" || options.unread === "all") && run === runId) continue; // ACK cancelled its wake, but it never entered.
        await db.insert(heartbeatRunEvents).values({ companyId, runId: run, agentId, seq: 11 + index, eventType: "item.started", sourceEventId: `${run}:${11 + index}`,
          payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${id}`, payload: { kind: "userMessage" } } } });
      }
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ queuedSteeringAcknowledgements: acks })}::jsonb` }).where(eq(heartbeatRuns.id, run));
    };
    /** The turn's own server saves its answers (each names the messages it answers) with the decision about them. */
    const saves = async (run: string, ...answers: string[][]) => {
      const receipts: Record<string, unknown> = {};
      for (const [index, answered] of answers.entries()) {
        const sourceEventId = `${run}:${50 + index}`, answerIds = answered.map(name => names.get(name)!);
        await db.insert(heartbeatRunEvents).values({ companyId, runId: run, agentId, seq: 50 + index, eventType: "item.completed", sourceEventId,
          payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:m${index}`, payload: { kind: "agentMessage", channel: "final", answers: answerIds } } } });
        const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: run, body: `About ${answered.join(" and ")}.` }).returning();
        receipts[index] = { commentId: reply!.id, questionCommentIds: answerIds, sourceEventId };
        if (index < answers.length - 1) continue;
        if (index) await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: receipts })}::jsonb` }).where(eq(heartbeatRuns.id, run));
        await recordRunPresentationDecision(db, { companyId, runId: run, issueId, decision: { chosenSource: "final_agent_message", commentAction: "create", commentId: reply!.id, sourceEventId } as never });
      }
      await db.insert(heartbeatRunEvents).values({ companyId, runId: run, agentId, seq: 60, eventType: "run.presentation.resolved", payload: {} });
    };
    const release = (pool: typeof db, run: string, input = {}) => createWakeQueue(pool, { resolveResponsibleUserId: async () => userId, resolveSessionBeforeForWakeup: async () => null,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), wakeAdmissionHelpers: {}, recovery: {} } as never)
      .releaseIssueExecution({ companyId, runId: run, now: new Date(), suppressImmediateRecovery: true, ...input });

    await say("beans", -30);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status, runtimeMode: "native", nativeIssueId: issueId, createdAt: at(0), startedAt: at(0), finishedAt: at(120), contextSnapshot: {
      issueId, taskId: issueId, wakeCommentId: names.get("beans"), wakeCommentIds: [names.get("beans")], conversationSessionGeneration: issue!.conversationSessionGeneration } });
    await db.insert(controllerInstances).values({ bootId: server, processSpace: "the turn's own server", pid: 1, leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", controllerBootId: server, controllerHostHash: "the turn's own server", controllerPid: 1,
      controllerProcessStartedAt: at(-60) });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await joins(runId, { peas: await say("peas", 30, "cancelled"), leeks: await say("leeks", 40, "cancelled") });
    // The opening has an answer of its own from before; these cases are about the messages that joined.
    if (!options.openingUnanswered) await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: "Beans go north.", createdAt: at(20) });
    if (!options.noWaiter) await say("roses", 110, "deferred_issue_execution");
    const deps = createHeartbeatQueueTestDependencies(other);
    deps.getAgent.mockResolvedValue(agent!);
    deps.instanceSettings.getExperimental.mockResolvedValue({ enableAgentChat: true } as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.isRunAdmissionClosed = () => true; // Hold provider dispatch, not admission or recovery.
    deps.releaseIssueExecutionAndPromote.mockImplementation((source, input) => release(other, source.id, input));
    const queue = createHeartbeatQueue(other, deps);
    return { companyId, agentId, issueId, runId, names, say, joins, savesIn: saves, release, saves: (...answers: string[][]) => saves(runId, ...answers), ownEnd: () => release(db, runId),
      pass: () => queue.resumeDeferredExecutionReceipts({ companyId, onError: err => { throw err; } }),
      queue,
      async send() {
        await say("garlic", 200);
        const commentId = names.get("garlic")!;
        return queue.enqueueWakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: userId, idempotencyKey: `conversation-comment:${commentId}`, payload: { issueId, commentId } });
      },
      async result() {
        const [row] = await other.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        return row!.resultJson!;
      },
      async leeks() {
        const [wake] = await other.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${names.get("leeks")}`)));
        return wake!;
      },
      serverDies: () => db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, server)),
      async otherServerPasses() {
        await recoveryService(other, { enqueueWakeup: vi.fn(), liveRunExecutions: new Set<string>() }).sweepStaleIssueLocks({ companyId, issueId });
        await release(other, runId, { resumeStrandedQueue: true });
      },
      /** Each started turn begins and ends well, until none is left: the messages that were done, in order. */
      async done() {
        const order: string[] = [];
        for (;;) {
          const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued"))).orderBy(asc(heartbeatRuns.createdAt)).limit(1);
          if (!run) return order;
          // One turn can begin with several messages.
          const begun = (run.contextSnapshot?.wakeCommentIds as string[]).map(id => names.get(id)!);
          order.push(...begun);
          await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date(), nativeIssueId: issueId, runtimeMode: "native", contextSnapshot: {
            ...run.contextSnapshot, conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, run.id));
          await saves(run.id, begun);
          await release(db, run.id);
        }
      } };
  }

  it.each([["one answer", [["peas", "leeks"]]], ["an answer each", [["peas"], ["leeks"]]]])("are done once, however late it is saved: %s", async (_shape, answers) => {
    const turn = await turnEnded();
    await turn.otherServerPasses();
    expect(await turn.done(), "nothing starts beside the end of the turn").toEqual([]);
    await turn.otherServerPasses(); await turn.saves(...answers); await turn.ownEnd();
    expect(await turn.done()).toEqual(["roses"]);
  }, 60_000);

  it("come back once when he left one out, and not when another turn has answered it since", async () => {
    const turn = await turnEnded();
    await turn.otherServerPasses(); await turn.saves(["peas"]); await turn.ownEnd();
    expect(await turn.done()).toEqual(["leeks", "roses"]);

    const paused = await turnEnded(), { companyId, agentId, issueId } = paused, later = randomUUID();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await paused.saves(["peas"]); await paused.ownEnd();
    await db.insert(heartbeatRuns).values({ id: later, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId, conversationSessionGeneration: 0 } });
    await paused.joins(later, { leeks: null }); await paused.savesIn(later, ["leeks"]);
    await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId));
    await paused.release(db, later);
    expect(await paused.done()).toEqual(["roses"]);
  }, 60_000);

  it.each(["the answer could not be saved", "the server died before it saved the answer", "the turn fell"])("are heard once when %s", async why => {
    const turn = await turnEnded(why === "the turn fell" ? "failed" : "succeeded");
    await turn.otherServerPasses();
    if (why.includes("died")) { await turn.serverDies(); await turn.otherServerPasses(); } else await turn.ownEnd();
    expect(await turn.done()).toEqual(["peas", "leeks", "roses"]);
  }, 60_000);

  it("fault: a locked unread wake keeps its place even after local retries run out", async () => {
    const turn = await turnEnded("succeeded", { unread: true });
    await turn.otherServerPasses(); await turn.saves(["peas"]);
    const wake = await turn.leeks();
    const owner = createDb(temporary.connectionString, { maxConnections: 1 });
    try {
      await owner.execute(sql`set lock_timeout = '50ms'`);
      await other.transaction(async tx => {
        await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)).for("update");
        await turn.release(owner, turn.runId);
        expect(await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, turn.companyId)), "roses must wait").toHaveLength(1);
        expect((await turn.result()).steeredWakeReleasePending).toBe(true);
      });
    } finally { await owner.$client.end(); }
    expect((await turn.leeks()).status).toBe("cancelled");
    await turn.pass(); await turn.pass();
    expect(await turn.done()).toEqual(["leeks", "roses"]);
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
  }, 60_000);

  it("restarts the whole release on deadlock and lock timeout, succeeding on the fourth try", async () => {
    const turn = await turnEnded();
    await turn.saves(["peas"]);
    // A sequence survives rollback. Fail three writes in PostgreSQL, with no race against a timer.
    await db.execute(sql`create sequence release_attempt`);
    await db.execute(sql`create function busy_wake() returns trigger language plpgsql as $$
      declare attempt bigint := nextval('release_attempt'); begin
        if attempt = 1 then raise deadlock_detected; end if;
        if attempt < 4 then raise lock_not_available; end if;
        return new; end $$`);
    await db.execute(sql`create trigger busy_wake before update on agent_wakeup_requests for each row
      when (old.status = 'cancelled' and new.status = 'deferred_issue_execution') execute function busy_wake()`);
    try {
      await turn.ownEnd();
      expect(Number((await db.execute(sql`select last_value from release_attempt`))[0]!.last_value)).toBe(4);
    } finally { await db.execute(sql`drop trigger busy_wake on agent_wakeup_requests`); }
    expect(await turn.done()).toEqual(["leeks", "roses"]);
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
  }, 60_000);

  it("gap: sending again during the save cannot start even the earlier waiter when the owner never releases", async () => {
    const turn = await turnEnded("succeeded", { unread: true });
    await turn.otherServerPasses();
    await turn.send();
    expect(await turn.done(), "no fresh admission or recursive promotion").toEqual([]);
    expect((await turn.result()).steeredWakeReleasePending).toBe(true);
    await turn.saves(["peas"]); // No ownEnd, and no second call naming the original run.
    await turn.pass();
    expect(await turn.done()).toEqual(["leeks", "roses", "garlic"]);
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
  }, 60_000);

  it("recovers on worker restart when the owner dies before any pass and there is no deferred wake", async () => {
    const turn = await turnEnded("succeeded", { unread: true, noWaiter: true });
    await db.transaction(async tx => {
      const [ended] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, turn.runId)).for("update");
      await settleNativeTerminalWake(tx as unknown as typeof db, ended!);
    });
    await turn.serverDies();
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: other, canRun: () => true, canReconcile: () => true, onError: err => { errors.push(err); } });
    try {
      const worker = registerDeferredReceiptWork(other, coordinator, {
        schedulingSuppressed: async () => false, settleTaskChat: async () => {}, createNativeBatch: () => async () => {},
        resume: scope => turn.queue.resumeDeferredExecutionReceipts(scope),
      }, () => true);
      await worker.ready;
      await vi.waitFor(async () => expect((await turn.leeks()).status).not.toBe("cancelled"), { timeout: 5_000 });
    } finally { await coordinator.stop(); }
    expect(errors).toEqual([]);
    expect(await turn.done()).toEqual(["peas", "leeks"]);
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
  }, 60_000);

  it("clears a skipped release after the answer arrives without giving either wake back", async () => {
    const turn = await turnEnded();
    await turn.otherServerPasses(); await turn.saves(["peas", "leeks"]);
    expect((await turn.result()).steeredWakeReleasePending).toBe(true);
    await turn.pass();
    expect(await turn.done()).toEqual(["roses"]);
    expect((await turn.leeks()).status).toBe("cancelled");
    const result = await turn.result();
    expect(result).not.toHaveProperty("steeredWakeReleasePending");
    expect(result).not.toHaveProperty("steeredWakeReleases");
    expect(result).toHaveProperty("presentationDecision");
  }, 60_000);

  it.each([false, true])("an older server ignored the note and finished a newer turn (answered meanwhile: %s)", async answered => {
    const turn = await turnEnded("succeeded", { unread: true }), { companyId, agentId, issueId } = turn;
    await turn.otherServerPasses(); await turn.saves(["peas"]);
    // Old writer: no mark or new release code. Its newer terminal row hides the original from latest-run recovery.
    const [later] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId, conversationSessionGeneration: 0 } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: later!.id, phase: "committed" });
    if (answered) { await turn.joins(later!.id, { leeks: null }); await turn.savesIn(later!.id, ["leeks"]); }
    await turn.release(other, later!.id);
    expect(await turn.done(), "another run's drain cannot pass the mark").toEqual([]);
    await turn.pass();
    expect(await turn.done()).toEqual(answered ? ["roses"] : ["leeks", "roses"]);
    if (answered) expect((await turn.leeks()).status).toBe("cancelled");
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
  }, 60_000);

  it("the turn's own end starts what waits although the worker writes the note again in between", async () => {
    const turn = await turnEnded();
    await turn.saves(["peas", "leeks"]);
    let own!: ReturnType<typeof turn.ownEnd>;
    await other.transaction(async tx => {
      // The handback goes past this lock and clears the note. Only the drain behind it has to wait.
      await tx.select().from(issues).where(eq(issues.id, turn.issueId)).for("key share");
      own = turn.ownEnd();
      await vi.waitFor(async () => expect(Number((await other.execute(sql`select count(*) as n from pg_locks where not granted`))[0]!.n)).toBe(1), { timeout: 5_000 });
      expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
      // The worker had picked the turn up while the note was still there.
      await ensureSteeredWakeRelease(other, turn);
    });
    await own;
    expect((await turn.result()).steeredWakeReleasePending).toBe(true);
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, turn.companyId), eq(heartbeatRuns.status, "queued"))), "roses must not depend on the worker").toHaveLength(1);
    await turn.pass();
    expect(await turn.done(), "once").toEqual(["roses"]);
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
  }, 60_000);

  const queued = (companyId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
  /** A task he handed off from this chat is finished: its report is due here. */
  async function taskFinished({ companyId, agentId, issueId }: { companyId: string; agentId: string; issueId: string }) {
    const taskId = randomUUID(), id = randomUUID();
    await db.insert(issues).values({ id: taskId, companyId, title: "Order seeds", status: "done", assigneeAgentId: agentId });
    await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
    await db.insert(chatCompletionDeliveries).values({ id, companyId, taskId, statusVersion: 1 });
    return id;
  }

  it("a finished task's report waits for the note instead of being refused until its tries are used up", async () => {
    const turn = await turnEnded("succeeded", { noWaiter: true });
    await turn.saves(["peas", "leeks"]);
    await ensureSteeredWakeRelease(db, turn);
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, turn.issueId));
    const id = await taskFinished(turn);
    const reports = chatCompletionDeliveryService(other, { wakeup: (agentId, options) => turn.queue.enqueueWakeup(agentId, options) });
    for (let due = 0; due < 6; due++) {
      await db.update(chatCompletionDeliveries).set({ nextAttemptAt: sql`now() - interval '1 second'` }).where(eq(chatCompletionDeliveries.id, id));
      await reports.deliver(id);
    }
    expect((await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, id)))[0]).toMatchObject({ status: "pending", attempts: 0 });
    expect(await queued(turn.companyId), "nothing passes the note").toEqual([]);
    await turn.ownEnd();
    await turn.pass(); await turn.pass();
    const started = await queued(turn.companyId);
    expect(started, "once").toHaveLength(1);
    expect(started[0]!.contextSnapshot).toMatchObject({ wakeReason: CHAT_COMPLETION_WAKE_REASON, chatCompletionDeliveryIds: [id] });
  }, 60_000);

  it("a report behind an earlier turn's note starts without the next message", async () => {
    const turn = await turnEnded("succeeded", { noWaiter: true }), { companyId, agentId, issueId } = turn;
    await turn.saves(["peas", "leeks"]);
    const [later] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId, conversationSessionGeneration: 0 } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: later!.id, phase: "committed" });
    await db.update(issues).set({ executionRunId: later!.id }).where(eq(issues.id, issueId));
    await ensureSteeredWakeRelease(db, turn);
    const report = { chatCompletionDeliveryIds: [await taskFinished(turn)], conversationSessionGeneration: 0 };
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution",
      requestedByActorType: "system", requestedByActorId: "chat_completion_delivery", idempotencyKey: `chat-completion:${report.chatCompletionDeliveryIds[0]}:0`,
      payload: { issueId, ...report, _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: CHAT_COMPLETION_WAKE_REASON, ...report } } });
    await turn.release(db, later!.id);
    expect(await queued(companyId), "the earlier turn's note still stands").toEqual([]);
    await turn.pass(); await turn.pass();
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
    expect((await queued(companyId)).map(run => run.contextSnapshot)).toMatchObject([report]);
  }, 60_000);

  it("an old note stops holding admission but is still checked and cleared", async () => {
    const turn = await turnEnded("succeeded", { noWaiter: true });
    await turn.otherServerPasses(); await turn.saves(["peas", "leeks"]);
    await db.update(heartbeatRuns).set({ finishedAt: sql`now() - interval '16 minutes'`,
      resultJson: sql`${heartbeatRuns.resultJson} || '{"steeredWakeReleasePending":true}'::jsonb` }).where(eq(heartbeatRuns.id, turn.runId));
    await turn.send();
    expect(await turn.done()).toEqual(["garlic"]);
    expect((await turn.result()).steeredWakeReleasePending).toBe(true);
    await turn.pass();
    expect(await turn.result()).not.toHaveProperty("steeredWakeReleasePending");
    expect(await turn.done()).toEqual([]);
  }, 60_000);

  it.each([
    ["one answer for all: only what waits is started", "joint", ["roses"]],
    ["an answer only for those that joined: the opening is asked again", "steers", ["beans", "roses"]],
    ["the person changed the opening since: it is asked again", "edited", ["beans", "roses"]],
    ["no answer at all: everything is asked again", "none", ["beans", "peas", "leeks", "roses"]],
    ["no answer at all, and one he wrote right after the opening still waits", "early waiter", ["beans", "peas", "leeks", "mint", "roses"]],
    ["an answer only for the opening: the others take their own place, behind one he wrote before them", "opening", ["mint", "peas", "leeks", "roses"]],
    ["the person discards the opening: the others take their own place, too", "discarded", ["mint", "peas", "leeks", "roses"]],
    ["no answer at all, and the agent never read what joined: everything is asked again", "unread", ["beans", "peas", "leeks", "roses"]],
  ])("the opening was given back as well, and the answer was saved late: %s", async (_name, kind, expected) => {
    const turn = await turnEnded("succeeded", { openingUnanswered: true, ...(kind === "unread" ? { unread: "all" } : {}) });
    const { runId, companyId, agentId, issueId, names } = turn;
    if (["early waiter", "opening", "discarded"].includes(kind)) await turn.say("mint", 10, "deferred_issue_execution");
    // Pi took the opening, then the two that joined; each of them asked for one answer with the opening.
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 1, eventType: "turn.started", sourceEventId: runId + ":1", payload: { prpEvent: { turnId: "turn-1" } } },
      { companyId, runId, agentId, seq: 2, eventType: "item.started", sourceEventId: runId + ":2",
        payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:input:opening", payload: { kind: "userMessage" } } } },
    ]);
    if (kind !== "steers") for (const joined of ["peas", "leeks"]) await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
      array['queuedSteeringAcknowledgements', ${names.get(joined)}::text, 'combinedOpeningId'], to_jsonb(${names.get("beans")}::text))` })
      .where(eq(heartbeatRuns.id, runId));
    // The owner is still alive but late. Pause prevents a new run between recovery and the save.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await turn.otherServerPasses();
    const released = Object.keys((await turn.result()).steeredWakeReleases as object).map(id => names.get(id)).sort();
    expect(released).toEqual(["beans", "leeks", "peas"]);
    expect(await turn.done()).toEqual([]);
    if (kind === "steers" || kind === "joint" || kind === "edited") await turn.saves(["peas", "leeks"]);
    if (kind === "opening") await turn.saves(["beans"]);
    if (kind === "discarded") await db.delete(issueComments).where(eq(issueComments.id, names.get("beans")!));
    if (kind === "edited") await db.insert(activityLog).values({ companyId, actorType: "user", actorId: "person", entityType: "issue", entityId: issueId,
      action: "issue.queued_comment_edited", details: { commentId: names.get("beans")! } });
    await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId));
    await turn.ownEnd(); await turn.pass();
    expect(await turn.done(), "each once, and none before one he wrote earlier").toEqual(expected);
  }, 60_000);

  // BEANS and PEAS opened the turn together, nothing joined it, and it asked about PEAS. The person puts the question away.
  it.each([
    ["while it works; one answer for both", "before the end", "saves", ["roses"]],
    ["before that answer is saved; one answer for both", "before the save", "saves", ["roses"]],
    ["while it works, and the server dies before it saves", "before the end", "dies", ["beans", "peas", "roses"]],
  ])("two that opened a turn together, and its question is put away %s", async (_name, when, end, expected) => {
    const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true }), { runId, companyId, agentId, issueId, names } = turn, pair = ["beans", "peas"].map(name => names.get(name)!);
    await db.delete(issueComments).where(eq(issueComments.id, names.get("leeks")!));
    await db.update(heartbeatRuns).set({ resultJson: {}, contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ wakeCommentId: pair[1], wakeCommentIds: pair })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: runId, createdByAgentId: agentId, sourceCommentId: pair[1], idempotencyKey: "bed",
      kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "bed", prompt: "Which bed?", selectionMode: "single", options: [{ id: "north", label: "North" }] }] } }).returning();
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", sourceEventId: runId + ":1", payload: { prpEvent: { turnId: "turn-1" } } });
    const putAway = () => db.transaction(async tx => {
      await tx.update(issueThreadInteractions).set({ dismissedAt: new Date() }).where(eq(issueThreadInteractions.id, card!.id));
      await restoreHeldOnClosedCards(tx as unknown as typeof db, { companyId, cardId: card!.id });
    });
    if (when === "before the end") await putAway();
    await turn.otherServerPasses(); await turn.pass();
    if (when === "before the save") { await putAway(); await turn.otherServerPasses(); await turn.pass(); }
    expect(await turn.result(), "not saved yet is not unanswered").not.toHaveProperty("steeredWakeReleases");
    if (end === "dies") { await turn.serverDies(); await turn.otherServerPasses(); await turn.pass(); }
    else { await turn.saves(["beans", "peas"]); await turn.ownEnd(); await turn.pass(); }
    expect(await turn.done()).toEqual(expected);
  }, 60_000);

  it.each([["that asked nothing wakes nobody", false, 0], ["and that asked wakes a pass", true, 1]])("the end of a turn that two messages opened %s", async (_what, asked, passes) => {
    const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true, noWaiter: true }), { runId, companyId, agentId, issueId, names } = turn, pair = ["beans", "peas"].map(name => names.get(name)!);
    await db.update(heartbeatRuns).set({ resultJson: {}, contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ wakeCommentId: pair[1], wakeCommentIds: pair })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", sourceEventId: runId + ":1", payload: { prpEvent: { turnId: "turn-1" } } });
    if (asked) await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: runId, createdByAgentId: agentId, sourceCommentId: pair[1], idempotencyKey: "bed", kind: "ask_user_questions",
      status: "pending", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [] } });
    let woken = 0;
    const stopListening = subscribeDeliveryWork(db, DELIVERY_QUEUES.deferredExecutionReceipts, () => { woken++; });
    try {
      await db.transaction(async tx => {
        const [ended] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update");
        await settleNativeTerminalWake(tx as unknown as typeof db, ended!);
      });
    } finally { stopListening(); }
    expect(woken).toBe(passes);
  }, 60_000);

  async function openedTogether() {
    const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true });
    const { runId, companyId, agentId, issueId, names } = turn;
    await db.delete(issueComments).where(eq(issueComments.id, names.get("leeks")!));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    // Put the earlier message second in the JSONB hold. Its place must win even when it joins an existing request.
    const pair = [names.get("beans")!, names.get("peas")!].sort().reverse();
    for (const [index, name] of ["beans", "peas"].entries()) {
      const id = pair[index]!;
      names.set(name, id); names.set(id, name);
      await db.update(issueComments).set({ body: name, createdAt: new Date(Date.now() - (index ? 270_000 : 330_000)) })
        .where(eq(issueComments.id, id));
    }
    await turn.say("mint", 10, "deferred_issue_execution");
    await db.update(heartbeatRuns).set({ resultJson: {}, contextSnapshot: {
      issueId, taskId: issueId, wakeCommentId: pair[1], wakeCommentIds: pair, conversationSessionGeneration: 0,
    } }).where(eq(heartbeatRuns.id, runId));

    async function ask(id: string, kind: string, how: "withdraw" | "dismiss", when: "before" | "after") {
      const [card] = await db.insert(issueThreadInteractions).values({
        companyId, issueId, sourceRunId: id, createdByAgentId: agentId, sourceCommentId: pair[1], idempotencyKey: id,
        kind, status: "pending", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [] },
      }).returning();
      const receipt = { operationId: "request_human_input", callId: "ask-bed", result: { interaction: { id: card!.id } } };
      await db.update(heartbeatRuns).set({ status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        startedAt: new Date(), finishedAt: new Date(),
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ semanticToolReceipts: { [id]: receipt } })}::jsonb`,
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"conversationSessionGeneration":0}'::jsonb`,
      }).where(eq(heartbeatRuns.id, id));
      await db.insert(heartbeatRunEvents).values([
        { companyId, runId: id, agentId, seq: 1, eventType: "turn.started", sourceEventId: id + ":1", payload: { prpEvent: { turnId: "turn-1" } } },
        { companyId, runId: id, agentId, seq: 2, eventType: "item.started", sourceEventId: id + ":2",
          payload: { prpEvent: { turnId: "turn-1", itemId: "ask-bed", payload: { kind: "dynamicToolCall" } } } },
      ]);
      const close = () => db.transaction(async tx => {
        await tx.update(issueThreadInteractions).set(how === "withdraw"
          ? { status: "withdrawn", resolvedByAgentId: agentId, resolvedByRunId: id, resolvedAt: new Date() }
          : { dismissedAt: new Date(), dismissedByUserId: "person" }).where(eq(issueThreadInteractions.id, card!.id));
        await restoreHeldOnClosedCards(tx, { companyId, cardId: card!.id });
      });
      if (when === "before") await close();
      await releaseUncoveredSteeredWakes(db, { companyId, runId: id });
      if (when === "after") {
        const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
        expect(Object.keys(ended!.resultJson?.cardHolds ?? {}).sort()).toEqual([...pair].sort());
        await close();
      }
      expect(await db.transaction(tx => restoreHeldOnClosedCards(tx, { companyId, cardId: card!.id }))).toEqual([]);
      await turn.release(db, id);
      await turn.pass(); await turn.pass();
    }
    async function nextOpening() {
      const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
      expect(next?.contextSnapshot?.wakeCommentIds).toEqual(pair);
      return next!;
    }
    return { ...turn, pair, ask, nextOpening };
  }

  for (const when of ["before", "after"] as const) {
    for (const how of ["withdraw", "dismiss"] as const) {
      it.each(["ask_user_questions", "request_confirmation", "request_checkbox_confirmation"])(
        `%s: ${how} ${when} the hold returns both openings once, ahead of later text`, async kind => {
          const turn = await openedTogether();
          await turn.ask(turn.runId, kind, how, when);
          expect(await turn.done()).toEqual(["beans", "peas", "mint", "roses"]);
        }, 60_000);
    }

    for (const again of ["before", "after"] as const) {
      it(`withdraw ${when} the hold, then ${again} the next hold: no third attempt without the person`, async () => {
        const turn = await openedTogether();
        await turn.ask(turn.runId, "ask_user_questions", "withdraw", when);
        const next = await turn.nextOpening();
        await turn.ask(next.id, "ask_user_questions", "withdraw", again);
        expect(await turn.done()).toEqual(["mint", "roses"]);
      }, 60_000);
    }
    it(`a fresh opening merged after a withdrawal still comes back when withdrawn ${when} the hold`, async () => {
      const turn = await openedTogether();
      await turn.ask(turn.runId, "ask_user_questions", "withdraw", "after");
      const next = await turn.nextOpening();
      await turn.say("garlic", 60);
      const fresh = turn.names.get("garlic")!;
      await db.update(heartbeatRuns).set({ contextSnapshot: {
        ...next.contextSnapshot, wakeCommentId: fresh, wakeCommentIds: [...turn.pair, fresh],
      } }).where(eq(heartbeatRuns.id, next.id));
      turn.pair.push(fresh);
      await turn.ask(next.id, "request_confirmation", "withdraw", when);
      expect(await turn.done()).toEqual(["beans", "peas", "garlic", "mint", "roses"]);
    }, 60_000);
    it(`a person dismissing the second card ${when} the hold can still bring the pair back`, async () => {
      const turn = await openedTogether();
      await turn.ask(turn.runId, "request_confirmation", "withdraw", "after");
      const next = await turn.nextOpening();
      await turn.ask(next.id, "ask_user_questions", "dismiss", when);
      expect(await turn.done()).toEqual(["beans", "peas", "mint", "roses"]);
    }, 60_000);
  }

  for (const timing of ["early", "late", "accepted then late", "late with Stop"]) {
    it("the carried opening at cancellation, start through the event port: " + timing, async () => {
      const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true, noWaiter: true });
      const { runId, companyId, agentId, issueId, names } = turn;
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      const sessionId = randomUUID(), sourceInstanceId = randomUUID(), contractId = randomUUID(), contractSha = randomUUID();
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
        schemaVersion: "paperclip.completion-contract.v1", policyVersion: "real-plane-v1", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { revision: "real-plane-v1", objective: "Real plane", criteria: [{ id: "objective", requirement: "Complete" }] },
        canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test" });
      await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, resultJson: {}, nativeSessionId: sessionId,
        runnerInstanceId: sourceInstanceId, completionContractId: contractId, completionContractSha256: contractSha,
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", interactionId: randomUUID(),
        interactionStatus: "answered", carriedQuestionCommentIds: [names.get("beans")!], conversationSessionGeneration: 0 }
      }).where(eq(heartbeatRuns.id, runId));
      const identity = { companyId, agentId, issueId, runId, sessionId };
      const port = new PaperclipControlPlanePort(other, { ...identity, completionContractId: contractId,
        completionContractSha256: contractSha, sourceInstanceId, controlPlaneSourceInstanceId: randomUUID() });
      await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
      let sourceSeq = 0;
      const send = async (eventType: "turn.accepted" | "turn.started") => {
        sourceSeq++;
        const receipt = await port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId,
          runId, normalizedSessionId: sessionId, turnId: "turn-1", eventType, payload: {turnId: "turn-1"},
          sourceSeq, sourceEventId: sourceInstanceId + ":" + sourceSeq, priority: 0, emittedAt: new Date().toISOString() });
        expect(receipt.disposition).toBe("committed");
      };
      if (timing === "early") await send("turn.started");
      if (timing === "accepted then late") await send("turn.accepted");
      await db.transaction(async tx => {
        const [ended] = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(),
          ...(timing === "late with Stop" ? { resultJson: { personStop: {requestedAt: new Date().toISOString()} } } : {}) })
          .where(eq(heartbeatRuns.id, runId)).returning();
        await settleNativeTerminalWake(tx as unknown as typeof db, ended!);
      });
      await turn.ownEnd();
      if (timing !== "early") await send("turn.started");
      const marked = Boolean((await turn.result()).steeredWakeReleasePending);
      await turn.pass(); await turn.pass();
      expect(await turn.done(), "pending at recovery = " + marked).toEqual(timing === "late with Stop" ? [] : ["beans"]);
    }, 60_000);
  }

  // BEANS waits on a question, and its answer's turn is stopped, paused or refused. Until that turn has begun, the answer's own request still has BEANS.
  it.each([["before it began", false, []], ["after it began", true, ["beans"]]])("what a card's answer carries into a turn that is cancelled %s", async (_when, began, expected) => {
    const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true }), { runId, companyId, agentId, issueId, names } = turn;
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    await db.update(heartbeatRuns).set({ status: "cancelled", resultJson: {}, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", interactionId: randomUUID(),
      interactionStatus: "answered", carriedQuestionCommentIds: [names.get("beans")!], conversationSessionGeneration: 0 }, ...(began ? {} : { startedAt: null }) }).where(eq(heartbeatRuns.id, runId));
    if (began) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", sourceEventId: runId + ":1", payload: { prpEvent: { turnId: "turn-1" } } });
    await ensureSteeredWakeRelease(db, { companyId, runId });
    expect(Boolean((await turn.result()).steeredWakeReleasePending), "a note only for what it can owe").toBe(began);
    expect((await releaseUncoveredSteeredWakes(db, { companyId, runId })).map(id => names.get(id))).toEqual(expected);
  }, 60_000);

  it("don't start when they were given back too early and he has answered them since, unless the person changed one", async () => {
    const turn = await turnEnded();
    expect(await releaseUncoveredSteeredWakes(other, turn)).toHaveLength(2);
    await turn.saves(["peas", "leeks"]);
    await db.insert(activityLog).values({ companyId: turn.companyId, actorType: "user", actorId: "person", action: "issue.queued_comment_edited", entityType: "issue", entityId: turn.issueId,
      details: { commentId: turn.names.get("leeks") } });
    await turn.ownEnd();
    expect(await turn.done()).toEqual(["leeks", "roses"]);
  }, 60_000);
});
