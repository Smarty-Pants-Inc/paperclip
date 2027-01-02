// test-budget:allow-standalone-db: fork-only cases for messages that joined a chat turn whose answer is not saved yet; they need two servers' pools on one database.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { activityLog, completionContracts, agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, companyMemberships, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { issueRoutes } from "../routes/issues.js";
import { CHAT_COMPLETION_WAKE_REASON, chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../services/controller-instance-lease.js";
import { recordRunPresentationDecision } from "../services/heartbeat/run-completion.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { registerDeferredReceiptWork } from "../services/heartbeat/deferred-receipt-work.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { ensureSteeredWakeRelease } from "../services/pending-steered-wake-release.js";
import { settleNativeTerminalWake } from "../services/native-runtime/native-run-projection.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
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

  async function turnEnded(status: "succeeded" | "failed" = "succeeded", options: { unread?: boolean | "all"; noWaiter?: boolean; openingUnanswered?: boolean; justNow?: boolean; openingSorts?: "first" | "last" } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "person", runId = randomUUID(), server = randomUUID(), began = Date.now() - (options.openingUnanswered && !options.justNow ? 760_000 : 300_000), names = new Map<string, string>();
    const at = (seconds: number) => new Date(began + seconds * 1_000);
    // What a turn holds is kept as a JSON object, in the order of these random ids. It must not decide anything.
    const [low, high] = [randomUUID(), randomUUID()].sort(), ids: Record<string, string | undefined> = options.openingSorts === "first" ? { beans: low, peas: high } : options.openingSorts ? { beans: high, peas: low } : {};
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: companyId.slice(0, 8) });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", status: "running", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId,
      responsibleUserId: userId, conversationState: "active" }).returning();
    const issueId = issue!.id;
    const say = async (name: string, second: number, wakeStatus?: string) => {
      const [message] = await db.insert(issueComments).values({ id: ids[name], companyId, issueId, authorType: "user", authorUserId: userId, body: name, createdAt: at(second), updatedAt: at(second) }).returning();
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
      /** Each started turn begins and ends well, until none is left. `hears`: the messages a turn begins with, in order. */
      async turns() {
        const turns: { hears: string[]; decision?: unknown; carries: string[] }[] = [];
        for (;;) {
          const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued"))).orderBy(asc(heartbeatRuns.createdAt)).limit(1);
          if (!run) return turns;
          // One turn can begin with several messages.
          const named = (ids: unknown) => ((ids ?? []) as string[]).map(id => names.get(id)!), context = run.contextSnapshot, begun = named(context?.wakeCommentIds);
          turns.push({ hears: begun, decision: context?.interactionId && context.interactionStatus, carries: named(context?.carriedQuestionCommentIds) });
          await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date(), nativeIssueId: issueId, runtimeMode: "native", contextSnapshot: {
            ...run.contextSnapshot, conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, run.id));
          await saves(run.id, begun);
          await release(db, run.id);
        }
      },
      async done() { return (await this.turns()).flatMap(turn => turn.hears); } };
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

  // He writes on just as the turn ends: PEAS and LEEKS are acknowledged, but never go in. So its reply is about what opened it, and that isn't asked again.
  it.each([["his message", "the result's summary"], ["his message", "a final"], ["the answer to a question", "the result's summary"], ["the answer to a question", "a final"]])(
    "a turn that %s opened replies with %s, and what joined it never went in: only that comes back", async (opened, reply) => {
      const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true, unread: "all" }), { companyId, agentId, issueId, runId, names } = turn;
      if (opened !== "his message") await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", interactionId: randomUUID(),
        interactionStatus: "answered", carriedQuestionCommentIds: [names.get("beans")!], conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, runId));
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", sourceEventId: runId + ":1", payload: { prpEvent: { turnId: "turn-1" } } });
      if (reply === "a final") await turn.saves([]);
      else {
        const [saved] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: "Beans go north." }).returning();
        await recordRunPresentationDecision(db, { companyId, runId, issueId, decision: { chosenSource: "semantic_result_summary", commentAction: "create", commentId: saved!.id, sourceEventId: null } as never });
      }
      await turn.ownEnd(); await turn.pass();
      expect(await turn.done()).toEqual(["peas", "leeks", "roses"]);
    }, 60_000);

  it("the recovery of a broken turn names its message as carried, too, but no card's answer did: the chat doesn't wait for it, and it isn't asked again", async () => {
    const turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true }), { companyId, agentId, issueId, runId, names } = turn, beans = names.get("beans")!;
    await db.delete(issueComments).where(and(eq(issueComments.issueId, issueId), sql`${issueComments.body} in ('peas', 'leeks')`));
    await db.update(heartbeatRuns).set({ resultJson: {}, contextSnapshot: { issueId, taskId: issueId, wakeCommentId: beans, wakeCommentIds: [beans], carriedQuestionCommentIds: [beans],
      conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started", sourceEventId: runId + ":1", payload: { prpEvent: { turnId: "turn-1" } } });
    await turn.otherServerPasses(); await turn.pass();
    expect(await turn.done()).toEqual(["roses"]);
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

  const question = "ask_user_questions", yesOrNo = "request_confirmation", choice = "request_checkbox_confirmation";
  type Kind = typeof question | typeof yesOrNo | typeof choice;
  type Close = "dismiss" | "skip" | "cancel" | "respond" | "accept" | "reject" | "withdraw" | "the person withdraws" | "a newer card" | "he writes on" | "the plan changes" | "the other agent is deleted";
  const payloads = { [question]: { version: 1, questions: [{ id: "bed", prompt: "Which bed?", selectionMode: "single", options: [{ id: "north", label: "North" }, { id: "south", label: "South" }] }] },
    [yesOrNo]: { version: 1, prompt: "Dig now?" }, [choice]: { version: 1, prompt: "Which beds?", options: [{ id: "north", label: "North" }, { id: "south", label: "South" }] } };

  /** BEANS and PEAS are in one turn, which still works: both opened it, or PEAS joined it. MINT (written between them) and ROSES wait. The turn puts up a
   * card and ends without a word. Cards are made and closed by the real routes and services, never by their row: that row once had a state no server writes. */
  async function oneTurn(shape: "both opened it" | "one joined it" = "both opened it") {
    const both = shape === "both opened it", turn = await turnEnded("succeeded", { openingUnanswered: true, justNow: true, openingSorts: both ? "last" : "first" });
    const { runId, companyId, agentId, issueId, names } = turn, pair = ["beans", "peas"].map(name => names.get(name)!), issue = { id: issueId, companyId, status: "in_progress" };
    const leeks = names.get("leeks")!, cards = issueThreadInteractionService(db);
    await db.delete(issueComments).where(eq(issueComments.id, leeks));
    await db.delete(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), both ? undefined : eq(heartbeatRunEvents.seq, 12)));
    await db.insert(companyMemberships).values({ companyId, principalId: "person", principalType: "user", status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: "person" }).where(eq(companies.id, companyId));
    // His one place is taken, so that no request starts a provider here.
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    await turn.say("mint", 10, "deferred_issue_execution");
    await db.update(heartbeatRuns).set({ status: "queued", finishedAt: null, resultJson: both ? {} : sql`${heartbeatRuns.resultJson} #- array['queuedSteeringAcknowledgements', ${leeks}::text]`,
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: pair[both ? 1 : 0], wakeCommentIds: both ? pair : [pair[0]], conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, runId));

    const web = (actor: object) => {
      const app = express();
      app.use(express.json(), (req, _res, next) => { Object.assign(req, { actor: { companyIds: [companyId], companyId, ...actor } }); next(); });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(`${tmpdir()}/${companyId}`))), errorHandler);
      return request(app);
    };
    const person = () => web({ type: "board", userId: "person", source: "session", isInstanceAdmin: true }), path = `/api/issues/${issueId}`;
    const begin = async (id: string) => {
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), nativeIssueId: issueId, runtimeMode: "native",
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"conversationSessionGeneration":0}'::jsonb` }).where(eq(heartbeatRuns.id, id));
      await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, issueId));
      await db.insert(heartbeatRunEvents).values({ companyId, runId: id, agentId, seq: 1, eventType: "turn.started", sourceEventId: id + ":1", payload: { prpEvent: { turnId: "turn-1" } } });
    };
    const end = async (id: string) => {
      await db.transaction(async tx => {
        const [ended] = await tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id)).returning();
        await settleNativeTerminalWake(tx as unknown as typeof db, ended!);
      });
      await turn.release(db, id);
      await turn.pass(); await turn.pass();
    };
    let asked = 0, revisionId: string | undefined;
    const writePlan = async (body: string) => {
      const saved = await person().put(`${path}/documents/plan`).send({ title: "Plan", format: "markdown", body, baseRevisionId: revisionId ?? null });
      expect(saved.status, JSON.stringify(saved.body)).toBeLessThan(300);
      return { type: "issue_document", issueId, key: "plan", revisionId: revisionId = saved.body.latestRevisionId as string };
    };
    const ask = async (id: string, kind: Kind, input: { policy?: string; payload?: object; addresseeAgentId?: string } = {}) => {
      const key = `bed-${++asked}`, callId = `ask-${key}`;
      const card = await cards.create(issue, { kind, idempotencyKey: key, sourceRunId: id, title: "Beds", continuationPolicy: input.policy ?? "wake_assignee", addresseeAgentId: input.addresseeAgentId,
        sourceCommentId: kind === question ? pair[1] : null, payload: { ...payloads[kind], ...input.payload } } as never, { agentId, runId: id });
      // The receipt and the event that the agent's card tool leaves on its run.
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('semanticToolReceipts', coalesce(${heartbeatRuns.resultJson}->'semanticToolReceipts', '{}'::jsonb)
        || ${JSON.stringify({ [key]: { operationId: "request_human_input", callId, result: { interaction: { id: card.id } } } })}::jsonb)` }).where(eq(heartbeatRuns.id, id));
      await db.insert(heartbeatRunEvents).values({ companyId, runId: id, agentId, seq: 20 + asked, eventType: "item.started", sourceEventId: `${id}:${20 + asked}`,
        payload: { prpEvent: { turnId: "turn-1", itemId: callId, payload: { kind: "dynamicToolCall" } } } });
      return { id: card.id, kind };
    };
    /** `by`: the turn that works just then, for what the agent does. */
    const close = async (card: { id: string; kind: Kind }, how: Close, by: string) => {
      const press = (button: string, body: object = {}) => person().post(`${path}/interactions/${card.id}/${button}`).send(body).expect(200);
      if (how === "withdraw") await web({ type: "agent", agentId, runId: by, source: "agent_jwt" }).post(`${path}/interactions/${card.id}/withdraw`).send({}).expect(200);
      else if (how === "the person withdraws") await press("withdraw");
      else if (how === "a newer card") await ask(by, card.kind);
      else if (how === "he writes on") {
        const { body } = await person().post(`${path}/comments`).send({ body: "garlic", clientRequestId: randomUUID() }).expect(201);
        names.set(body.id, "garlic"); names.set("garlic", body.id);
      } else if (how === "the plan changes") await writePlan("South first.");
      else if (how === "the other agent is deleted") await cards.cancelPendingForDeletedAddressee(companyId, (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id)))[0]!.addresseeAgentId!);
      else await press(how, how === "respond" ? { answers: [{ questionId: "bed", optionIds: ["north"] }] } : how === "reject" ? { reason: "Not yet." } : how === "accept" && card.kind === choice ? { selectedOptionIds: ["north"] } : {});
      if (!card.id) return;
      const [closed] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id));
      expect(closed!.status !== "pending" || closed!.dismissedAt !== null, "the card is closed").toBe(true);
      expect(await db.transaction(tx => restoreHeldOnClosedCards(tx, { companyId, cardId: card.id })), "once").toEqual([]);
    };
    const waiting = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued"))).orderBy(asc(heartbeatRuns.createdAt)))[0];
    /** The next turn begins; it must be the one with these messages. */
    const next = async (...hears: string[]) => {
      const run = await waiting();
      expect((run?.contextSnapshot?.wakeCommentIds as string[] | undefined)?.map(id => names.get(id)), "the next turn").toEqual(hears);
      await begin(run!.id);
      return run!.id;
    };
    const holds = async (id: string) => Object.keys((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!.resultJson?.cardHolds ?? {}).map(held => names.get(held)).sort();
    /** What is left, each turn in one word: its messages, the decision it brings, and what that carries. */
    const rest = async () => (await turn.turns()).map(({ hears, decision, carries }) => [hears.join("+"), decision && `<${decision}>`, carries.length && `with ${carries.join("+")}`].filter(Boolean).join(" "));
    await begin(runId);
    /** This turn answers everything it began with. */
    const answered = async (id: string) => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
      await turn.savesIn(id, (run!.contextSnapshot?.wakeCommentIds as string[]).map(message => names.get(message)!));
      await turn.release(db, id); await turn.pass();
    };
    return { ...turn, begin, waiting, pair, person, path, end, ask, close, next, holds, rest, answered, writePlan };
  }

  // Every way a card can close, before its turn ends and while the next one (MINT's) works. The two come back once, together, at BEANS' place: never behind ROSES.
  const before = ["beans+peas", "mint", "roses"], during = ["beans+peas", "roses"];
  const closes: [Kind, Close, { policy?: string; before?: string[]; during?: string[]; joined?: { before?: string[]; during?: string[] } }?][] = [
    [question, "dismiss"], [question, "skip"], [question, "withdraw"], [question, "the other agent is deleted"],
    // The agent hears of it in a turn of its own if nothing of his came back just then. Otherwise his messages bring it.
    [question, "cancel", { before: ["<cancelled>", ...before], during: ["beans+peas <cancelled>", "roses"] }],
    [question, "the person withdraws", { before: ["<cancelled>", ...before], during: ["beans+peas <cancelled>", "roses"] }],
    // An answer has a request of its own, which keeps its place. They go with it, or right behind it. The question was about PEAS: the answer's turn has those.
    [question, "respond", { before: ["mint", "roses", "peas <answered>", "beans"], during: ["roses", "<answered> with beans"],
      joined: { before: ["<answered>", "beans", "mint", "roses"], during: ["<answered> with beans", "roses"] } }],
    [yesOrNo, "dismiss"], [yesOrNo, "skip"], [yesOrNo, "withdraw"], [yesOrNo, "the other agent is deleted"], [yesOrNo, "the plan changes"],
    [yesOrNo, "the person withdraws", { before: ["<cancelled>", ...before], during: ["beans+peas <cancelled>", "roses"] }],
    [yesOrNo, "accept", { before: ["<accepted>", ...before], during: ["<accepted>", ...during] }],
    [yesOrNo, "reject", { before: ["<rejected>", ...before], during: ["<rejected>", ...during] }],
    [yesOrNo, "reject", { policy: "wake_assignee_on_accept" }],
    // The turn's own newer card holds them. That of the next turn is about something else.
    [yesOrNo, "a newer card", { before: ["mint", "roses"] }],
    [yesOrNo, "he writes on", { before: [...before, "garlic"], during: [...during, "garlic"] }],
    [choice, "dismiss"], [choice, "skip"], [choice, "withdraw"],
    [choice, "accept", { before: ["<accepted>", ...before], during: ["<accepted>", ...during] }],
  ];
  for (const shape of ["both opened it", "one joined it"] as const) for (const [kind, how, { policy, joined, ...own } = {}] of closes) for (const when of ["before", "during"] as const)
    it(`the card of a turn with two messages (${shape}) is closed ${when === "before" ? "before its end" : "during the next turn"}: ${kind}, ${how}${policy ? ", " + policy : ""}`, async () => {
      const turn = await oneTurn(shape), { runId, companyId } = turn;
      const other = how === "the other agent is deleted" ? (await db.insert(agents).values({ companyId, name: "Neighbour", status: "idle", adapterType: "process" }).returning())[0]!.id : undefined;
      const card = await turn.ask(runId, kind, { policy, addresseeAgentId: other, payload: how === "he writes on" ? { supersedeOnUserComment: true }
        : how === "the plan changes" ? { target: await turn.writePlan("North first.") } : undefined });
      if (when === "before") await turn.close(card, how, runId);
      await turn.end(runId);
      if (when === "during") {
        expect(await turn.holds(runId), "the card holds both while it waits").toEqual(["beans", "peas"]);
        const mint = await turn.next("mint");
        await turn.close(card, how, mint);
        await turn.answered(mint);
      }
      expect(await turn.rest()).toEqual((shape === "one joined it" ? joined : undefined)?.[when] ?? own[when] ?? { before, during }[when]);
    }, 60_000);

  it("he answers while the turn works and writes on: what the answer doesn't settle comes right behind it, not behind his later text", async () => {
    const turn = await oneTurn(), card = await turn.ask(turn.runId, question);
    await turn.close(card, "respond", turn.runId);
    await turn.close({ id: "", kind: question }, "he writes on", turn.runId);
    await turn.end(turn.runId);
    expect(await turn.rest()).toEqual(["mint", "roses", "peas <answered>", "beans", "garlic"]);
  }, 60_000);

  // His answer is saved, but its request isn't made yet when the turn ends without a word. Nothing he wrote starts before it.
  const north = { answers: [{ questionId: "bed", optionIds: ["north"] }] };
  const delivers = (wakeup?: (...args: Parameters<ReturnType<typeof heartbeatService>["wakeup"]>) => Promise<unknown>, now?: () => Date) => {
    const heartbeat = heartbeatService(other);
    return questionResponseDeliveryService(other, { now, heartbeat: { ...heartbeat, ...(wakeup && { wakeup: wakeup as typeof heartbeat.wakeup }) } });
  };
  for (const shape of ["both opened it", "one joined it"] as const) {
    it(`he answers, and the turn ends before the answer is on its way (${shape}): the answer takes them along`, async () => {
      const turn = await oneTurn(shape), { companyId, issueId, runId } = turn, card = await turn.ask(runId, question);
      // The real route, stopped between the saved answer and its delivery.
      await db.execute(sql.raw(`create or replace function hold_answer_log() returns trigger language plpgsql as $$ begin
        if new.company_id = '${companyId}' and new.action = 'issue.thread_interaction_answered' then perform pg_advisory_xact_lock(41811); end if; return new; end $$;
        create or replace trigger hold_answer_log before insert on activity_log for each row execute function hold_answer_log()`));
      let pressed!: Promise<number>;
      await other.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(41811)`);
        pressed = turn.person().post(`${turn.path}/interactions/${card.id}/respond`).send(north).then(response => response.status);
        await expect.poll(async () => (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id)))[0]!.status, { timeout: 10_000 }).toBe("answered");
        await turn.end(runId);
        expect(await turn.holds(runId), "the question holds what its answer doesn't settle").toEqual(["beans"]);
      });
      expect(await pressed).toBe(200);
      await db.execute(sql.raw("drop trigger hold_answer_log on activity_log"));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      await turn.pass();
      expect(await turn.rest()).toEqual(["mint", "roses", "<answered> with beans"]);
    }, 60_000);

    it(`the turn ends while the answer's request is being made (${shape}): what that can't carry any more comes right behind it`, async () => {
      const turn = await oneTurn(shape), { companyId, issueId, runId } = turn, card = await turn.ask(runId, question), heartbeat = heartbeatService(other);
      await issueThreadInteractionService(other).answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id, north, { userId: "person" });
      await delivers(async (...args) => { await turn.end(runId); return heartbeat.wakeup(...args); }).deliver(card.id);
      await turn.pass();
      expect(await turn.rest()).toEqual(["mint", "roses", "<answered>", "beans"]);
    }, 60_000);

    it(`the answer can't be delivered (${shape}): what it wouldn't have settled comes back at its place`, async () => {
      const turn = await oneTurn(shape), { companyId, issueId, runId } = turn, card = await turn.ask(runId, question);
      await issueThreadInteractionService(other).answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id, north, { userId: "person" });
      await turn.end(runId);
      const delivery = delivers(async () => { throw new Error("no wake"); });
      await expect.poll(async () => (await delivery.deliver(card.id))?.status, { timeout: 10_000 }).toBe("failed");
      await turn.answered(await turn.next("mint"));
      expect(await turn.rest()).toEqual(["beans", "roses"]);
    }, 60_000);

    // A worker hangs in its last try, another one gives the answer up after the lease, and the first one sends it all the same.
    for (const ends of ["before he answered", "before the last try", "while it hangs", "after the answer was given up"] as const)
      it(`an answer that was given up is sent after all, and the turn ended ${ends} (${shape}): nothing is heard twice`, async () => {
        const turn = await oneTurn(shape), { companyId, issueId, runId } = turn, card = await turn.ask(runId, question), heartbeat = heartbeatService(other);
        if (ends === "before he answered") await turn.end(runId);
        await issueThreadInteractionService(other).answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id, north, { userId: "person" });
        const refuses = async () => { throw new Error("no wake"); }, heard: string[] = [];
        for (let tries = 0; tries < 4; tries++) await delivers(refuses).deliver(card.id);
        if (ends === "before the last try") await turn.end(runId);
        await delivers(async (...args) => {
          if (ends === "while it hangs") await turn.end(runId);
          await delivers(refuses, () => new Date(Date.now() + 120_000)).sweepPending();
          expect(await db.execute(sql`select status from issue_question_response_deliveries where interaction_id = ${card.id}`)).toEqual([{ status: "failed" }]);
          if (ends === "after the answer was given up") await turn.end(runId);
          await turn.pass();
          for (let waits = await turn.waiting(); waits; waits = await turn.waiting()) { await turn.begin(waits.id); heard.push(...messages(waits)); await turn.answered(waits.id); }
          return heartbeat.wakeup(...args);
        }).deliver(card.id);
        await turn.pass();
        function messages(run: { contextSnapshot: Record<string, unknown> | null }) { return ((run.contextSnapshot?.wakeCommentIds ?? [run.contextSnapshot?.wakeCommentId]) as string[]).map(id => turn.names.get(id)!); }
        expect(heard.filter(name => name === "beans"), "BEANS comes back once").toEqual(["beans"]);
        // With one that joined, HQ has always given PEAS back if the card held it before he answered.
        if (shape === "both opened it" || ends !== "before he answered") expect(heard, "the answer settles PEAS").not.toContain("peas");
        // The late answer can still name BEANS as read, which shows it to nobody again.
        const left = (await turn.turns()).filter(one => one.decision);
        expect([left.length, left.flatMap(one => one.hears).filter(name => name !== "peas")]).toEqual([1, []]);
      }, 60_000);

    if (shape === "one joined it") for (const ends of ["before", "after"] as const) it(`a question about the first message, whose answer can't be delivered, and the turn ends ${ends} that: with one that joined, it still comes back`, async () => {
      const turn = await oneTurn(shape), { companyId, issueId, runId } = turn, card = await turn.ask(runId, question);
      await db.update(issueThreadInteractions).set({ sourceCommentId: turn.names.get("beans")! }).where(eq(issueThreadInteractions.id, card.id));
      await issueThreadInteractionService(other).answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id, north, { userId: "person" });
      if (ends === "before") await turn.end(runId);
      const delivery = delivers(async () => { throw new Error("no wake"); });
      await expect.poll(async () => (await delivery.deliver(card.id))?.status, { timeout: 10_000 }).toBe("failed");
      if (ends === "after") await turn.end(runId);
      await turn.pass();
      expect((await turn.rest()).filter(one => one.includes("beans"))).toEqual(["beans+peas"]);
    }, 60_000);

    it(`the system closes the card at the very moment the turn ends, and the agent takes back the next (${shape}): one return`, async () => {
      const turn = await oneTurn(shape), { companyId, runId } = turn, [neighbour] = await db.insert(agents).values({ companyId, name: "Neighbour", status: "idle", adapterType: "process" }).returning();
      const card = await turn.ask(runId, yesOrNo, { addresseeAgentId: neighbour!.id });
      await db.execute(sql.raw(`create or replace function hold_close() returns trigger language plpgsql as $$ begin
        if new.id = '${card.id}' then perform pg_advisory_xact_lock(41812); end if; return new; end $$;
        create or replace trigger hold_close after update on issue_thread_interactions for each row execute function hold_close()`));
      const waits = async () => (await db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length;
      // The turn is recorded as ended. Its release then waits for the card that is just being closed.
      await db.transaction(async tx => {
        const [ended] = await tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning();
        await settleNativeTerminalWake(tx as unknown as typeof db, ended!);
      });
      let closes!: Promise<unknown>, ends!: Promise<unknown>;
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(41812)`);
        closes = issueThreadInteractionService(other).cancelPendingForDeletedAddressee(companyId, neighbour!.id);
        await expect.poll(waits, { timeout: 10_000 }).toBe(1);
        ends = turn.release(db, runId);
        await expect.poll(waits, { timeout: 10_000 }).toBeGreaterThan(1);
      });
      await Promise.all([closes, ends]);
      await db.execute(sql.raw("drop trigger hold_close on issue_thread_interactions"));
      await turn.pass(); await turn.pass();
      await asksInVain(turn, await turn.next("beans", "peas"), "withdraw", undefined, yesOrNo);
      expect(await turn.rest()).toEqual(["mint", "roses"]);
    }, 60_000);
  }

  for (const shape of ["both opened it", "one joined it"] as const) {
    it(`the answer's first request was refused, and the turn ends before the next try (${shape}): the answer takes them along`, async () => {
      const turn = await oneTurn(shape), { agentId, runId } = turn, card = await turn.ask(runId, question);
      const startsOnDemand = (wakeOnDemand: boolean) => db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
      await startsOnDemand(false);
      await turn.close(card, "respond", runId);
      expect(await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `question-response:${card.id}`))).toEqual([{ status: "skipped" }]);
      await startsOnDemand(true);
      await turn.end(runId);
      expect(await turn.holds(runId), "the question holds what its answer doesn't settle").toEqual(["beans"]);
      await delivers().deliver(card.id);
      await turn.pass();
      expect(await turn.rest()).toEqual(["mint", "roses", "<answered> with beans"]);
    }, 60_000);

    it(`he answers a question about the last that joined, while the turn works (${shape}): all the others come right behind the answer`, async () => {
      const turn = await oneTurn(shape), { runId, names } = turn, acks = ((await turn.result()).queuedSteeringAcknowledgements ?? {}) as Record<string, { queueId: string }>;
      await db.delete(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.seq, 11))); // PEAS' entry, written again with GARLIC's.
      await turn.joins(runId, { ...Object.fromEntries(Object.entries(acks).map(([id, ack]) => [names.get(id)!, ack.queueId])), garlic: await turn.say("garlic", 50, "cancelled") });
      const card = await turn.ask(runId, question);
      await db.update(issueThreadInteractions).set({ sourceCommentId: names.get("garlic")! }).where(eq(issueThreadInteractions.id, card.id));
      await turn.close(card, "respond", runId);
      await turn.end(runId);
      const turns = await turn.rest();
      expect(turns[turns.indexOf("<answered>") + 1]).toBe("beans+peas");
      expect(turns.filter(one => one !== "<answered>" && one !== "beans+peas")).toEqual(["mint", "roses"]);
    }, 60_000);
  }

  for (const when of ["before the turn's end", "after it", "while the card still held them"]) it(`two opened the turn, and its reply answers only a third that joined, saved ${when}: both come back`, async () => {
    const turn = await oneTurn(), { companyId, runId } = turn, held = when.startsWith("while");
    await turn.joins(runId, { garlic: await turn.say("garlic", 50, "cancelled") });
    const card = await turn.ask(runId, yesOrNo);
    if (!held) await turn.close(card, "withdraw", runId);
    if (when === "after it") {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await releaseUncoveredSteeredWakes(db, { companyId, runId });
    }
    await turn.saves(["garlic"]);
    await turn.end(runId);
    if (held) {
      const mint = await turn.next("mint");
      await turn.close(card, "withdraw", mint);
      await turn.answered(mint);
    }
    expect(await turn.rest()).toEqual(held ? during : before);
  }, 60_000);

  type Turn = Awaited<ReturnType<typeof oneTurn>>;
  /** A turn puts up a card and ends without a word. The card is closed before that end, or while the turn of `meanwhile` works. */
  async function asksInVain(turn: Turn, id: string, how: Close, meanwhile?: string, kind: Kind = question) {
    const card = await turn.ask(id, kind);
    if (!meanwhile) await turn.close(card, how, id);
    await turn.end(id);
    if (!meanwhile) return;
    const other = await turn.next(meanwhile);
    await turn.close(card, how, other);
    await turn.answered(other);
  }

  // The brake: the agent takes its card back again and again. No person does anything, so the two come back once.
  for (const shape of ["both opened it", "one joined it"] as const) for (const first of [undefined, "mint"]) for (const again of [false, true])
    it(`the agent takes back its card twice (${shape}), ${first ? "during the next turn" : "before the end"}, then ${again ? "during the next turn" : "before the end"}: one return`, async () => {
      const turn = await oneTurn(shape), waits = ["mint", "roses"].filter(name => name !== first);
      await asksInVain(turn, turn.runId, "withdraw", first);
      await asksInVain(turn, await turn.next("beans", "peas"), "withdraw", again ? waits.shift() : undefined);
      expect(await turn.rest()).toEqual(waits);
    }, 60_000);

  it("the agent puts a newer card in the place of each one: one return", async () => {
    const turn = await oneTurn();
    await asksInVain(turn, turn.runId, "a newer card", "mint", yesOrNo);
    await asksInVain(turn, await turn.next("beans", "peas"), "a newer card", "roses", yesOrNo);
    expect(await turn.rest()).toEqual([]);
  }, 60_000);

  it("the system closes the first card and the agent takes back the next: one return", async () => {
    const turn = await oneTurn(), [other] = await db.insert(agents).values({ companyId: turn.companyId, name: "Neighbour", status: "idle", adapterType: "process" }).returning();
    await turn.close(await turn.ask(turn.runId, yesOrNo, { addresseeAgentId: other!.id }), "the other agent is deleted", turn.runId);
    await turn.end(turn.runId);
    await asksInVain(turn, await turn.next("beans", "peas"), "withdraw");
    expect(await turn.rest()).toEqual(["mint", "roses"]);
  }, 60_000);

  // What he does after the return counts: then they come back once more, and no oftener.
  const acts: Record<string, (turn: Turn) => Promise<unknown>> = {
    "rewrites one while it waits": async ({ person, path, names }) => {
      const { body: queue } = await person().get(`${path}/queued-comments`).expect(200);
      await person().patch(`${path}/queued-comments/${names.get("beans")}`).send({ queueId: queue.queueId, revision: queue.revision, body: "beans, the tall ones" }).expect(200);
    },
    "writes another": turn => turn.close({ id: "", kind: question }, "he writes on", ""),
  };
  for (const [what, act] of Object.entries(acts)) for (const again of [undefined, "mint"])
    it(`the agent takes back its card, the person ${what}, and it takes back the next one ${again ? "during the next turn" : "before the end"}: one more return`, async () => {
      const turn = await oneTurn();
      await asksInVain(turn, turn.runId, "withdraw");
      await act(turn);
      await asksInVain(turn, await turn.next("beans", "peas"), "withdraw", again);
      await asksInVain(turn, await turn.next("beans", "peas"), "withdraw");
      expect(await turn.rest()).toEqual([...(again ? [] : ["mint"]), "roses", ...(what === "writes another" ? ["garlic"] : [])]);
    }, 60_000);

  for (const meanwhile of [undefined, "mint"]) it(`the person puts away the card after one that the agent took back ${meanwhile ? "during the next turn" : "before the end"}: they come back, and the brake starts anew`, async () => {
    const turn = await oneTurn();
    await asksInVain(turn, turn.runId, "withdraw");
    await asksInVain(turn, await turn.next("beans", "peas"), "skip", meanwhile);
    await asksInVain(turn, await turn.next("beans", "peas"), "withdraw");
    await asksInVain(turn, await turn.next("beans", "peas"), "withdraw");
    expect(await turn.rest()).toEqual(meanwhile ? ["roses"] : ["mint", "roses"]);
  }, 60_000);

  for (const meanwhile of [undefined, "mint"]) it(`a message that went with the returned ones has its own first return, when the card is taken back ${meanwhile ? "during the next turn" : "before the end"}`, async () => {
    const turn = await oneTurn();
    await asksInVain(turn, turn.runId, "withdraw");
    const id = await turn.next("beans", "peas");
    await turn.say("garlic", 60);
    const fresh = turn.names.get("garlic")!;
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ wakeCommentId: fresh, wakeCommentIds: [...turn.pair, fresh] })}::jsonb` }).where(eq(heartbeatRuns.id, id));
    await asksInVain(turn, id, "withdraw", meanwhile, yesOrNo);
    expect(await turn.rest()).toEqual(["beans+peas+garlic", ...(meanwhile ? [] : ["mint"]), "roses"]);
  }, 60_000);

  it("a chat can't be closed as a task can: the card goes on holding both", async () => {
    const turn = await oneTurn(), card = await turn.ask(turn.runId, question);
    await turn.end(turn.runId);
    for (const status of ["done", "cancelled"]) await turn.person().patch(turn.path).send({ status }).expect(422);
    const mint = await turn.next("mint");
    await turn.close(card, "skip", mint);
    await turn.answered(mint);
    expect(await turn.rest()).toEqual(["beans+peas", "roses"]);
  }, 60_000);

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
