// Fork: real chat requests, PostgreSQL, dispatch, runs, queue reads and replies. Only the native provider is scripted.
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { and, eq, inArray } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companyMemberships,
  createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions, provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { errorHandler } from "../middleware/index.js";
import { reconsiderQueuedCommentSteering, registerBoardQueuedCommentSteering } from "../modules/wake-queue/index.js";
import { registerLocalRuntimeApiServer } from "../runtime-api.js";
import { configureAgentLifecycle, startAgentLifecycle } from "../services/agent-lifecycle.js";
import { emergencyResumeCompany, emergencyStopCompany } from "../services/company-emergency-stop.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { issueService } from "../services/issues.js";
import { ensureSteeredWakeRelease, steeredReleaseHoldsChat } from "../services/pending-steered-wake-release.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../services/controller-instance-lease.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../services/cross-process-work.js";
import { notifyDeferredExecutionWork } from "../services/deferred-execution-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import * as runs from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { registerNativeCommandTopics } from "../services/native-runtime/native-command-delivery.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { handBackRefusedWaiterMessages } from "../services/native-runtime/refused-waiter-handback.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

type Backend = NonNullable<runs.HeartbeatServiceOptions["nativeSessionBackendFactory"]>;
type Turn = { run: string; pid: number; opening: string; inbox: { id: string; text: string }[] };
type Finish = "answer" | "fail" | "cancel" | "first-only" | "two answers" | "unread" | "message, then report" | "message, then two reports";
const shared = crossProcessWorkEnabled();
const service = runs.heartbeatService;

function provider(db: Db, play: (turn: Turn, ending: () => void, cancelled: Promise<void>) => Promise<Finish>): Backend {
  return execution => {
    let identity: NativeRunIdentity, sourceInstanceId = "", active: string | null = null;
    let started = Promise.withResolvers<string>(), stop = Promise.withResolvers<void>(), inbox: Turn["inbox"] = [];
    let windingDown = false;
    const capabilities = { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity, capabilities: async () => ({ ...capabilities, steering: !windingDown }), attachRun: async input => { identity = input.identity; },
      startTurn: async input => {
        windingDown = false; active = randomUUID(); inbox = []; stop = Promise.withResolvers<void>(); started.resolve(input.message.text);
        return { turnId: active };
      },
      steer: async input => { inbox.push({ id: input.correlationId!, text: input.message.text }); },
      cancel: () => { stop.resolve(); return { cleanup: Promise.resolve() }; },
      async *events() {
        const opening = await started.promise, turnId = active!, run = identity.runId;
        started = Promise.withResolvers<string>();
        let seq = 0;
        const event = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, itemId?: string) => ({
          schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId, sourceEventId: `${sourceInstanceId}:${run}:${++seq}`,
          sourceSeq: seq, runId: run, normalizedSessionId: identity.sessionId, turnId, schemaVersion: 1, priority: 0,
          emittedAt: new Date().toISOString(), eventType, ...(itemId ? { itemId } : {}), payload: itemId ? { ...payload,
            item: { id: itemId, type: payload.kind, status: eventType === "item.started" ? "in_progress" : "completed" } } : payload,
        }) as PrpEvent;
        function* input(id: string) {
          for (const phase of ["item.started", "item.completed"] as const)
            yield event(phase, { kind: "userMessage", content: [] }, `${turnId}:input:${id}`);
        }
        yield event("turn.started", {});
        yield* input("opening");
        const finish = await play({ run, pid: process.pid, opening, inbox }, () => { windingDown = true; active = null; }, stop.promise);
        active = null;
        // The provider can acknowledge delivery just as it closes, without reading the new input.
        if (finish !== "unread") for (const message of inbox) yield* input(message.id);
        if (finish === "fail") { yield event("turn.failed", { status: "failed", error: { message: "Report failed" } }); return; }
        if (finish !== "cancel") {
          const [row] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run));
          const answers = [row?.context?.wakeCommentId, ...inbox.map(m => m.id)].filter(Boolean);
          // The joined message is answered first, and the finished task is reported after it, with its link.
          if (finish === "message, then report") {
            yield event("item.completed", { kind: "agentMessage", channel: "final", providerPhase: "final_answer",
              text: "The planter is 30 cm wide.", answers: inbox.map(m => m.id) }, `${turnId}:final:b0`);
            yield event("item.completed", { kind: "agentMessage", channel: "final", providerPhase: "final_answer",
              text: "Counted: [GRD-7](/GRD/issues/GRD-7).", answers: [] }, `${turnId}:final:b1`);
            yield event("turn.completed", { status: "completed" });
            return;
          }
          // Two finished tasks: the joined message is answered first, then each task is reported in a text of its own.
          if (finish === "message, then two reports") {
            yield event("item.completed", { kind: "agentMessage", channel: "final", providerPhase: "final_answer",
              text: "The planter is 30 cm wide.", answers: inbox.map(m => m.id) }, `${turnId}:final:b0`);
            for (const [index, task] of ["GRD-17", "GRD-19"].entries()) yield event("item.completed", { kind: "agentMessage",
              channel: "final", providerPhase: "final_answer", text: `Counted: [${task}](/GRD/issues/${task}).`, answers: [] },
              `${turnId}:final:b${index + 1}`);
            yield event("turn.completed", { status: "completed" });
            return;
          }
          // What opened the reply first, naming no message, then the messages that joined it.
          if (finish === "two answers") yield event("item.completed", { kind: "agentMessage", channel: "final", providerPhase: "final_answer",
            text: "The watering is on time.", answers: [] }, `${turnId}:final:b0`);
          yield event("item.completed", { kind: "agentMessage", channel: "final", providerPhase: "final_answer",
            text: finish === "first-only" ? "The planter is 30 cm wide." : `Garden reply ${turnId}.`,
            answers: finish === "unread" ? [] : finish === "first-only" ? answers.slice(0, 1) : answers }, `${turnId}:final:b1`);
        }
        yield event("turn.completed", { status: "completed" });
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: identity.sessionId, identity, providerSessionId: `provider-${identity.sessionId}`,
        cursor: null, activeTurnId: active, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { stop.resolve(); },
    };
    return {
      descriptor: async () => {
        const [row] = await db.select({ source: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
        sourceInstanceId = row!.source!;
        return { kind: "mock", name: "garden", version: "1", capabilities, runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    } as NativeSessionBackend;
  };
}

async function serve(db: Db, url: string, backend: Backend) {
  const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: shared, canRun: () => true, onError: error => console.error(error) });
  const forget = shared ? registerNativeCommandTopics(db) : null, stopWork = shared ? await startCrossProcessWork(db, url) : null;
  const steering = shared ? registerBoardQueuedCommentSteering(db, coordinator) : null;
  await steering?.ready;
  if (shared) { registerControllerInstanceDb(db); registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined }); }
  const starts = shared ? createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true }) : null;
  registerRunStartHandover(starts);
  await starts?.ready; await starts?.begin();
  const heartbeat = service(db, { nativeSessionBackendFactory: backend });
  const receipts = heartbeat.registerDeferredReceiptWork(coordinator, () => true), dispatch = heartbeat.registerRunDispatchWork(coordinator, () => true);
  await receipts.ready; await dispatch.ready;
  let retired = false;
  async function retire() {
    if (retired) return;
    retired = true;
    await dispatch.stop(); await starts?.stop();
  }
  return { heartbeat, retire, async close() {
    await heartbeat.drainActiveRunExecutions();
    await retire(); await receipts.stop(); registerRunStartHandover(null); await steering?.stop(); await stopWork?.(); forget?.();
    await coordinator.stop(); resetControllerInstanceLeaseForTests(); await closeIdleWarmNativeSessionsForRestart();
  } };
}

// Start the report on a separate controller. Retire its run dispatcher before releasing the report;
// only the replacement can take the next run. No messages or wakeups are transferred over IPC.
if (process.argv[2] === "--report-server") {
  const [{ url, delivery }] = await once(process, "message");
  const db = createDb(url, { maxConnections: 12 }), api = createServer();
  registerLocalRuntimeApiServer(api); api.listen(0, "127.0.0.1"); await once(api, "listening");
  const finished = Promise.withResolvers<void>();
  const owner = await serve(db, url, provider(db, async turn => {
    process.send!(turn);
    const [finish] = await once(process, "message");
    await owner.retire();
    finished.resolve();
    return finish;
  }));
  await chatCompletionDeliveryService(db, owner.heartbeat).deliver(delivery);
  await finished.promise;
  await owner.close(); await db.$client.end();
  await new Promise<void>(resolve => api.close(() => resolve()));
  process.disconnect();
  process.exit(0);
} else {
  const { afterEach, beforeEach, describe, expect, it, vi } = await import("vitest");
  const { nativeRestartFixture, waitForCondition } = await import("./helpers/native-restart.js");
  const { issueRoutes } = await import("../routes/issues.js");
  const { agentRoutes } = await import("../routes/agents.js");
  const userId = "garden-owner";
  const words = ["Planters", "Rainfall", "Sunlight", "Mulching", "Seedlings", "Irrigation"];
  const label = (text: string) => words.filter(word => text.includes(word)).join("+");
  const inputs = (turn: Turn) => [label(turn.opening), ...turn.inbox.map(m => label(m.text))];

  describe("dispatch of waiting chat messages", () => {
    // Server hooks run in registration order. Stop the dispatchers before the fixture closes its clients.
    afterEach(cleanup, 60_000);
    const environment = nativeRestartFixture();
    let db: ReturnType<typeof createDb>, owner: Awaited<ReturnType<typeof serve>> | undefined, child: ChildProcess | undefined;
    let app: express.Express, companyId: string, agentId: string, issueId: string, url: string, chat: string;
    let turns: Turn[], backend: Backend, stopping: () => Promise<unknown>, closing: Set<number>;
    let gates: Map<number, ReturnType<typeof Promise.withResolvers<Finish>>>;
    let windDown: () => void;
    const look = () => reconsiderQueuedCommentSteering(db, { companyId, agentId, issueId });
    const hold = (index: number, ending = false) => {
      const gate = Promise.withResolvers<Finish>(); gates.set(index, gate);
      if (ending) closing.add(index);
      return (how: Finish = "answer") => gate.resolve(how);
    };
    const turn = async (index: number) => {
      await waitForCondition(`turn ${index}`, () => !!turns[index], 90_000);
      return turns[index]!;
    };
    const start = async () => { owner = await serve(db, url, backend); };
    beforeEach(async () => {
      turns = []; gates = new Map(); closing = new Set(); stopping = async () => undefined;
      url = environment.current.temporary.connectionString; companyId = environment.current.companyId;
      db = createDb(url, { maxConnections: 12 });
      await provisionProcessWorkClaims(db);
      await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
      backend = provider(db, async (given, ending, cancelled) => {
        const index = turns.length;
        windDown = ending;
        if (closing.has(index)) ending();
        turns.push(given);
        const gate = gates.get(index);
        if (!gate) { await look(); return "answer"; }
        const outcome = await Promise.race([gate.promise, cancelled.then(() => "cancel" as const)]);
        if (outcome === "cancel") await stopping();
        return outcome;
      });
      // Route-created heartbeat services use the very same provider as the dispatch worker.
      vi.spyOn(runs, "heartbeatService").mockImplementation((connection, options) => service(connection, { ...options, nativeSessionBackendFactory: backend }));
      agentId = randomUUID(); issueId = randomUUID(); chat = `/api/issues/${issueId}`;
      await db.insert(authUsers).values({ id: userId, name: "Robin Example", email: "robin@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" }).onConflictDoNothing();
      await db.insert(agents).values({ id: agentId, companyId, name: `Helper ${agentId.slice(0, 6)}`, role: "engineer", status: "idle", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", lifecycleMode: "warm", idleTimeoutMs: 60_000 }, runtimeConfig: {}, permissions: {} });
      await db.insert(issues).values({ id: issueId, companyId, title: "Garden", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId,
        conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" });
      app = express().use(express.json(), (req, _res, next) => {
        Object.assign(req, { actor: { type: "board", userId, companyIds: [companyId], source: "local_implicit", isInstanceAdmin: true } }); next();
      }).use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), agentRoutes(db), errorHandler);
    }, 60_000);
    async function cleanup() {
      for (const gate of gates.values()) gate.resolve("answer");
      if (child?.connected) child.send("answer");
      if (child && child.exitCode === null && !child.signalCode) await once(child, "exit");
      child = undefined;
      await owner?.close(); owner = undefined; vi.restoreAllMocks(); await db.$client.end();
    }

    async function send(body: string, queueFor?: string) {
      const result = await request(app).post(`${chat}/comments`).send({ body, clientRequestId: randomUUID(),
        ...(queueFor ? { chatDelivery: { mode: "queue", runId: queueFor } } : {}) });
      expect(result.status, JSON.stringify(result.body)).toBe(201);
      return result.body.id as string;
    }
    const queue = async () => (await request(app).get(`${chat}/queued-comments`).expect(200)).body;
    async function interrupt(commentId: string, runId: string) {
      await look();
      const { queueId, revision, entries } = await queue();
      const { comment } = entries.find((entry: { comment: { id: string } }) => entry.comment.id === commentId);
      const target = { commentId, revision: comment.chatDeliveryIntent?.revision ?? comment.updatedAt, targetRunId: runId };
      const result = await request(app).post(`${chat}/queued-comments/interrupt`).send({ queueId, revision, targetRunId: runId, target });
      expect(result.status, JSON.stringify(result.body)).toBe(200);
    }
    async function ending() {
      const finish = hold(0, true);
      await start(); await send("Prepare the garden."); await turn(0);
      return finish;
    }
    const monitor = () => owner!.heartbeat.wakeup(agentId, { source: "automation", reason: "issue_monitor_due", triggerDetail: "system",
      requestedByActorType: "system", requestedByActorId: "monitor", payload: { issueId, mutation: "monitor" },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_monitor_due", source: "issue.monitor" } });
    async function askCard(about: { sourceCommentId?: string; sourceRunId?: string } = {}) {
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "pending",
        continuationPolicy: "wake_assignee", createdByAgentId: agentId, sourceRunId: turns[0]!.run, ...about, title: "Garden", payload: { version: 1, questions: [
          { id: "path", prompt: "How wide is the path?", selectionMode: "single", required: true, options: [{ id: "a", label: "30 cm" }, { id: "b", label: "40 cm" }] }] } }).returning();
      return card!.id;
    }
    const answerCard = (id: string) => request(app).post(`${chat}/interactions/${id}/respond`).send({ answers: [{ questionId: "path", optionIds: ["b"] }] }).expect(200);
    const posted = async (live: Turn) => (await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.createdByRunId, live.run))
      .orderBy(issueComments.createdAt)).map(reply => reply.body.replace(/ [0-9a-f-]{36}/, ""));
    async function settled() {
      await waitForCondition("all runs and deferred requests to settle", async () => {
        const busy = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId),
          inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
        return !busy.length && !(await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")))).length;
      }, 45_000);
      await owner!.heartbeat.drainActiveRunExecutions();
      const actual = turns.map(inputs);
      console.info("Provider inputs by turn", JSON.stringify(actual));
      expect((await queue()).entries).toHaveLength(0);
      return actual;
    }
    it.each([2, 3])("ending: %i texts go to one next reply", async count => {
      const finish = await ending(), next = hold(1);
      for (const word of words.slice(0, count)) await send(word);
      finish(); await turn(1);
      const board = await queue();
      await look(); next();
      expect((await settled()).slice(1)).toEqual([words.slice(0, count)]);
      expect(board.sendWouldSteer).toBe(true);
      expect(board.entries.every((e: { automaticHold?: string }) => !e.automaticHold)).toBe(true);
    }, 120_000);

    it.each(["answer", "fail"] as const)("report: %s, with three texts sent during it and two after", async outcome => {
      const taskId = randomUUID(), delivery = randomUUID(), finish = hold(0), next = hold(1);
      await db.insert(issues).values({ id: taskId, companyId, title: "Garden task", status: "done", assigneeAgentId: agentId });
      await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
      await db.insert(chatCompletionDeliveries).values({ id: delivery, companyId, taskId, statusVersion: 1 });
      if (shared) {
        child = fork(new URL(import.meta.url), ["--report-server"], { execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")] });
        child.once("message", (report: Turn) => turns.push(report));
        child.send({ url, delivery });
        await turn(0);
      }
      await start();
      if (!shared) await chatCompletionDeliveryService(db, owner!.heartbeat).deliver(delivery);
      const report = await turn(0);
      const sent: string[] = [];
      for (const word of words.slice(0, 3)) sent.push(await send(word));
      // The texts go into the report's turn, also when it runs on another server.
      await waitForCondition("the texts are in the report's turn", async () => {
        await look();
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, report.run));
        return Object.keys((run!.resultJson?.queuedSteeringAcknowledgements as object | undefined) ?? {}).length === sent.length;
      }, 30_000);
      // The other server's model keeps its own inputs.
      const taken = words.slice(0, 3), here = child ? [""] : ["", ...taken];
      expect(inputs(report)).toEqual(here);
      if (child) child.send(outcome); else finish(outcome);
      // A turn that fails gives back what it took: the texts wait in their order behind the failed turn's recovery.
      if (outcome === "fail") {
        await waitForCondition("the texts are given back", async () => (await queue()).executionWait?.reason === "execution_recovery", 30_000);
        expect((await queue()).entries[0].comment.id).toBe(sent[0]);
        const waiting = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")));
        // All on one request, so that one next turn answers them.
        expect(waiting.map(wake => (wake.payload?._paperclipWakeContext as { wakeCommentIds: string[] }).wakeCommentIds)).toEqual([sent]);
        expect(turns).toHaveLength(1);
        // Nothing may stay waiting for a later case's dispatcher to start.
        await db.update(agentWakeupRequests).set({ status: "cancelled" }).where(eq(agentWakeupRequests.agentId, agentId));
        return;
      }
      await send(words[3]!);
      const second = await turn(1);
      if (shared) {
        console.info("Report and next controller PIDs", report.pid, second.pid);
        expect(second.pid).not.toBe(report.pid);
      }
      await send(words[4]!);
      await look(); next();
      const actual = await settled();
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, report.run));
      expect(row?.contextSnapshot?.wakeReason).toBe("chat_task_completed");
      expect(row?.status).toBe("succeeded");
      expect(actual).toEqual([here, words.slice(taken.length, 5)]);
    }, 180_000);

    it("a report written after the answer to a joined message is the one that settles it", async () => {
      const taskId = randomUUID(), delivery = randomUUID(), finish = hold(0);
      await db.insert(issues).values({ id: taskId, companyId, identifier: "GRD-7", title: "Garden task", status: "done", assigneeAgentId: agentId });
      await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
      await db.insert(chatCompletionDeliveries).values({ id: delivery, companyId, taskId, statusVersion: 1 });
      await start();
      await chatCompletionDeliveryService(db, owner!.heartbeat).deliver(delivery);
      const report = await turn(0);
      await send(words[0]!); await look();
      expect(inputs(report)).toEqual(["", words[0]]);
      finish("message, then report");
      expect(await settled()).toEqual([["", words[0]]]);
      expect(await posted(report)).toEqual(["The planter is 30 cm wide.", "Counted: [GRD-7](/GRD/issues/GRD-7)."]);
      const [row] = await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, delivery));
      const [linked] = await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.id, row!.responseCommentId!));
      // Delivered by the text that links the task: the delivery sends it no second time.
      expect([row!.status, linked?.body]).toEqual(["delivered", "Counted: [GRD-7](/GRD/issues/GRD-7)."]);
    }, 120_000);

    it("a report turn that answers its opening and a joined text, but not the task, leaves only the report owed", async () => {
      const taskId = randomUUID(), delivery = randomUUID(), first = await ending(), next = hold(1);
      await db.insert(issues).values({ id: taskId, companyId, identifier: "GRD-8", title: "Garden task", status: "done", assigneeAgentId: agentId });
      await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
      await db.insert(chatCompletionDeliveries).values({ id: delivery, companyId, taskId, statusVersion: 1 });
      await chatCompletionDeliveryService(db, owner!.heartbeat).deliver(delivery);
      const opening = await send(words[1]!);
      first();
      const report = await turn(1);
      await send(words[2]!); await look();
      expect(inputs(report)).toEqual([words[1], words[2]]);
      next();
      // The opening is answered by this reply too: it isn't asked a second time.
      expect((await settled()).slice(1)).toEqual([[words[1], words[2]]]);
      expect((await conversationOwedInputs(db, companyId, [issueId])).has(issueId)).toBe(false);
      expect(await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: [opening] })).toEqual(new Set([opening]));
      const [owed] = await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, delivery));
      expect(owed!.status).not.toBe("delivered");
    }, 120_000);

    it("a report whose task is opened again answers the message that joined it, and holds no later turn", async () => {
      const taskId = randomUUID(), delivery = randomUUID(), finish = hold(0);
      await db.insert(issues).values({ id: taskId, companyId, title: "Garden task", status: "done", assigneeAgentId: agentId });
      await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
      await db.insert(chatCompletionDeliveries).values({ id: delivery, companyId, taskId, statusVersion: 1 });
      await start();
      await chatCompletionDeliveryService(db, owner!.heartbeat).deliver(delivery);
      const report = await turn(0);
      await send(words[0]!); await look();
      expect(inputs(report)).toEqual(["", words[0]]);
      // The report's text is refused from here on: the turn never gets a saved answer of its own.
      await issueService(db).update(taskId, { status: "todo" });
      finish();
      // On this line the reply is posted all the same, with a line under it that the task is open again. So the message is answered.
      expect(await settled()).toEqual([["", words[0]]]);
      expect((await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)).orderBy(issueComments.createdAt)).map(comment => comment.authorType))
        .toEqual(["user", "agent", "system"]);
      // The recovery worker's later pass over that turn, as it can come right after the message was given back.
      await ensureSteeredWakeRelease(db, { companyId, runId: report.run });
      await owner!.heartbeat.resumeDeferredExecutionReceipts({ companyId });
      expect(await steeredReleaseHoldsChat(db, companyId, issueId)).toBe(false);
    }, 120_000);

    it("two finished tasks, each reported in a text of its own, are each settled by that text", async () => {
      const finish = hold(0), reports: string[] = [];
      for (const identifier of ["GRD-17", "GRD-19"]) {
        const taskId = randomUUID(), delivery = randomUUID();
        await db.insert(issues).values({ id: taskId, companyId, identifier, title: "Garden task", status: "done", assigneeAgentId: agentId });
        await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
        await db.insert(chatCompletionDeliveries).values({ id: delivery, companyId, taskId, statusVersion: 1 });
        reports.push(delivery);
      }
      await start();
      await chatCompletionDeliveryService(db, owner!.heartbeat).deliver(reports[0]!);
      const report = await turn(0);
      await send(words[0]!); await look();
      expect(inputs(report)).toEqual(["", words[0]]);
      finish("message, then two reports");
      expect(await settled()).toEqual([["", words[0]]]);
      const rows = await db.select({ status: chatCompletionDeliveries.status, body: issueComments.body }).from(chatCompletionDeliveries)
        .leftJoin(issueComments, eq(issueComments.id, chatCompletionDeliveries.responseCommentId))
        .where(inArray(chatCompletionDeliveries.id, reports));
      // Both delivered, each by the text that links its task: neither is sent a second time.
      expect(rows.sort((a, b) => String(a.body).localeCompare(String(b.body)))).toEqual([
        { status: "delivered", body: "Counted: [GRD-17](/GRD/issues/GRD-17)." },
        { status: "delivered", body: "Counted: [GRD-19](/GRD/issues/GRD-19)." }]);
    }, 120_000);

    it.each(["first", "second", "twice"])("answer now: %s", async choice => {
      await ending();
      const ids = [];
      for (const word of words.slice(0, 3)) ids.push(await send(word));
      if (choice === "second") stopping = () => send(words[3]!);
      if (choice === "twice") hold(1);
      await interrupt(ids[choice === "second" ? 1 : 0]!, turns[0]!.run);
      const picked = await turn(1);
      if (choice === "twice") {
        await send(words[3]!); await look();
        await interrupt(ids[1]!, picked.run);
      }
      const actual = (await settled()).slice(1);
      if (choice === "first") expect(actual).toEqual([[words[0]], words.slice(1, 3)]);
      else if (choice === "second") expect(actual.flat()).toEqual(words.slice(0, 4));
      else {
        // The first pick was cut off. Its text can come back with the second as unanswered history.
        expect(actual[0]).toEqual([words[0]]);
        expect(actual[1]![0]).toContain(words[1]);
        expect(actual.slice(1).flat().flatMap(s => s.split("+")).filter(s => s !== words[0])).toEqual(words.slice(1, 4));
      }
    }, 120_000);

    it.each(["move", "edit", "Queue"])("keeps the order after %s", async change => {
      const finish = await ending();
      const first = await send(words[0]!, change === "Queue" ? turns[0]!.run : undefined);
      if (change !== "Queue") {
        const second = await send(words[1]!);
        await look();
        const { queueId, revision } = await queue();
        if (change === "move") await request(app).put(`${chat}/queued-comments/order`).send({ queueId, revision, orderedCommentIds: [second, first] }).expect(200);
        else await request(app).patch(`${chat}/queued-comments/${first}`).send({ queueId, revision, body: words[5] }).expect(200);
      }
      await send(words[2]!); finish(); await turn(1);
      const actual = (await settled()).slice(1);
      expect(actual[0]).toEqual([change === "move" ? words[1] : change === "edit" ? words[5] : words[0]]);
      expect(actual.flat()).toEqual(change === "move" ? [words[1], words[0], words[2]]
        : change === "edit" ? [words[5], words[1], words[2]] : [words[0], words[2]]);
    }, 120_000);

    it("a picture and then a text join the running reply in order, once each", async () => {
      const finish = hold(0);
      await start(); await send("Prepare the garden."); const live = await turn(0);
      const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=", "base64");
      const upload = await request(app).post(`/api/companies/${companyId}/issues/${issueId}/attachments`)
        .attach("file", png, { filename: "garden.png", contentType: "image/png" }).expect(201);
      const picture = await request(app).post(`${chat}/comments`).send({ body: "look at this", clientRequestId: randomUUID(),
        attachmentIds: [upload.body.id] }).expect(201);
      const text = await send("Check the leaves.");
      await look();
      expect(live.inbox.map(message => message.id)).toEqual([picture.body.id, text]);
      expect(live.inbox[0]!.text).toContain("look at this");
      expect(live.inbox[0]!.text).toContain("download_artifact");
      expect(live.inbox[0]!.text).toContain(`artifactId: ${upload.body.assetId},`);
      expect(live.inbox[1]!.text).toContain("Check the leaves.");
      finish(); await settled();
      expect(turns).toHaveLength(1);
      expect(live.inbox).toHaveLength(2);
    }, 120_000);

    it("a later text joins the running reply although one was put aside with Queue, and the board says so", async () => {
      const finish = hold(0);
      await start(); await send("Prepare the garden."); const live = await turn(0);
      await send(words[0]!, live.run);
      const board = await queue();
      await send(words[1]!); await look(); finish();
      expect(await settled()).toEqual([["", words[1]], [words[0]]]);
      expect(board.sendWouldSteer).toBe(true);
      expect(board.entries[0].automaticHold ?? null).toBe(null);
    }, 120_000);

    it("keeps agent pauses set before and during Emergency STOP and delivers the waiting chat once", async () => {
      await start();
      const before = randomUUID(), untouched = randomUUID();
      await db.insert(agents).values([before, untouched].map(id => ({
        id, companyId, name: `Helper ${id}`, role: "engineer", status: "idle", adapterType: "paperclip_runner",
      })));
      const actor = { actorType: "user" as const, actorId: userId };
      const lifecycle = startAgentLifecycle(db, createLifecycleDriver(db, createPluginWorkerManager()), () => true);
      const press = (id: string, action: "pause" | "resume") => request(app).post(`/api/agents/${id}/${action}`).send({}).expect(200);
      const read = async (id: string) => (await request(app).get(`/api/agents/${id}`).expect(200)).body;
      const deliver = () => deliverConversationComments(db, { id: issueId, companyId, conversationAgentId: agentId }, owner!.heartbeat.wakeup);
      try {
        await press(before, "pause");
        await lifecycle.sweep();
        await emergencyStopCompany(db, companyId, { actor }, { cancelRun: owner!.heartbeat.cancelRun });
        await lifecycle.sweep();
        expect(await read(before)).toMatchObject({ lifecycleHolds: ["manual", "company_paused"] });
        const stopped = { status: "paused", lifecycleState: "paused", lifecycleHolds: ["company_paused"] };
        expect(await read(agentId)).toMatchObject(stopped);
        expect(await read(untouched)).toMatchObject(stopped);

        await press(agentId, "pause");
        expect(await read(agentId)).toMatchObject({ lifecycleHolds: ["company_paused", "manual"] });
        const message = await send(words[0]!);
        await press(agentId, "resume");
        await lifecycle.sweep();
        expect(await read(agentId)).toMatchObject(stopped);
        expect(await deliver()).toBe("deferred");
        expect(turns).toHaveLength(0);
        await press(agentId, "pause");
        await emergencyResumeCompany(db, companyId, { actor });
        await lifecycle.sweep();
        const held = { status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"] };
        expect(await read(before)).toMatchObject(held);
        expect(await read(agentId)).toMatchObject(held);
        expect(await read(untouched)).toMatchObject({ lifecycleState: "ready", lifecycleHolds: [] });
        expect(await deliver()).toBe("deferred");
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId))).toHaveLength(0);

        await press(agentId, "resume");
        await lifecycle.sweep();
        expect(await read(agentId)).toMatchObject({ lifecycleState: "ready", lifecycleHolds: [] });
        expect(await read(before)).toMatchObject(held);
        await owner!.heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
        await turn(0);
        // A second pass over the same outbox must not give the provider a second input.
        await deliver();
        expect(await settled()).toEqual([[words[0]]]);
        expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
          eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${message}`)))).toHaveLength(1);
      } finally { await lifecycle.stop(); }
    }, 120_000);

    it("Pause and Resume respect the /new session between saved messages", async () => {
      await start();
      const worker = configureAgentLifecycle(db, createLifecycleDriver(db, createPluginWorkerManager()));
      await request(app).post(`/api/agents/${agentId}/pause`).send({}).expect(200);
      await worker.process(agentId);
      await send(words[0]!); await send("/new"); await send(words[1]!);
      expect(turns).toHaveLength(0);
      await request(app).post(`/api/agents/${agentId}/resume`).send({}).expect(200);
      await worker.process(agentId); await worker.stop();
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(await deliverConversationComments(db, issue!, owner!.heartbeat.wakeup)).toBe("delivered");
      await turn(0);
      expect(await settled()).toEqual([[words[0]], [words[1]]]);
      const [after] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(after?.conversationSessionGeneration).toBe(1);
    }, 120_000);

    it.each(["kept Queue", "kept edited", "handed-back Queue"])("a %s message from before /new holds nobody up", async kind => {
      await start(); await send("Prepare the garden."); const { run: ended } = await turn(0); await settled();
      // The start that should have taken it failed before its turn, so the product's own function saves the message.
      const id = randomUUID(), at = new Date(), kept = kind.startsWith("kept");
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: words[0]!,
        createdAt: at, updatedAt: kind === "kept edited" ? new Date(at.getTime() + 1_000) : at,
        ...(kind === "kept edited" ? {} : { chatDeliveryIntent: { mode: "queue" as const, runId: ended, revision: randomUUID(), state: "pending" as const } }) }).returning();
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, status: kept ? "failed" : "claimed", source: "issue", reason: "issue_commented",
        idempotencyKey: `conversation-comment:${comment!.id}`, requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: comment!.id } }).returning();
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "failed", responsibleUserId: userId,
        wakeupRequestId: wake!.id, finishedAt: new Date(), errorCode: "setup_failed", error: "runner.ingress.acquire failed",
        resultJson: { nativePreDispatchFailure: { version: 1, providerWorkStarted: false } },
        contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeCommentId: comment!.id } }).returning();
      await db.update(agentWakeupRequests).set({ runId: id }).where(eq(agentWakeupRequests.id, wake!.id));
      if (kept) {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, provider: "pi_rpc" } }).where(eq(agents.id, agentId));
        await requeueNativePreDispatchInput(db, { id, companyId });
        await db.update(agents).set({ adapterConfig: agent!.adapterConfig }).where(eq(agents.id, agentId));
      }
      await send("/new");
      await waitForCondition("the new session", async () => (await db.select({ generation: issues.conversationSessionGeneration }).from(issues)
        .where(eq(issues.id, issueId)))[0]?.generation === 1, 30_000);
      const index = turns.length, next = hold(index);
      await send(words[1]!); const live = await turn(index);
      // A run that waited too long for another server hands its message back only now.
      if (!kept) await db.transaction(tx => handBackRefusedWaiterMessages(tx as never, { run: run!, issueId }));
      expect(await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")))).toHaveLength(1);
      const board = await queue();
      await send(words[2]!); await look();
      const heard = inputs(live); next();
      expect(heard).toEqual(words.slice(1, 3));
      expect(board.sendWouldSteer).toBe(true);
    }, 120_000);

    it.each(["finished task's report", "monitor's wake-up"])("a %s that waits, too, doesn't split the texts", async kind => {
      const finish = await ending(), next = hold(1);
      for (const word of words.slice(0, 2)) await send(word);
      if (kind === "monitor's wake-up") await monitor();
      else {
        const taskId = randomUUID(), delivery = randomUUID();
        await db.insert(issues).values({ id: taskId, companyId, title: "Garden task", status: "done", assigneeAgentId: agentId });
        await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
        await db.insert(chatCompletionDeliveries).values({ id: delivery, companyId, taskId, statusVersion: 1 });
        await chatCompletionDeliveryService(db, owner!.heartbeat).deliver(delivery);
      }
      await send(words[2]!); finish(); await turn(1);
      await send(words[3]!); await look(); next(); await turn(2);
      expect((await settled()).slice(1)).toEqual([words.slice(0, 4), [""]]);
    }, 120_000);

    it.each(["monitor's wake-up", "answered card"])("texts that wait behind a %s join its reply before a later one, and nothing it says gets lost", async kind => {
      const finish = await ending(), next = hold(1);
      if (kind === "answered card") await answerCard(await askCard()); else await monitor();
      for (const word of words.slice(0, 2)) await send(word);
      finish(); const live = await turn(1);
      await send(words[2]!); await look(); next("two answers");
      expect((await settled()).slice(1)).toEqual([["", ...words.slice(0, 3)]]);
      expect(await posted(live)).toEqual(["The watering is on time.", "Garden reply."]);
    }, 120_000);

    it("a card the person answered between the texts doesn't split them, and goes next", async () => {
      const finish = await ending(), next = hold(1);
      const card = await askCard();
      for (const word of words.slice(0, 2)) await send(word);
      await answerCard(card);
      await send(words[2]!); finish(); await turn(1);
      await send(words[3]!); await look(); next(); await turn(2);
      expect((await settled()).slice(1)).toEqual([words.slice(0, 4), [""]]);
      expect(turns[2]!.opening).toContain("40 cm");
    }, 120_000);

    it("a text sent after one reply has ended and before the next one exists goes in with the others", async () => {
      const finish = await ending(), next = hold(1);
      for (const word of words.slice(0, 2)) await send(word);
      finish();
      await waitForCondition("the first reply's end", async () => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, turns[0]!.run)))[0]?.status === "succeeded", 30_000);
      await send(words[2]!);
      // The server starts the oldest one for her last text and files it a second time for the same reply.
      await turn(1);
      await look(); next();
      expect((await settled()).slice(1)).toEqual([words.slice(0, 3)]);
    }, 120_000);

    it("a text put aside with Queue while the next reply starts holds nobody else up", async () => {
      const finish = await ending(), next = hold(1);
      for (const word of words.slice(0, 2)) await send(word);
      finish();
      let starting = "";
      await waitForCondition("the next reply's run", async () => {
        const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running")));
        return !!run && run.id !== turns[0]!.run && !!(starting = run.id);
      }, 30_000);
      await send(words[2]!, starting); await send(words[3]!);
      await turn(1); await look(); next();
      expect((await settled()).slice(1)).toEqual([[words[0], words[1], words[3]], [words[2]]]);
    }, 120_000);

    it("does not steer the opening a second time when a deferred receipt still names it", async () => {
      const finish = hold(0); await start();
      const id = await send(words[0]!); await turn(0);
      await owner!.heartbeat.wakeup(agentId, { source: "on_demand", reason: "issue_commented", triggerDetail: "manual",
        requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `duplicate:${id}`, allowRunCoalescing: false,
        payload: { issueId, commentId: id }, contextSnapshot: { issueId, commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
      const deferred = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      expect(deferred).toHaveLength(1);
      await look(); finish();
      expect(await settled()).toEqual([[words[0]]]);
    }, 120_000);

    it("a text saved before a reply that no message opened joins it before a later one", async () => {
      const finish = hold(0); await start();
      const saved = new Date();
      await owner!.heartbeat.wakeup(agentId, { source: "automation", reason: "heartbeat_timer", triggerDetail: "system",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      await turn(0);
      // A late outbox delivery with a pre-run timestamp, not part of the provider's opening history.
      await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
        body: words[0]!, clientRequestId: randomUUID(), createdAt: saved, updatedAt: saved });
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      await deliverConversationComments(db, issue!, owner!.heartbeat.wakeup);
      await send(words[1]!); await look(); finish();
      expect(await settled()).toEqual([["", ...words.slice(0, 2)]]);
    }, 120_000);

    it("keeps a different sender between the owner's messages", async () => {
      const finish = await ending(); await send(words[0]!);
      const id = randomUUID(), other = randomUUID();
      await db.insert(authUsers).values({ id: other, name: "Lee Example", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other, membershipRole: "operator", status: "active" });
      await db.insert(issueComments).values({ id, companyId, issueId, authorUserId: other, authorType: "user", body: words[1]! });
      await owner!.heartbeat.wakeup(agentId, { source: "on_demand", reason: "issue_commented", triggerDetail: "manual",
        requestedByActorType: "user", requestedByActorId: other, idempotencyKey: `conversation-comment:${id}`, allowRunCoalescing: false,
        payload: { issueId, commentId: id }, contextSnapshot: { issueId, commentId: id, wakeCommentId: id, wakeCommentIds: [id] } });
      await send(words[2]!); finish(); await turn(1);
      expect((await settled()).slice(1)).toEqual(words.slice(0, 3).map(word => [word]));
    }, 120_000);

    it("posts what a check without a message found and the answer to a text that joined it", async () => {
      const finish = await ending(), next = hold(1);
      await monitor();
      finish(); const check = await turn(1);
      await send(words[0]!); await look(); next("two answers");
      expect((await settled()).slice(1)).toEqual([["", words[0]]]);
      expect(await posted(check)).toEqual(["The watering is on time.", "Garden reply."]);
    }, 120_000);

    // With the work shared between servers, the card's answer waits for the next turn, and its wake-up names the text the card was asked about once more.
    it("a text written after the person answered a card about the opening still joins the running reply", async () => {
      const finish = hold(0); await start();
      await send(words[0]!); const live = await turn(0);
      const card = await askCard();
      await send(words[1]!); await look();
      await answerCard(card); await look();
      await send(words[2]!); await look();
      expect(inputs(live)).toEqual(words.slice(0, 3));
      finish();
      expect(await settled()).toEqual([words.slice(0, 3), [""]]);
    }, 120_000);

    it("a newer text doesn't pass a waiting one when two texts were given back and open the next reply together", async () => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, provider: "pi_rpc", model: "example/first" } }).where(eq(agents.id, agentId));
      const finish = hold(0), next = hold(1);
      await start(); await send("Prepare the garden."); const live = await turn(0);
      await send(words[0]!); await send(words[1]!); await look();
      expect(inputs(live)).toEqual(["", words[0], words[1]]);
      windDown();
      await send(words[2]!); await look();
      expect(inputs(live)).toEqual(["", words[0], words[1]]);
      finish("unread");
      const reopened = await turn(1);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, reopened.run));
      expect(run?.driverKind).toBe("pi_rpc");
      expect(run?.contextSnapshot?.wakeCommentIds).toHaveLength(2);
      expect((await queue()).entries.map((entry: { comment: { body: string }; automaticHold?: string }) => [entry.comment.body, entry.automaticHold]))
        .toEqual([[words[2], undefined]]);
      await send(words[3]!); await look(); next();
      const heard = (await settled()).slice(1).flat().flatMap(s => s.split("+"));
      expect(heard).toEqual(words.slice(0, 4));
    }, 120_000);

    it.each([0, 1])("texts given back together keep their place before a newer one when number %i of them is discarded meanwhile", async gone => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, provider: "pi_rpc", model: "example/first" } }).where(eq(agents.id, agentId));
      const finish = hold(0), next = hold(1), sent: string[] = [];
      await start(); await send("Prepare the garden."); const live = await turn(0);
      for (const word of words.slice(0, 3)) sent.push(await send(word));
      await look(); expect(inputs(live)).toEqual(["", ...words.slice(0, 3)]);
      windDown(); await send(words[3]!); await look();
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      finish("unread");
      await waitForCondition("the three to come back", async () => Object.keys(((await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, live.run)))[0]?.result?.steeredWakeReleases ?? {}) as object).length === 3, 30_000);
      const { queueId, revision } = await queue();
      await request(app).delete(`${chat}/queued-comments/${sent[gone]}`).send({ queueId, revision }).expect(200);
      await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
      await db.transaction(tx => notifyDeferredExecutionWork(tx, { companyId, requestId: queueId }));
      await turn(1); await send(words[4]!); await look(); next();
      const heard = (await settled()).slice(1).flat().flatMap(text => text.split("+"));
      expect(heard).toEqual([...words.slice(0, 4).filter((_word, index) => index !== gone), words[4]!]);
    }, 120_000);

    it.each(["a check that came due", "an answered card", "an answered card about the opening"])("texts given back together that wait behind %s go in before a newer one", async what => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, provider: "pi_rpc", model: "example/first" } }).where(eq(agents.id, agentId));
      const finish = hold(0), next = hold(1);
      await start(); const opening = await send("Prepare the garden."); const live = await turn(0);
      if (what === "a check that came due") await monitor();
      else await answerCard(await askCard(what === "an answered card" ? {} : { sourceCommentId: opening }));
      await send(words[0]!); await send(words[1]!); await look();
      expect(inputs(live)).toEqual(["", ...words.slice(0, 2)]);
      windDown(); await look(); finish("unread");
      await turn(1); await send(words[2]!); await look(); next();
      const heard = (await settled()).slice(1).flat().flatMap(text => text.split("+")).filter(Boolean);
      expect(heard).toEqual(words.slice(0, 3));
    }, 120_000);

    it("each text that joined from one request and came back can be discarded", async () => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, provider: "pi_rpc", model: "example/first" } }).where(eq(agents.id, agentId));
      const finish = hold(0), next = hold(1), sent: string[] = [];
      const pause = (status: string) => db.update(agents).set({ status }).where(eq(agents.id, agentId));
      const back = (run: string) => waitForCondition("the two to come back", async () => Object.keys(((await db.select({ result: heartbeatRuns.resultJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, run)))[0]?.result?.steeredWakeReleases ?? {}) as object).length === 2, 30_000);
      const kept = and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"));
      await start(); await send("Prepare the garden."); const live = await turn(0);
      for (const word of words.slice(0, 2)) sent.push(await send(word));
      await look(); windDown(); await look(); await pause("paused"); finish("unread"); await back(live.run);
      // As a start that failed leaves the request: kept, with no run of its own. The next reply takes both texts from it, one by one.
      const [wake] = await db.select().from(agentWakeupRequests).where(kept);
      await db.update(agentWakeupRequests).set({ payload: { ...wake!.payload, preDispatchInputOnly: true } }).where(eq(agentWakeupRequests.id, wake!.id));
      await pause("idle"); await monitor(); const second = await turn(1); await look(); await look();
      expect(inputs(second).filter(Boolean)).toEqual(words.slice(0, 2));
      windDown(); await pause("paused"); next("unread"); await back(second.run);
      for (const id of [...sent].reverse()) {
        const { queueId, revision } = await queue();
        await request(app).delete(`${chat}/queued-comments/${id}`).send({ queueId, revision }).expect(200);
      }
      await pause("idle");
    }, 120_000);

    // The reply has taken the second text in, but the agent has not read it yet when it asks. The card's wake-up then names that text.
    it.each(["before", "after"])("texts written after a card about a text that joined still join the running reply: that text was saved %s it began", async when => {
      const finish = hold(0, when === "before"), next = hold(1);
      await start();
      if (when === "before") { await send("Prepare the garden."); await turn(0); }
      await send(words[0]!);
      const joined = when === "before" ? await send(words[1]!) : (await turn(0), await send(words[1]!));
      if (when === "before") finish();
      const live = await turn(when === "before" ? 1 : 0); await look();
      expect(inputs(live)).toEqual(words.slice(0, 2));
      await answerCard(await askCard({ sourceRunId: live.run, sourceCommentId: joined })); await look();
      await send(words[2]!); await send(words[3]!); await look();
      expect(inputs(live)).toEqual(words.slice(0, 4));
      finish(); next();
      expect((await settled()).at(-1)).toEqual([""]);
    }, 120_000);

    it("returns just the unanswered order after a partial answer", async () => {
      const finish = hold(0); await start();
      await send("Planters: how wide is the planter?"); await turn(0);
      await send("Rainfall: how much rain fell?"); await look();
      expect(inputs(turns[0]!)).toEqual(words.slice(0, 2));
      finish("first-only");
      expect(await settled()).toEqual([words.slice(0, 2), [words[1]]]);
      const replies = await db.select({ body: issueComments.body }).from(issueComments)
        .where(eq(issueComments.createdByRunId, turns[0]!.run));
      expect(replies).toEqual([{ body: "The planter is 30 cm wide." }]);
    }, 120_000);
  });
}
