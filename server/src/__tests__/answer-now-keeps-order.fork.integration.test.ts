// Fork: several messages wait in a chat and the person has one of them answered now. The reply that starts then opens with the
// oldest of them, so the chosen message still waits behind it. No message written after it may join that reply before it.
// Real PostgreSQL, routes, wake queue, steering and run starts. Only the provider's session is a stand-in.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issues, provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { errorHandler } from "../middleware/index.js";
import { reconsiderQueuedCommentSteering, registerBoardQueuedCommentSteering } from "../modules/wake-queue/index.js";
import { issueRoutes } from "../routes/issues.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../services/controller-instance-lease.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { registerNativeCommandTopics } from "../services/native-runtime/native-command-delivery.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "./helpers/native-restart.js";

type Backend = NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]>;
// The routes start and stop runs with a service of their own. It has the same stand-in.
const stand = vi.hoisted(() => ({ backend: null as unknown }));
vi.mock("../services/heartbeat.js", async load => {
  const real = await load<typeof import("../services/heartbeat.js")>();
  return { ...real, heartbeatService: (db: Db, options: HeartbeatServiceOptions = {}) =>
    real.heartbeatService(db, { ...options, nativeSessionBackendFactory: (...input) => (stand.backend as Backend)(...input) }) };
});

describeEmbeddedPostgres("one of several waiting chat messages is answered now", () => {
  const environment = nativeRestartFixture(), userId = "chat-person";
  let db: Db & { $client: { end(): Promise<void> } };
  let heartbeat: ReturnType<typeof heartbeatService>, leave: () => Promise<void>;
  /** What each turn was given: its opening first, then what joined it. */
  let turns: string[][], look: () => Promise<void>, whileStopping: () => Promise<unknown>;

  const backend: Backend = execution => {
    let identity: NativeRunIdentity, sourceInstanceId = "", active: string | null = null, stop = Promise.withResolvers<void>();
    let started = Promise.withResolvers<string>(), inbox: Array<{ id: string; text: string }> = [];
    const capabilities = { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity, capabilities: async () => capabilities, attachRun: async input => { identity = input.identity; },
      startTurn: async input => { active = randomUUID(); inbox = []; stop = Promise.withResolvers<void>(); started.resolve(input.message.text); return { turnId: active }; },
      steer: async input => { inbox.push({ id: input.correlationId!, text: input.message.text }); },
      cancel: () => { stop.resolve(); return { cleanup: Promise.resolve() }; },
      async *events() {
        const given = [await started.promise], turnId = active!; started = Promise.withResolvers<string>();
        let seq = 0;
        const event = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, itemId?: string) => ({ schema: "paperclip.prp.event.v1", sourceKind: "runner",
          sourceInstanceId, sourceEventId: `${sourceInstanceId}:${identity.runId}:${++seq}`, sourceSeq: seq, runId: identity.runId, normalizedSessionId: identity.sessionId, turnId,
          schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, ...(itemId ? { itemId } : {}),
          payload: itemId ? { ...payload, item: { id: itemId, type: payload.kind, status: "completed" } } : payload }) as PrpEvent;
        turns.push(given);
        yield event("turn.started", {});
        yield event("item.completed", { kind: "userMessage", content: [] }, `${turnId}:input:opening`);
        // The first reply works until it is stopped. The later ones let the queue look at what waits, as after each of their steps.
        if (turns[0] === given) { await stop.promise; await whileStopping(); }
        else {
          await look();
          for (const message of inbox) { given.push(message.text); yield event("item.completed", { kind: "userMessage", content: [] }, `${turnId}:input:${message.id}`); }
          yield event("item.completed", { kind: "agentMessage", channel: "final", providerPhase: "final_answer", text: `Reply ${turns.length}.`, answers: inbox.map(message => message.id) }, `${turnId}:final:b1`);
        }
        active = null;
        yield event("turn.completed", { status: "completed" });
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: identity.sessionId, identity, providerSessionId: `provider-${identity.sessionId}`, cursor: null,
        activeTurnId: active, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { stop.resolve(); },
    };
    return {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
        sourceInstanceId = run!.runnerInstanceId!;
        return { kind: "mock", name: "chat-stand-in", version: "1", capabilities, runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    } as NativeSessionBackend;
  };

  beforeEach(async () => {
    turns = []; stand.backend = backend; whileStopping = async () => undefined;
    const url = environment.current.temporary.connectionString, shared = crossProcessWorkEnabled();
    db = createDb(url, { maxConnections: 12 }) as typeof db;
    await provisionProcessWorkClaims(db);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: shared, canRun: () => true, onError: error => console.error(error) });
    const forget = shared ? registerNativeCommandTopics(db) : null, stopWork = shared ? await startCrossProcessWork(db, url) : null;
    const steering = shared ? registerBoardQueuedCommentSteering(db, coordinator) : null;
    await steering?.ready;
    // A server that shares its work has its own lease, and says that it starts runs.
    if (shared) { registerControllerInstanceDb(db); registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined }); }
    const starts = shared ? createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true }) : null;
    registerRunStartHandover(starts);
    await starts?.ready; await starts?.begin();
    heartbeat = heartbeatService(db);
    const receipts = heartbeat.registerDeferredReceiptWork(coordinator, () => true), dispatch = heartbeat.registerRunDispatchWork(coordinator, () => true);
    await receipts.ready; await dispatch.ready;
    leave = async () => {
      await heartbeat.drainActiveRunExecutions();
      await dispatch.stop(); await receipts.stop(); await starts?.stop(); registerRunStartHandover(null); await steering?.stop(); await stopWork?.(); forget?.(); await coordinator.stop(); resetControllerInstanceLeaseForTests();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    };
  }, 60_000);
  afterEach(() => leave(), 60_000);

  it.each(["written before the press", "written while the old reply is being stopped"])("a third message %s is not answered before the chosen one", async when => {
    const { companyId } = environment.current, agentId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Robin Example", email: "robin@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" }).onConflictDoNothing();
    await db.insert(agents).values({ id: agentId, companyId, name: `Helper ${agentId.slice(0, 6)}`, role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", lifecycleMode: "warm", idleTimeoutMs: 60_000 }, runtimeConfig: {}, permissions: {} });
    const [issue] = await db.insert(issues).values({ companyId, title: "Garden", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    look = () => reconsiderQueuedCommentSteering(db, { companyId, agentId, issueId: issue!.id });
    const app = express().use(express.json(), (req, _res, next) => {
      Object.assign(req, { actor: { type: "board", userId, companyIds: [companyId], source: "local_implicit", isInstanceAdmin: true } }); next();
    }).use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), errorHandler);
    const chat = `/api/issues/${issue!.id}`;
    const send = async (body: string, chatDelivery?: object) => {
      const sent = await request(app).post(`${chat}/comments`).send({ body, clientRequestId: randomUUID(), ...(chatDelivery ? { chatDelivery } : {}) });
      expect(sent.status, JSON.stringify(sent.body)).toBe(201);
      return sent.body.id as string;
    };
    await send("Plan the garden.");
    await waitForCondition("the first reply", () => turns.length === 1, 40_000);
    const [{ runId }] = await db.select({ runId: issues.executionRunId }).from(issues).where(eq(issues.id, issue!.id)) as [{ runId: string }];
    const later = { mode: "queue", runId };
    await send("What about the beans?", later);
    const chosen = await send("And the peas?", later);
    if (when === "written before the press") await send("And the water?", later); else whileStopping = () => send("And the water?");
    const queue = (await request(app).get(`${chat}/queued-comments`)).body;
    const { comment } = queue.entries.find((entry: { comment: { id: string } }) => entry.comment.id === chosen);
    const pressed = await request(app).post(`${chat}/queued-comments/interrupt`).send({ queueId: queue.queueId, revision: queue.revision, targetRunId: runId,
      target: { commentId: chosen, revision: comment.chatDeliveryIntent.revision, targetRunId: runId } });
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
    const asked = () => turns.slice(1).flatMap(given => given.flatMap(text => ["beans", "peas", "water"].filter(word => text.includes(word))));
    await waitForCondition("all three to be answered", () => asked().length >= 3, 90_000);
    await waitForCondition("the last run to end", async () => !(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(sql`${heartbeatRuns.agentId} = ${agentId} and ${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`)).length, 40_000);
    expect(asked()).toEqual(["beans", "peas", "water"]);
  }, 180_000);
});
