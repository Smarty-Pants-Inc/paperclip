// Only the provider session is scripted. Each case owns a chat in the disposable Postgres fixture.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, issueThreadInteractions, provisionProcessWorkClaims } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart-fixture.js";
import { createQueuedCommentSteeringAdapter, registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { deliverConversationComments, undeliveredConversationComments } from "../agent-conversations.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { getNativeSessionSteeringState } from "../native-runtime/native-session-executor.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerNativeCancellationDelivery } from "../native-runtime/native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "../native-runtime/native-command-delivery.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../cross-process-work.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";

// With PAPERCLIP_CROSS_PROCESS_WORK=true, as on a deployment with several servers, the shared queues start each turn.
const shared = crossProcessWorkEnabled();
const closers: (() => Promise<void>)[] = [];
type Run = typeof heartbeatRuns.$inferSelect;
type End = "break" | "reply" | "silent" | "thanks" | "prose" | "cancel" | "lost" | "full";
const deadline = { timeout: 35_000 };
function gate<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(done => { resolve = done; });
  return { promise, resolve };
}

describe("next chat turn after an interrupted reply", () => {
  const fixture = nativeRestartFixture();
  const open: (() => Promise<void>)[] = [];
  afterEach(async () => {
    // A case that failed half-way leaves its turn open, and the cases after it would hang on that.
    for (const finish of open.splice(0)) await finish();
    for (const close of closers.splice(0)) await close();
  });

  async function chat(provider: "codex" | "pi_rpc" = "codex") {
    const db = createDb(fixture.current.temporary.connectionString);
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    await db.insert(authUsers).values({ id: userId, name: "Gardener", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: "G" + companyId.slice(0, 7),
      defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Planner", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider, lifecycleMode: "per_turn", ...(provider === "pi_rpc" ? { model: "fixture/model" } : {}) }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Garden", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" }).returning();
    const issueId = issue!.id;
    const route = "/api/issues/" + issueId;
    const web = (runId?: string, person = userId) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = runId ? { type: "agent", agentId, companyId, runId, source: "agent_jwt" }
          : { type: "board", source: "session", userId: person, companyIds: [companyId],
              memberships: [{ companyId, status: "active", membershipRole: "owner" }], isInstanceAdmin: false };
        next();
      });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir())), {}));
      app.use("/api", agentRoutes(db));
      app.use(errorHandler);
      return request(app);
    };
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    const turns: { id: string; accept: (text: string) => string; finish: (end: End) => void; enter: (callId?: string, id?: string) => Promise<void>; steers: string[]; lost?: boolean }[] = [];
    // A Pi turn's Stop reaches the provider, but the turn has ended by itself before it lands.
    const interrupting = gate<void>(), hasEnded = gate<void>();
    const backend: NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = execution => {
      let identity: NativeRunIdentity, sourceInstanceId = "", activeTurnId: string | null = null;
      let cancelled = false;
      const turnId = randomUUID(), started = gate<void>(), end = gate<End>();
      const steers: string[] = [];
      type Entry = { callId?: string; id?: string; saved: () => void };
      let next = gate<Entry>();
      const enter = (callId?: string, id?: string) => new Promise<void>(saved => next.resolve({ callId, id, saved }));
      const capabilities = { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true };
      const accept = (body: string) => { steers.push(body); return turnId; };
      const session: NativeSession = {
        identity: () => identity, capabilities: async () => capabilities,
        attachRun: async input => { identity = input.identity; },
        startTurn: async ({ message }) => {
          const turn: typeof turns[number] = { id: identity.runId, accept, finish: how => { turn.lost ||= how === "lost"; end.resolve(how); }, enter, steers };
          turns.push(turn);
          activeTurnId = turnId;
          started.resolve();
          return { turnId };
        },
        steer: async input => { accept(input.message.text); },
        ...(provider === "pi_rpc" ? { interrupt: async () => {
          interrupting.resolve();
          await hasEnded.promise;
          throw new Error("Turn already ended");
        } } : {}),
        async *events() {
          await started.promise;
          let seq = 0;
          const event = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, itemId?: string): PrpEvent => ({
            schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId, sourceSeq: ++seq,
            sourceEventId: `${identity.runId}:${seq}`, runId: identity.runId, normalizedSessionId: identity.sessionId, turnId,
            schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload, itemId,
          });
          yield event("turn.started", {});
          let outcome: End;
          for (;;) {
            const input = await Promise.race([next.promise, end.promise]);
            if (typeof input === "string") { outcome = input; break; }
            next = gate<Entry>();
            yield input.callId ? event("item.started", { kind: "dynamicToolCall" }, input.callId)
              : event("item.started", { kind: "userMessage" }, turnId + ":input:" + input.id);
            input.saved();
          }
          activeTurnId = null;
          if (outcome === "lost") throw new Error("The provider's session is gone.");
          if (outcome === "cancel") {
            yield event("turn.cancelled", { status: "cancelled" });
          } else if (outcome === "break" || outcome === "full") {
            yield event("turn.failed", outcome === "break" ? { error: "The provider stopped." }
              : { status: "failed", error: { message: "The model is full.", codexErrorInfo: "serverOverloaded" } });
          } else {
            if (outcome !== "silent") yield event("item.completed", { kind: "agentMessage",
              ...(outcome === "prose" ? { channel: "progress", providerPhase: "commentary" } : { channel: "final" }),
              text: outcome === "reply" ? "Planted." : "Thanks, I'm on it." }, turnId + ":final");
            yield event("turn.completed", { status: "completed" });
          }
        },
        result: async () => {
          const outcome = await end.promise;
          const contract = execution.completionContract.contract;
          if (outcome === "silent" || outcome === "prose") return {
            turnId, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
            result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: " ",
              completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
                criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied" as const, evidenceRefs: ["event:2"] })) } },
          };
          if (outcome === "lost") throw new Error("The provider's session is gone.");
          if (outcome !== "break" && outcome !== "full") return null;
          return { turnId, result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "needs_review",
            summary: "The Pi run stopped before it completed.", evidence: [], verification: [], attentionRequests: [],
            completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false,
              criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "unknown" as const, evidenceRefs: [] })),
              remainingWork: [{ description: "Finish planting", blocksCompletion: true }] } },
            terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed", runTerminalState: "failed",
              reportedWorkDisposition: "needs_review" } };
        },
        snapshot: async () => ({ backendKind: "mock", sessionId: identity.sessionId, identity, providerSessionId: identity.sessionId,
          cursor: null, activeTurnId, pendingRuntimeRequests: [], lineage: [],
          ...(cancelled ? { terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, runTerminalState: "cancelled" as const,
            turnTerminalState: "cancelled" as const } } : {}) }),
        cancel: () => { cancelled = true; activeTurnId = null; end.resolve("cancel"); return { cleanup: Promise.resolve() }; },
        close: async () => { end.resolve("silent"); },
      };
      return {
        descriptor: async () => {
          sourceInstanceId = (await runs()).find(r => r.id === execution.binding.runId)!.runnerInstanceId!;
          return { kind: "mock", name: "garden", version: "1", capabilities,
            runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
        },
        openSession: async input => { identity = input.identity; return session; },
        recoverSession: async state => { identity = state.identity;
          return turns.some(t => t.id === state.identity.runId && t.lost) ? { recovered: false, reason: "The provider's session is gone." } : { recovered: true, session }; },
      };
    };
    if (shared) await provisionProcessWorkClaims(db);
    const coordinator = shared ? createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => console.error(error) }) : null;
    const forget = coordinator ? registerNativeCommandTopics(db) : null, stopWork = coordinator ? await startCrossProcessWork(db, fixture.current.temporary.connectionString) : null;
    const steering = coordinator ? registerBoardQueuedCommentSteering(db, coordinator) : null;
    await steering?.ready;
    if (coordinator) { registerControllerInstanceDb(db); registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined }); }
    const handover = coordinator ? createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true }) : null;
    if (coordinator) registerRunStartHandover(handover);
    await handover?.ready; await handover?.begin();
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend });
    if (coordinator) {
      const receipts = heartbeat.registerDeferredReceiptWork(coordinator, () => true), dispatch = heartbeat.registerRunDispatchWork(coordinator, () => true);
      const stops = registerNativeCancellationDelivery(db, coordinator, { personStopRunCancellation: heartbeat });
      await receipts.ready; await dispatch.ready; await stops.ready;
      closers.push(async () => { await heartbeat.drainActiveRunExecutions(); await dispatch.stop(); await stops.stop(); await handover?.stop(); await receipts.stop(); registerRunStartHandover(null);
        await steering?.stop(); await stopWork?.(); forget?.(); await coordinator.stop(); resetControllerInstanceLeaseForTests(); });
    }
    const deliver = () => deliverConversationComments(db, issue!, heartbeat.wakeup);
    const labels = new Map<string, string>();
    const send = async (body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body,
        clientRequestId: randomUUID() }).returning();
      labels.set(comment!.id, body);
      await deliver();
      return comment!.id;
    };
    const opening = (run: Run) => run.contextSnapshot?.nativeStatusRetry ? ["AUTO"] :
      ((run.contextSnapshot?.wakeCommentIds ?? []) as string[]).map(id => labels.get(id));
    const state = async () => (await runs()).map(r => [opening(r), r.status, r.errorCode,
      (r.resultJson?.presentationDecision as { chosenSource?: string })?.chosenSource, r.contextSnapshot?.wakeReason]);
    const turn = async (n: number) => {
      await expect.poll(async () => turns[n] ? "started" : await state(), deadline).toEqual("started");
      return turns[n]!;
    };
    const join = async (n: number, body: string, read = true) => {
      const current = await turn(n);
      await expect.poll(async () => (await getNativeSessionSteeringState(current.id)).disposition, deadline).toBe("available");
      const response =
        await web().post(route + "/comments").send({ body, clientRequestId: randomUUID() }).expect(201);
      const id = response.body.id as string;
      labels.set(id, body);
      if (n > 0 && opening((await runs()).find(r => r.id === current.id)!).length > 1) {
        // A new Send during a batch stays queued. Exercise the release contract
        // for an already accepted additional input at the provider receipt boundary.
        const { body: queue } = await web().get(route + "/queued-comments").expect(200);
        expect(queue.steeringDisposition).toBe("unsupported");
        const turnId = current.accept(body);
        const receipt = await createQueuedCommentSteeringAdapter(db).withLockedTarget({
          issue: { id: issueId, companyId }, queueId: queue.queueId, commentId: id, revision: queue.revision,
          actor: { actorType: "user", actorId: userId, agentId: null, runId: null, agentApiKeyId: null },
          targetRunId: current.id,
        }, locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }));
        expect(receipt).not.toBeNull();
      }
      await expect.poll(async () => (await db.select({
        ack: sql<string>`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->${id}::text->>'status'`,
      }).from(heartbeatRuns).where(eq(heartbeatRuns.id, current.id)))[0]?.ack, deadline).toBe("acknowledged");
      expect(current.steers.some(t => t.includes(body))).toBe(true);
      if (read) await current.enter(undefined, id);
      return id;
    };
    const drain = async () => {
      let quietSince = 0;
      await expect.poll(async () => {
        for (const turn of turns) turn.finish("reply");
        if (!heartbeat.getTaskDrainStatus().quiescent) return false;
        const live = (await runs()).filter(r => ["running", "queued"].includes(r.status));
        if (live.some(r => r.status === "queued")) await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        if (live.length) quietSince = 0;
        // The shared queue starts the next turn a moment after the last one has ended.
        else if (shared && Date.now() - (quietSince ||= Date.now()) < 3_000) return false;
        return live.length ? await state() : true;
      }, deadline).toBe(true);
      console.log("turns", JSON.stringify(await state()));
      return (await runs()).filter(r => turns.some(t => t.id === r.id)).map(opening);
    };
    open.push(async () => {
      for (const until = Date.now() + 20_000; Date.now() < until && !heartbeat.getTaskDrainStatus().quiescent; await new Promise(done => setTimeout(done, 50))) for (const turn of turns) turn.finish("silent");
    });
    await send("ALPHA");
    return { turn, join, runs, state, web, route, db, heartbeat, drain, issueId, companyId, agentId, userId, labels,
      backend, deliver, turns, interrupting, hasEnded };
  }


  type Chat = Awaited<ReturnType<typeof chat>>;
  const combined = [["ALPHA"], ["ALPHA", "BETA"]];
  async function broken(read = true, third = false, provider: "codex" | "pi_rpc" = "codex") {
    const f = await chat(provider);
    await f.join(0, "BETA", read);
    if (third) await f.join(0, "LIME");
    (await f.turn(0)).finish("break");
    await f.turn(1);
    return f;
  }
  const replies = (f: Chat) => f.db.select({ id: issueComments.id, runId: issueComments.createdByRunId, body: issueComments.body })
    .from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorAgentId, f.agentId), sql`${issueComments.body} <> 'The Pi run stopped before it completed.'`));
  async function card(f: Chat, n: number, action?: "accept", wake = false) {
    const runId = (await f.turn(n)).id;
    const created = await f.web(runId).post(f.route + "/interactions").send({
      kind: "request_confirmation", idempotencyKey: randomUUID(), title: "Plant now?", summary: "Plant now?",
      continuationPolicy: wake ? "wake_assignee" : "none",
      payload: { version: 1, prompt: "Plant now?", detailsMarkdown: "", acceptLabel: "Yes", rejectLabel: "No",
        rejectRequiresReason: false, supersedeOnUserComment: false },
    });
    expect(created.status).toBe(201);
    const id = created.body.id;
    if (action) await f.web().post(f.route + "/interactions/" + id + "/" + action).send({}).expect(200);
    return id;
  }
  async function readYes(f: Chat, n: number) {
    const runId = (await f.turn(n)).id;
    const id = await card(f, n, "accept", n === 0);
    await f.web(runId).get(f.route + "/interactions").expect(200);
    await expect.poll(async () => (await f.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "interaction.response_read"),
      sql`${heartbeatRunEvents.payload}->>'interactionId' = ${id}`))).length, deadline).toBeGreaterThan(0);
    return id;
  }

  for (const read of [false, true]) it("one reply after a " + (read ? "read" : "still unread") + " steer", async () => {
    const f = await broken(read);
    expect(await f.drain()).toEqual(combined);
    expect(await replies(f)).toEqual([expect.objectContaining({ runId: (await f.turn(1)).id, body: "Planted." })]);
  }, 60_000);

  it("opens with all three messages in send order", async () => {
    const f = await broken(true, true);
    expect(await f.drain()).toEqual([["ALPHA"], ["ALPHA", "BETA", "LIME"]]);
    expect(await replies(f)).toHaveLength(1);
  }, 60_000);

  it("carries every opening when that reply breaks off with another steer", async () => {
    const f = await broken();
    await f.join(1, "LIME");
    (await f.turn(1)).finish("break");
    const starts = await f.drain();
    expect(starts.slice(0, 2)).toEqual(combined);
    const third = starts.findIndex(ids => ids.includes("LIME"));
    expect(starts[third]).toEqual(["ALPHA", "BETA", "LIME"]);
    expect(await replies(f)).toContainEqual(expect.objectContaining({ runId: f.turns[third]!.id, body: "Planted." }));
    expect(starts.filter(input => input[0] === "AUTO")).toHaveLength(1);
  }, 60_000);

  for (const end of ["break", "silent"] as const) it("still answers after the next turn ends: " + end, async () => {
    const f = await broken();
    (await f.turn(1)).finish(end);
    const starts = await f.drain();
    expect(starts).toContainEqual(["AUTO"]);
    expect((await f.runs()).find(r => r.id === f.turns[1]!.id)?.status).toBe(end === "break" ? "failed" : "succeeded");
    expect(await replies(f)).toContainEqual(expect.objectContaining({ body: "Planted." }));
  }, 60_000);

  for (const line of [false, true]) for (const action of ["accept", "reject", "dismiss"] as const) {
    it("does not count " + (line ? "a line and a card: " : "just a card: ") + action, async () => {
      const f = await broken();
      const turn = await f.turn(1);
      const free = await reserveSlot(f);
      const id = await card(f, 1);
      turn.finish(line ? "prose" : "silent");
      await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
      const note = (await f.runs()).find(r => r.id === turn.id)?.resultJson?.presentationDecision;
      expect(note).toMatchObject({ chosenSource: "none", commentId: null });
      await f.web().post(f.route + "/interactions/" + id + "/" + action).send({}).expect(200);
      await free();
      const starts = await f.drain();
      expect(starts).toContainEqual(["AUTO"]);
      expect((await f.runs()).find(r => r.id === turn.id)?.status).toBe("succeeded");
      expect(await replies(f)).toContainEqual(expect.objectContaining({ body: "Planted." }));
    }, 60_000);
  }

  it("does not retire work when the next turn reads a fresh yes and only says thanks", async () => {
    const f = await broken();
    const id = await readYes(f, 1);
    (await f.turn(1)).finish("thanks");
    await f.drain();
    const work = (await f.runs()).filter(r => r.status === "succeeded" &&
      (r.contextSnapshot?.nativeStatusRetry || r.contextSnapshot?.interactionId === id));
    expect((await replies(f)).some(c => c.body === "Planted." && work.some(r => r.id === c.runId))).toBe(true);
  }, 60_000);

  it("does the accepted work as well as the messages if the first turn read the yes", async () => {
    const f = await chat();
    await readYes(f, 0);
    await f.join(0, "BETA");
    (await f.turn(0)).finish("break");
    const starts = await f.drain();
    expect(starts).toContainEqual(["AUTO"]);
    expect(starts.slice(1).flat()).toContain("BETA");
    const answered = new Set((await replies(f)).filter(c => c.body === "Planted.").map(c => c.runId));
    expect(f.turns.slice(1).filter(t => answered.has(t.id)).length).toBeGreaterThanOrEqual(2);
  }, 60_000);

  it("keeps the retry when a turn in between read the accepted card and did only its own part", async () => {
    const f = await chat();
    const question = await ask(f, 0), yes = await card(f, 0, undefined, true);
    (await f.turn(0)).finish("reply");
    await expect.poll(async () => (await f.runs())[0]!.status, deadline).toBe("succeeded");
    const later = await f.web().post(f.route + "/comments").send({ body: "LIME", clientRequestId: randomUUID() }).expect(201);
    f.labels.set(later.body.id, "LIME");
    await f.deliver();
    await f.turn(1);
    await f.web().post(f.route + "/interactions/" + question + "/respond").send({ answers: [{ questionId: "bed", optionIds: ["north"] }] }).expect(200);
    await f.web().post(f.route + "/interactions/" + yes + "/accept").send({}).expect(200);
    await f.join(1, "BETA");
    (await f.turn(1)).finish("break");
    // He wrote LIME before he answered: it comes back in front of the answer, with BETA. Their reply alone must not retire the retry, as the answer's turn still has to come.
    (await f.turn(2)).finish("reply");
    const own = await f.turn(3);
    expect((await f.runs()).find(r => r.id === own.id)?.contextSnapshot?.interactionId).toBe(question);
    await f.web(own.id).get(f.route + "/interactions").expect(200);
    await expect.poll(async () => (await f.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, own.id), eq(heartbeatRunEvents.eventType, "interaction.response_read"),
      sql`${heartbeatRunEvents.payload}->>'interactionId' = ${yes}`))).length, deadline).toBeGreaterThan(0);
    own.finish("thanks");
    const starts = await f.drain();
    expect(starts[2]).toEqual(["LIME", "BETA"]);
    expect(starts.slice(4), "the retry stays for the accepted work").toEqual([["AUTO"]]);
  }, 90_000);

  it("does not start anything else after Stop", async () => {
    const f = await broken();
    const runId = (await f.turn(1)).id;
    await f.web().post("/api/heartbeat-runs/" + runId + "/cancel").send({}).expect(200);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await f.drain()).toHaveLength(2);
    expect((await f.runs()).find(r => r.id === runId)?.status).toBe("cancelled");
  }, 60_000);

  // One server only: with several, the Stop is recorded at once and the retry ends with it.
  it.skipIf(shared)("waits a minute, not for good, for a Stop that missed the turn and whose outcome was never saved", async () => {
    const f = await broken(true, false, "pi_rpc");
    const turn = await f.turn(1);
    await expect.poll(async () => (await getNativeSessionSteeringState(turn.id)).disposition, deadline).toBe("available");
    await f.db.execute(sql.raw(`create function lose_stop() returns trigger language plpgsql as $$
      begin
        if old.id = '${turn.id}' and old.result_json#>>'{personStop,pending,0}' is not null
          and new.result_json#>>'{personStop,pending,0}' is null then raise exception 'the outcome of the Stop is not saved'; end if;
        return new;
      end $$;
      create trigger lose_stop before update on heartbeat_runs for each row execute function lose_stop()`));
    const stop = f.web().post("/api/heartbeat-runs/" + turn.id + "/cancel").send({}).then(response => response.status);
    await f.interrupting.promise;
    turn.finish("silent");
    await expect.poll(async () => (await f.runs()).find(r => r.id === turn.id)?.status, deadline).toBe("succeeded");
    f.hasEnded.resolve();
    expect(await stop).toBe(200);
    await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
    const other = heartbeatService(createDb(fixture.current.temporary.connectionString), { nativeSessionBackendFactory: f.backend });
    const pass = async () => {
      await other.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      await other.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    };
    await pass();
    expect(f.turns).toHaveLength(2);
    // The minute goes by.
    await f.db.update(heartbeatRuns).set({ finishedAt: sql`${heartbeatRuns.finishedAt} - interval '61 seconds'` }).where(eq(heartbeatRuns.id, turn.id));
    await pass();
    (await f.turn(2)).finish("reply");
    await expect.poll(() => other.getTaskDrainStatus().quiescent, deadline).toBe(true);
    expect((await f.runs()).find(r => r.id === f.turns[2]!.id)?.contextSnapshot?.nativeStatusRetry).toBeTruthy();
    expect(await replies(f)).toEqual([expect.objectContaining({ runId: f.turns[2]!.id, body: "Planted." })]);
  }, 90_000);

  it("keeps the first message on the shared request when the turn in front of it loses its session", async () => {
    const f = await chat();
    const nova = await f.web().post(f.route + "/comments").send({ body: "NOVA", clientRequestId: randomUUID(),
      chatDelivery: { mode: "queue", runId: (await f.turn(0)).id } }).expect(201);
    f.labels.set(nova.body.id, "NOVA");
    await f.join(0, "BETA");
    // The person puts NOVA first in the line, or the messages of the broken turn would go before it.
    await f.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{_paperclipDispatchSlot}',
      jsonb_build_array(0, ${agentWakeupRequests.id}::text))` }).where(eq(agentWakeupRequests.idempotencyKey, "conversation-comment:" + nova.body.id));
    (await f.turn(0)).finish("break");
    const front = await f.turn(1);
    await withdrawRetry(f);
    front.finish("lost");
    await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
    // Recovery gives the lost session up: its hold is settled, and the request waited for exactly that hold.
    await f.db.execute(sql`update native_run_finalizations set phase = 'terminal_failure', next_attempt_at = null where run_id = ${front.id}::uuid`);
    await f.db.execute(sql`update issues set checkout_run_id = null, execution_run_id = null where id = ${f.issueId}::uuid`);
    await f.db.execute(sql`update agent_wakeup_requests wake set payload = jsonb_set(wake.payload, '{executionWait,recoveryActionId}', to_jsonb(hold.id::text))
      from issue_recovery_actions hold where hold.source_issue_id = ${f.issueId}::uuid and wake.agent_id = ${f.agentId}::uuid and wake.payload ? 'executionWait'`);
    await f.db.execute(sql`update issue_recovery_actions set status = 'resolved', outcome = 'restored', resolved_at = now() where source_issue_id = ${f.issueId}::uuid`);
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await f.drain()).toEqual([["ALPHA"], ["NOVA"], ["ALPHA", "BETA"]]);
    expect(await replies(f)).toEqual([expect.objectContaining({ runId: f.turns[2]!.id, body: "Planted." })]);
  }, 60_000);

  it("leaves the first message to the planned retry when the provider was full", async () => {
    const f = await chat();
    await f.join(0, "BETA", false);
    (await f.turn(0)).finish("full");
    await expect.poll(async () => (await f.runs()).map(r => r.status), deadline).toEqual(["failed", "scheduled_retry"]);
    await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
    // The planned time comes.
    await f.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.status, "scheduled_retry"));
    await f.heartbeat.promoteDueScheduledRetries();
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    // The retry goes on with the first turn's work and names no message itself.
    expect(await f.drain()).toEqual([["ALPHA"], [], ["BETA"]]);
    expect((await f.runs())[1]!.retryOfRunId).toBe(f.turns[0]!.id);
  }, 60_000);

  it("leaves each unanswered steer on its own after a successful turn", async () => {
    const f = await chat();
    await f.join(0, "BETA", false);
    await f.join(0, "LIME", false);
    (await f.turn(0)).finish("reply");
    expect(await f.drain()).toEqual([["ALPHA"], ["BETA"], ["LIME"]]);
  }, 60_000);

  it("brings the first message and those that joined back together when the reply ends without a word, in front of one he wrote since", async () => {
    const f = await chat();
    const nova = await f.web().post(f.route + "/comments").send({ body: "NOVA", clientRequestId: randomUUID(),
      chatDelivery: { mode: "queue", runId: (await f.turn(0)).id } }).expect(201);
    f.labels.set(nova.body.id, "NOVA");
    await f.join(0, "BETA");
    await f.join(0, "LIME");
    (await f.turn(0)).finish("silent");
    expect((await f.drain()).filter(opening => opening[0] !== "AUTO")).toEqual([["ALPHA"], ["ALPHA", "BETA", "LIME"], ["NOVA"]]);
  }, 60_000);

  for (const gone of ["ALPHA", "BETA"]) it("lets the person discard " + gone + " while the three wait together", async () => {
    const f = await chat();
    await f.join(0, "BETA");
    await f.join(0, "LIME");
    await f.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    (await f.turn(0)).finish("silent");
    const queue = async () => (await f.web().get(f.route + "/queued-comments").expect(200)).body as
      { queueId: string; revision: string; entries: { comment: { id: string; body: string } }[] };
    await expect.poll(async () => (await queue()).entries?.map(entry => entry.comment.body), deadline).toEqual(["ALPHA", "BETA", "LIME"]);
    await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
    const { queueId, revision, entries } = await queue();
    await f.web().delete(f.route + "/queued-comments/" + entries.find(entry => entry.comment.body === gone)!.comment.id).send({ queueId, revision }).expect(200);
    await f.db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect((await f.drain()).filter(opening => opening[0] !== "AUTO")).toEqual([["ALPHA"], ["ALPHA", "BETA", "LIME"].filter(body => body !== gone)]);
  }, 60_000);

  it("does not put an inbound message on the shared request", async () => {
    const f = await chat();
    await f.join(0, "BETA");
    const id = await f.join(0, "LIME");
    await f.db.update(agentWakeupRequests).set({ idempotencyKey: "chat-inbound:" + id })
      .where(eq(agentWakeupRequests.idempotencyKey, "conversation-comment:" + id));
    (await f.turn(0)).finish("break");
    const starts = await f.drain();
    expect(starts.filter(input => input.includes("LIME"))).toEqual([["LIME"]]);
    expect(starts).toContainEqual(["AUTO"]);
  }, 60_000);

  it("keeps AUTO if one of the steers has no runnable request", async () => {
    const f = await chat();
    await f.join(0, "BETA");
    const id = await f.join(0, "LIME");
    await f.db.update(agentWakeupRequests).set({ status: "completed" })
      .where(eq(agentWakeupRequests.idempotencyKey, "conversation-comment:" + id));
    (await f.turn(0)).finish("break");
    const starts = await f.drain();
    expect(starts).toContainEqual(["AUTO"]);
    expect(starts.slice(1).flat()).toContain("BETA");
  }, 60_000);

  it("another person's message cannot enter the chat", async () => {
    const f = await chat();
    await f.turn(0);
    const other = randomUUID();
    await f.db.insert(authUsers).values({ id: other, name: "Neighbour", email: `${other}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await f.db.insert(companyMemberships).values({ companyId: f.companyId, principalId: other, principalType: "user",
      membershipRole: "owner", status: "active" });
    const response = await f.web(undefined, other).post(f.route + "/comments").send({ body: "LIME", clientRequestId: randomUUID() });
    expect(await f.drain()).toEqual([["ALPHA"]]);
    expect([403, 404]).toContain(response.status);
    expect(await f.db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorUserId, other)))).toHaveLength(0);
  }, 60_000);

  // Keep the single slot occupied while an HTTP worker queues a turn. The
  // test's dispatcher (the one with the provider session) must start it.
  async function reserveSlot(f: Chat) {
    const [other] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      status: "running", startedAt: new Date() }).returning({ id: heartbeatRuns.id });
    return () => f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, other!.id));
  }

  // A dispatch receipt can already have been withdrawn when the next turn starts.
  async function withdrawRetry(f: Chat) {
    const closed = await f.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}->>'retryCause' = 'native_run_failed'`)).returning({ id: agentWakeupRequests.id });
    expect(closed).toHaveLength(1);
  }

  async function ask(f: Chat, n = 1) {
    const turn = await f.turn(n), idempotencyKey = randomUUID(), callId = randomUUID();
    const options = [{ id: "north", label: "North" }, { id: "south", label: "South" }];
    const response = await f.web(turn.id).post(f.route + "/interactions").send({
      kind: "ask_user_questions", title: "Which bed?", idempotencyKey, continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "bed", prompt: "Which bed?", selectionMode: "single", required: true, options }],
        questionSet: { schema: "paperclip.question_set.v1", questions: [
          { id: "bed", prompt: "Which bed?", required: true, answerMode: "single_select", options },
        ] } },
    }).expect(201);
    // The HTTP route stores the card. Supply the provider tool receipt normally added by the MCP bridge.
    const receipt = { [idempotencyKey]: { operationId: "request_human_input", callId, result: { interaction: { id: response.body.id } } } };
    await f.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || jsonb_build_object('semanticToolReceipts', ${JSON.stringify(receipt)}::jsonb)` }).where(eq(heartbeatRuns.id, turn.id));
    await turn.enter(callId);
    return response.body.id as string;
  }

  for (const auto of [false, true]) {
    for (const action of ["interrupt", "silent", "question"] as const) {
      it(`every opening returns after ${action}, original retry ${auto ? "waiting" : "withdrawn"}`, async () => {
        const f = await broken();
        if (!auto) await withdrawRetry(f);
        const turn = await f.turn(1);
        await f.join(1, "LIME");
        const expected = ["ALPHA", "BETA", "LIME"];
        if (action === "interrupt") {
          const free = await reserveSlot(f);
          const sent = await f.web().post(f.route + "/comments").send({ body: "MINT", clientRequestId: randomUUID(),
            chatDelivery: { mode: "interrupt", runId: turn.id } }).expect(201);
          f.labels.set(sent.body.id, "MINT");
          expected.push("MINT");
          await expect.poll(async () => (await f.runs()).find(r => r.id === turn.id)?.status, deadline).toBe("cancelled");
          await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent || f.turns.length > 2, deadline).toBe(true);
          const [wake] = await f.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, "conversation-comment:" + sent.body.id));
          if (wake) await f.heartbeat.resumeQueuedCommentInterrupt(f.companyId, wake.id, { retryCleanup: true });
          await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
          await free();
        } else if (action === "question") {
          const id = await ask(f);
          turn.finish("silent");
          const before = await f.drain();
          expect.soft(before.slice(2).flat().filter(label => label !== "AUTO")).toEqual([]);
          await f.web().post(f.route + "/interactions/" + id + "/dismiss").send({}).expect(200);
          await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
        } else turn.finish("silent");
        // "Send now" is tried again after 30 seconds if its first try met a taken place.
        await expect.poll(async () => { await f.drain(); if (f.turns.length > 2) return true; await f.heartbeat.resumeQueuedRuns(); return false; },
          { timeout: 60_000, interval: 5_000 }).toBe(true);
        const turns = (await f.drain()).slice(2), later = turns.flat().filter(label => label !== "AUTO");
        // The messages that opened the turn together come back together, in the order they were sent.
        expect(turns.filter(opening => opening.includes("ALPHA") || opening.includes("BETA")).map(opening => opening.slice(0, 2))).toEqual([["ALPHA", "BETA"]]);
        // So does what joined them, unless the turn's own question held it: the person's answer to that is newer.
        if (action !== "question") expect(turns.filter(opening => opening.includes("LIME"))).toEqual([["ALPHA", "BETA", "LIME"]]);
        expect(later.sort()).toEqual(expected.sort());
      }, 150_000);
    }
  }

  // ALPHA and BETA opened the turn together, NOVA waits behind it. The turn asks and ends without a word, and its question is closed by the real route.
  for (const auto of [false, true]) for (const when of ["before its end", "while the next turn works"]) for (const how of ["withdraw", "skip"]) {
    it(`both openings come back once, in front of NOVA unless she works already: ${how} ${when}, original retry ${auto ? "waiting" : "withdrawn"}`, async () => {
      const f = await broken();
      if (!auto) await withdrawRetry(f);
      const turn = await f.turn(1), early = when === "before its end";
      const id = await ask(f);
      const nova = await f.web().post(f.route + "/comments").send({ body: "NOVA", clientRequestId: randomUUID(), chatDelivery: { mode: "queue", runId: turn.id } }).expect(201);
      f.labels.set(nova.body.id, "NOVA");
      const close = (by: string) => f.web(how === "withdraw" ? by : undefined).post(f.route + "/interactions/" + id + "/" + how).send({}).expect(200);
      if (early) await close(turn.id);
      turn.finish("silent");
      if (!early) await close((await f.turn(2)).id);
      const later = (await f.drain()).slice(2).filter(opening => opening[0] !== "AUTO");
      // A retry that waits is the next turn itself.
      expect(later).toEqual(early || auto ? [["ALPHA", "BETA"], ["NOVA"]] : [["NOVA"], ["ALPHA", "BETA"]]);
    }, 90_000);
  }

  // ALPHA opens and BETA joins; the agent asks, and the person answers. Nobody writes while the answer's turn works, and it ends without a reply.
  for (const about of ["ALPHA", "BETA"]) for (const then of ["a second question, put away", "a second question, answered", "nothing", "a break"]) {
    it("keeps both messages through the answer to a question about " + about + ", then " + then, async () => {
      const f = await chat("pi_rpc");
      await f.join(0, "BETA");
      const first = await ask(f, 0);
      // The route binds a card to the newest message the model has read. An agent can also ask about the one before.
      if (about === "ALPHA") await f.db.update(issueThreadInteractions).set({ sourceCommentId: [...f.labels].find(([, body]) => body === "ALPHA")![0] }).where(eq(issueThreadInteractions.id, first));
      // The web server's own worker has no scripted provider: it may queue the next turn, not start it.
      const press = async (id: string, button: "respond" | "dismiss") => {
        const free = await reserveSlot(f);
        await f.web().post(f.route + "/interactions/" + id + "/" + button).send(button === "respond" ? { answers: [{ questionId: "bed", optionIds: ["north"] }] } : {}).expect(200);
        if (button === "respond") await questionResponseDeliveryService(f.db, { heartbeat: f.heartbeat }).deliver(id);
        await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
        await free();
        await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      };
      (await f.turn(0)).finish("silent");
      await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
      await press(first, "respond");
      const asks = then.startsWith("a second"), turn = await f.turn(1);
      const second = asks ? await ask(f, 1) : null;
      turn.finish(then === "a break" ? "break" : "silent");
      if (second) {
        await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
        expect(f.turns, "nothing starts while the question waits").toHaveLength(2);
        await press(second, then.endsWith("answered") ? "respond" : "dismiss");
      }
      await f.drain();
      const named = (await f.runs()).filter(run => f.turns.some(t => t.id === run.id)).map(run => [run.contextSnapshot?.interactionId ? "answer" : run.contextSnapshot?.nativeStatusRetry ? "auto" : "turn",
        ...[run.contextSnapshot?.wakeCommentIds, run.contextSnapshot?.carriedQuestionCommentIds].map(ids => (ids as string[] ?? []).map(id => f.labels.get(id)))]);
      const later = named.slice(2), heard = new Set(later.flat(2));
      if (then === "a break") expect(later, "the turn's own retry goes on, and nothing else").toEqual([["auto", [], []]]);
      else if (then.endsWith("answered")) expect([later.length, heard.has("ALPHA"), heard.has("BETA")], "the answer's turn has both").toEqual([1, true, true]);
      else expect(later, "one turn more, in order").toEqual([["turn", ["ALPHA", "BETA"], []]]);
    }, 90_000);
  }

  for (const then of ["put away", "answered", "answered while it still works"]) it("keeps both messages that opened a turn together when its question is " + then, async () => {
    const f = await broken(true, false, "pi_rpc");
    await withdrawRetry(f);
    const id = await ask(f), early = then.endsWith("works"), answers = then.startsWith("answered");
    const end = async () => {
      (await f.turn(1)).finish("silent");
      await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
    };
    if (!early) {
      await end();
      expect(f.turns, "nothing starts while the question waits").toHaveLength(2);
    }
    const free = await reserveSlot(f);
    await f.web().post(f.route + "/interactions/" + id + (answers ? "/respond" : "/dismiss")).send(answers ? { answers: [{ questionId: "bed", optionIds: ["north"] }] } : {}).expect(200);
    if (answers) await questionResponseDeliveryService(f.db, { heartbeat: f.heartbeat }).deliver(id);
    if (early) await end();
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await free();
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await f.drain();
    const later = (await f.runs()).filter(run => f.turns.slice(2).some(t => t.id === run.id)).map(run =>
      [run.contextSnapshot?.wakeCommentIds, run.contextSnapshot?.carriedQuestionCommentIds].flatMap(ids => (ids as string[] ?? []).map(id => f.labels.get(id))));
    if (early) expect([...new Set(later.flat())].sort(), JSON.stringify(later)).toEqual(["ALPHA", "BETA"]);
    else expect(later.map(ids => [...new Set(ids)].sort())).toEqual([["ALPHA", "BETA"]]);
  }, 90_000);

  for (const fails of [false, true]) it("restores only the two joined messages after the daily limit lifts" + (fails ? ", also when the first return fails" : ""), async () => {
    const f = await chat();
    await f.join(0, "BETA", false);
    await f.join(0, "LIME");
    const limit = (maxDailyRuns: number) => f.db.update(agents).set({
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, maxDailyRuns } },
    }).where(eq(agents.id, f.agentId));
    await limit(1);
    if (fails) await f.db.execute(sql.raw(`create sequence first_return;
      create function fail_first_return() returns trigger language plpgsql as $$
      begin
        if old.company_id = '${f.companyId}' and old.idempotency_key like 'conversation-comment:%' and new.idempotency_key is null
          and nextval('first_return') = 1 then raise exception 'the first return of a message fails'; end if;
        return new;
      end $$;
      create trigger fail_first_return before update on agent_wakeup_requests for each row execute function fail_first_return()`));
    (await f.turn(0)).finish("break");
    await f.drain();
    if (fails) expect(await f.db.execute(sql`select is_called as failed from first_return`)).toEqual([{ failed: true }]);
    expect((await f.runs()).some(r => r.errorCode === "heartbeat.daily_run_limit")).toBe(true);
    const owed = await undeliveredConversationComments(f.db, f.companyId, f.issueId);
    await limit(100);
    expect(owed.map(c => c.body)).toEqual(["BETA", "LIME"]);
    await f.deliver();
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect((await f.drain()).slice(1).flat()).toEqual(["BETA", "LIME"]);
  }, 90_000);

  // A committed retry intent held by the dispatcher (or already withdrawn). Do not
  // synthesize the decision, the retry payload or the dispatch receipt.
  async function holdNextIntent(f: Chat, status: "claimed" | "cancelled") {
    await f.db.execute(sql.raw(`create or replace function hold_intent() returns trigger language plpgsql as $$
      begin
        if new.company_id = '${f.companyId}' and new.requested_by_actor_id = 'native-status-committer'
          and new.payload->>'retryCause' = 'native_run_failed' then
          new.status := '${status}'; new.claimed_at := now();
        end if;
        return new;
      end $$;
      create or replace trigger hold_intent before insert on agent_wakeup_requests for each row execute function hold_intent()`));
  }

  it("keeps the first retry when the next failure has no live retry of its own", async () => {
    const f = await broken();
    await holdNextIntent(f, "cancelled");
    (await f.turn(1)).finish("break");
    const starts = await f.drain();
    expect(starts.filter(s => s[0] === "AUTO")).toHaveLength(1);
    expect(await replies(f)).toContainEqual(expect.objectContaining({ body: "Planted." }));
  }, 90_000);


  for (const read of [false, true]) it("an already queued retry yields to the " + (read ? "read" : "unread") + " steer", async () => {
    const f = await chat();
    const id = await f.join(0, "BETA", read);
    const free = await reserveSlot(f);
    // Stage the other possible admission order: dispatch has a queued run before
    // BETA gets its place back. Restore BETA's original slot before either claim.
    const wake = eq(agentWakeupRequests.idempotencyKey, "conversation-comment:" + id);
    await f.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{_paperclipDispatchSlot}',
      jsonb_build_array(extract(epoch from now() + interval '120 seconds')::numeric(20, 6), ${agentWakeupRequests.id}::text))` }).where(wake);
    (await f.turn(0)).finish("break");
    await expect.poll(() => f.heartbeat.getTaskDrainStatus().quiescent, deadline).toBe(true);
    expect.soft((await f.runs()).some(r => r.status === "queued" && r.contextSnapshot?.nativeStatusRetry)).toBe(true);
    await f.db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} - '_paperclipDispatchSlot'` }).where(wake);
    await free();
    const second = heartbeatService(createDb(fixture.current.temporary.connectionString), { nativeSessionBackendFactory: f.backend });
    await Promise.all([f.heartbeat, second].map(h => h.resumeQueuedRunsForAgent(f.companyId, f.agentId)));
    expect(await f.drain()).toEqual(combined);
    expect(await replies(f)).toHaveLength(1);
  }, 90_000);

  it("two dispatchers asking for the same retry produce one fallback", async () => {
    const f = await chat();
    await f.join(0, "BETA", false);
    await holdNextIntent(f, "claimed");
    (await f.turn(0)).finish("break");
    const second = await f.turn(1);
    const intents = await f.db.update(agentWakeupRequests).set({ status: "queued", claimedAt: null }).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      eq(agentWakeupRequests.status, "claimed"))).returning({ id: agentWakeupRequests.id });
    expect(intents).toHaveLength(1);
    const other = heartbeatService(createDb(fixture.current.temporary.connectionString), { nativeSessionBackendFactory: f.backend });
    await Promise.all([f.heartbeat, other].map(h => h.dispatchPendingNativeStatusWakeups({ companyId: f.companyId })));
    second.finish("silent");
    const starts = await f.drain();
    expect(starts.filter(s => s[0] === "AUTO")).toHaveLength(1);
    expect(starts.slice(0, 2)).toEqual(combined);
  }, 90_000);

  it("draining during a 1.5 second presentation gap still produces just one reply", async () => {
    const f = await broken();
    const second = await f.turn(1);
    // Hold only this note. Cross the clock gap while the actual write is waiting
    // for our lock; the test synchronizes on the writer, not on a timer.
    await f.db.execute(sql.raw(`create function hold_note() returns trigger language plpgsql as $$
      begin
        if new.id = '${second.id}' and new.result_json ? 'presentationDecision' and
          not coalesce(old.result_json ? 'presentationDecision',false) then perform pg_advisory_xact_lock(79462); end if;
        return new;
      end $$;
      create trigger hold_note before update on heartbeat_runs for each row execute function hold_note()`));
    const other = heartbeatService(createDb(fixture.current.temporary.connectionString), { nativeSessionBackendFactory: f.backend });
    await f.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(79462)`);
      second.finish("reply");
      await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks where locktype='advisory' and objid=79462 and not granted`)).length,
        deadline).toBeGreaterThan(0);
      const ended = (await f.runs()).find(r => r.id === second.id)!;
      expect(ended.status).toBe("succeeded");
      expect(ended.resultJson?.presentationDecision).toBeUndefined();
      vi.setSystemTime(ended.finishedAt!.getTime() + 1500);
      try {
        await other.resumeDeferredExecutionReceipts({ companyId: f.companyId });
        await other.resumeQueuedRunsForAgent(f.companyId, f.agentId);
        expect(f.turns).toHaveLength(2);
      } finally { vi.useRealTimers(); }
    });
    expect(await f.drain()).toEqual(combined);
    expect(await replies(f)).toHaveLength(1);
  }, 90_000);
});
