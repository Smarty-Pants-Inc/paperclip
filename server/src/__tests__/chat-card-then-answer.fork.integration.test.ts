// Fork: in a chat, a card of the agent stops its turn at once, a question as well as a card that asks for permission. What the
// agent wrote before the card is shown, and every message it read is answered once.
// Real PostgreSQL, the real heartbeat service, executor, steering worker, card tool, answer route service and run end. Only the
// provider session is a stand-in: it records what Pi's driver records, and stops when it is cancelled. Cross-process work is ON.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import { tmpdir } from "node:os";
import request from "supertest";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions,
  issues, nativeRunFinalizations, provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { reconsiderQueuedCommentSteering, registerBoardQueuedCommentSteering } from "../modules/wake-queue/index.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../services/controller-instance-lease.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { unansweredHandedInputs } from "../services/conversation-owed-input.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { registerNativeCommandTopics } from "../services/native-runtime/native-command-delivery.js";
import { closeIdleWarmNativeSessionsForRestart, getNativeSessionSteeringState } from "../services/native-runtime/native-session-executor.js";
import { returnQueuedStopInput } from "../services/person-stop-before-turn.js";
import { reconcileSafeNativeReplacements } from "../services/native-runtime/native-safe-replacement.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "./helpers/native-restart.js";

// The routes make heartbeat services of their own, and one of them may take a waiting run before this test's service does. Each gets the stand-in too:
// without it such a run goes to the real Runner and falls (assigned_mcp_gateway_unavailable).
const standIn = vi.hoisted(() => ({ factory: undefined as unknown }));
vi.mock("../services/heartbeat.js", async load => {
  const real = await load<typeof import("../services/heartbeat.js")>();
  return { ...real, heartbeatService: (...[db, options]: Parameters<typeof real.heartbeatService>) => real.heartbeatService(db,
    { nativeSessionBackendFactory: standIn.factory as never, ...options }) };
});

// What another server does between the look at a task and the start that rests on it.
const between = vi.hoisted(() => ({ look: null as null | ((db: unknown) => Promise<void>) }));
vi.mock("../services/person-answer-start.fork.js", async load => {
  const real = await load<typeof import("../services/person-answer-start.fork.js")>();
  return { ...real, startsLikeMessage: async (...input: Parameters<typeof real.startsLikeMessage>) => { const seen = await real.startsLikeMessage(...input); await between.look?.(input[0]); return seen; } };
});

// The provider that has no sandbox to give: a start waits for its word, and then it says no, as often as it is told to.
const sandboxes = vi.hoisted(() => ({ asked: 0, refuses: 0, says: null as null | Promise<void> }));
vi.mock("../services/environment-run-orchestrator.js", async load => {
  const real = await load<typeof import("../services/environment-run-orchestrator.js")>();
  const { EnvironmentProviderUnavailableError } = await import("../services/environment-provider-unavailable-error.js");
  return { ...real, environmentRunOrchestrator: (...input: Parameters<typeof real.environmentRunOrchestrator>) => {
    const orchestrator = real.environmentRunOrchestrator(...input);
    return { ...orchestrator, acquireForRun: async (...order: Parameters<typeof orchestrator.acquireForRun>) => {
      if (sandboxes.refuses > 0 || sandboxes.says) { sandboxes.asked++; await sandboxes.says; }
      if (sandboxes.refuses > 0) {
        sandboxes.refuses--;
        throw new EnvironmentProviderUnavailableError({ environmentName: "Sandboxes", driver: "sandbox", evidence: { httpStatus: 503 }, cause: new Error("no sandbox") });
      }
      return orchestrator.acquireForRun(...order);
    } };
  } };
});

type Turn = {
  number: number; runId: string; opening: string;
  /** Words before a tool call (commentary) or the answer at the end (final, naming the messages put in since the last one). */
  comment(text: string): Promise<void>;
  final(text: string): Promise<void>;
  /** A final answer that names no message as answered. */
  aside(text: string): Promise<void>;
  /** Waits for the next message put into this turn and takes it in. */
  read(): Promise<string>;
  card(kind: string, title: string, extra?: Record<string, unknown>, made?: (card: { id: string; instruction?: string }) => unknown): Promise<{ id: string; instruction?: string }>;
  tool(name: string): Promise<void>;
};
class Stopped extends Error {}
/** The turn falls, and says why in the Runner's own events. */
class Fell extends Error { constructor(readonly events: Array<[PrpEvent["eventType"], Record<string, unknown>]>) { super("the turn fell"); } }
const turnFailed = (error: Record<string, unknown>): [PrpEvent["eventType"], Record<string, unknown>] => ["turn.failed", { status: "failed", error }];
/** As the Runner's drivers end a turn that the provider failed: with a result that says so, then the failed turn. */
const failedTurn = (...first: Fell["events"]): Fell["events"] => [...first, ["run.result.proposed", { schema: "paperclip.run_result.v1", summary: "The Codex run failed before it completed.",
  evidence: [], artifacts: [], verification: [], attentionRequests: [{ kind: "review", summary: "Review the stopped run.", ownerClass: "human" }], reportedWorkDisposition: "needs_review",
  completionClaim: { contractRevision: "1", objectiveSatisfied: false, criteria: [{ criterionId: "objective", status: "unknown", evidenceRefs: [] }],
    remainingWork: [{ description: "Continue the task.", blocksCompletion: true }] } }], turnFailed({ code: "turn_failed", message: "the turn failed" })];
const KINDS: Record<string, string> = { questions: "ask_user_questions", confirmation: "request_confirmation", checkbox: "request_checkbox_confirmation", item_verdicts: "request_item_verdicts",
  suggest_tasks: "suggest_tasks" };

describeEmbeddedPostgres("a chat turn that puts up a card (cross-process work ON)", () => {
  const environment = nativeRestartFixture();
  let db: Db & { $client: { end(): Promise<void> } };
  let heartbeat: ReturnType<typeof heartbeatService>;
  let leave: () => Promise<void> = async () => undefined;
  let script: (turn: Turn) => Promise<void>;
  let turns: Array<{ runId: string; opening: string; read: string[]; steps: string[]; cancelled: boolean }>;
  let how: "a script" | "the card tool" = "a script";
  /** Starts that are refused, as they are after the server that held the chat's session has died. */
  let refused = 0;
  /** Saved sessions that the Runner refuses to take on for a new run. */
  let unattachable = 0;
  const userId = "chat-person";

  const refuse = () => { if (refused > 0) { refused--; throw new Error("runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate"); } };
  const refuseAttach = () => { if (unattachable > 0) { unattachable--; throw new Error(`PRP command run.attach failed: ${JSON.stringify({ commandType: "run.attach", status: "failed",
    result: { code: "command_execution_failed", classification: "provider_state_incompatible", message: "run.attach authority changed an immutable session binding" } })}`); } };
  const backend = (execution: Parameters<NonNullable<NonNullable<Parameters<typeof heartbeatService>[1]>["nativeSessionBackendFactory"]>>[0]) => {
    refuse();
    let identity: NativeRunIdentity, sourceInstanceId = "", active: string | null = null;
    let started = Promise.withResolvers<{ turnId: string; text: string }>();
    let inbox: Array<{ id: string; text: string }> = [], arrived = Promise.withResolvers<void>();
    let stopped = Promise.withResolvers<never>(), cancelled = false;
    void stopped.promise.catch(() => undefined);
    const capabilities = { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity, capabilities: async () => capabilities,
      attachRun: async input => { refuseAttach(); identity = input.identity; },
      startTurn: async input => {
        active = randomUUID(); cancelled = false; inbox = [];
        stopped = Promise.withResolvers<never>(); void stopped.promise.catch(() => undefined);
        started.resolve({ turnId: active, text: input.message.text });
        return { turnId: active };
      },
      steer: async input => { inbox.push({ id: input.correlationId!, text: input.message.text }); arrived.resolve(); arrived = Promise.withResolvers<void>(); },
      cancel: () => { cancelled = true; stopped.reject(new Stopped()); return { cleanup: Promise.resolve() }; },
      async *events() {
        const { turnId, text } = await started.promise;
        started = Promise.withResolvers();
        const record = { runId: identity.runId, opening: text, read: [] as string[], steps: [] as string[], cancelled: false };
        const number = turns.push(record);
        const out: PrpEvent[] = []; let more = Promise.withResolvers<void>(), seq = 0, message = 0, done = false, answers: string[] = [];
        const emit = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, itemId?: string) => {
          out.push({ schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId, sourceEventId: `${sourceInstanceId}:${identity.runId}:${++seq}`,
            sourceSeq: seq, runId: identity.runId, normalizedSessionId: identity.sessionId, turnId, schemaVersion: 1, priority: 0,
            emittedAt: new Date().toISOString(), eventType, ...(itemId ? { itemId } : {}),
            payload: itemId ? { ...payload, item: { id: itemId, type: payload.kind, status: "completed" } } : payload } as PrpEvent);
          more.resolve();
        };
        // The events are taken one at a time, as the Runner takes them: what follows waits until the last one was handled.
        let taken = Promise.withResolvers<void>();
        const handled = async () => { while (out.length) await Promise.race([taken.promise, stopped.promise]); if (cancelled) throw new Stopped(); };
        const item = async (payload: Record<string, unknown>, itemId: string) => { emit("item.started", payload, itemId); emit("item.completed", payload, itemId); await handled(); };
        const tool = async <T>(callId: string, work: () => Promise<T>) => {
          record.steps.push(callId.split(":").at(-1)!);
          emit("item.started", { kind: "dynamicToolCall" }, callId); await handled();
          const result = await work();
          emit("item.completed", { kind: "dynamicToolCall", text: "" }, callId); await handled();
          return result;
        };
        const say = async (words: string, payload: Record<string, unknown>) => {
          emit("item.completed", { kind: "agentMessage", text: words, ...payload }, `${turnId}:m${++message}:b1`); await handled();
        };
        const turn: Turn = {
          number, runId: identity.runId, opening: text,
          comment: words => say(words, { channel: "progress", providerPhase: "commentary" }),
          final: words => { const named = answers; answers = []; return say(words, { channel: "final", providerPhase: "final_answer", answers: named }); },
          aside: words => say(words, { channel: "final", providerPhase: "final_answer", answers: [] }),
          read: async () => {
            while (!inbox.length) await Promise.race([arrived.promise, stopped.promise]);
            const next = inbox.shift()!;
            // Pi takes a message in only after it has said that it has it: the server has that word first.
            await waitForCondition("the message to be acknowledged", async () => (await db.select({ ack: sql<string | null>`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->(${next.id}::text)->>'status'` })
              .from(heartbeatRuns).where(eq(heartbeatRuns.id, identity.runId)))[0]?.ack === "acknowledged", 30_000);
            answers.push(next.id); record.read.push(next.id);
            await item({ kind: "userMessage", content: [] }, `${turnId}:input:${next.id}`);
            return next.text;
          },
          tool: name => tool(`${turnId}:${name}`, async () => undefined),
          // A script of the agent raises the card through the API, or the agent calls the card tool.
          card: (kind, title, extra = {}, made) => tool(`${turnId}:card-${randomUUID().slice(0, 8)}`, async () => {
            const callId = `${turnId}:${record.steps.at(-1)!}`;
            const payload = kind === "questions" ? { version: 1, questions: [{ id: "q1", prompt: title, selectionMode: "single", required: true,
              options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } : { version: 1, prompt: title };
            if (how === "the card tool") {
              const authority = new PaperclipRunnerToolAuthority(db, { ...execution.binding, runId: identity.runId });
              try {
                const result = await authority.execute({ tool: "request_human_input", callId, arguments: { idempotencyKey: callId, interactionKind: kind,
                  title, prompt: title, continuationPolicy: "wake_assignee", payload: { ...payload, ...extra } } }) as { interaction: { id: string }; instruction?: string };
                await made?.({ id: result.interaction.id, instruction: result.instruction });
                return { id: result.interaction.id, instruction: result.instruction };
              } finally { authority.close(); }
            }
            const app = express();
            app.use(express.json(), (req, _res, next) => {
              (req as unknown as { actor: unknown }).actor = { type: "agent", agentId: identity.agentId, companyId: identity.companyId, runId: identity.runId, source: "agent_jwt" };
              next();
            });
            app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), errorHandler);
            const response = await request(app).post(`/api/issues/${identity.issueId}/interactions`).send({ kind: KINDS[kind], title, continuationPolicy: "wake_assignee",
              payload: { ...payload, ...extra } });
            if (response.status !== 201) throw new Error(`HTTP ${response.status}: ${JSON.stringify(response.body)}`);
            await made?.(response.body);
            return response.body as { id: string; instruction?: string };
          }),
        };
        const playing = (async () => {
          emit("turn.started", {});
          await item({ kind: "userMessage", content: [] }, `${turnId}:input:opening`);
          await script(turn);
        })().then(() => { emit("turn.completed", { status: "completed" }); }, error => {
          if (error instanceof Fell) { for (const [type, payload] of error.events) emit(type, payload); return; }
          if (!(error instanceof Stopped)) { console.error(error); emit("turn.failed", { error: { code: "script_failed", message: String(error) } }); return; }
          record.cancelled = true;
          out.length = 0;
          emit("turn.cancelled", { status: "cancelled" });
        }).finally(() => { done = true; active = null; more.resolve(); });
        while (true) {
          const next = out[0];
          if (next) { yield next; if (out[0] === next) out.shift(); taken.resolve(); taken = Promise.withResolvers<void>(); continue; }
          if (done) break;
          await more.promise; more = Promise.withResolvers<void>();
        }
        await playing;
      },
      result: async () => null,
      snapshot: async () => ({ backendKind: "mock", sessionId: identity.sessionId, identity, providerSessionId: `provider-${identity.sessionId}`, cursor: null,
        activeTurnId: active, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { stopped.reject(new Stopped()); },
    };
    return {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
        sourceInstanceId = run!.runnerInstanceId!;
        return { kind: "mock", name: "chat-stand-in", version: "1", capabilities, runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async (input: { identity: NativeRunIdentity }) => { identity = input.identity; return session; },
      recoverSession: async (snapshot: { identity: NativeRunIdentity }) => { refuseAttach(); identity = snapshot.identity; return { recovered: true as const, session }; },
    } as unknown as NativeSessionBackend;
  };

  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", undefined);
    turns = []; how = "a script"; refused = 0; unattachable = 0; sandboxes.asked = 0;
    const url = environment.current.temporary.connectionString;
    db = createDb(url, { maxConnections: 12 }) as typeof db;
    await provisionProcessWorkClaims(db);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => console.error(error) });
    const forget = registerNativeCommandTopics(db);
    const stopWork = await startCrossProcessWork(db, url);
    const steering = registerBoardQueuedCommentSteering(db, coordinator);
    await steering.ready;
    // As index.ts starts a server that shares its work with others: its lease, its readiness to start runs, and the queue of runs.
    registerControllerInstanceDb(db);
    registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts);
    await starts.ready; await starts.begin();
    standIn.factory = backend;
    heartbeat = heartbeatService(db);
    // As index.ts does it: saved requests first, then the queued runs.
    const receipts = heartbeat.registerDeferredReceiptWork(coordinator, () => true);
    await receipts.ready;
    const dispatch = heartbeat.registerRunDispatchWork(coordinator, () => true);
    await dispatch.ready;
    leave = async () => {
      await heartbeat.drainActiveRunExecutions();
      await dispatch.stop(); await receipts.stop(); await starts.stop(); registerRunStartHandover(null);
      await steering.stop(); await stopWork(); forget(); await coordinator.stop(); resetControllerInstanceLeaseForTests();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    };
  }, 60_000);
  afterEach(async () => { between.look = null; sandboxes.refuses = 0; sandboxes.says = null; resetProcessRunAdmissionForTests(); await leave(); vi.unstubAllEnvs(); }, 60_000);

  /** The person at the page, through the real routes. */
  const person = () => {
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [environment.current.companyId], source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), agentRoutes(db), errorHandler);
    return request(app);
  };

  async function chat(conversation = true) {
    const { companyId } = environment.current;
    await db.insert(authUsers).values({ id: userId, name: "Robin Example", email: "robin@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" }).onConflictDoNothing();
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Helper ${agentId.slice(0, 6)}`, role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", lifecycleMode: "warm", idleTimeoutMs: 60_000 }, runtimeConfig: {}, permissions: {} });
    const [issue] = await db.insert(issues).values({ companyId, title: "Garden", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId,
      ...(conversation ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) }).returning();
    const f = { companyId, agentId, issueId: issue!.id };
    const send = async (body: string, chatDeliveryIntent: typeof issueComments.$inferInsert.chatDeliveryIntent = null) => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user", authorUserId: userId, body, chatDeliveryIntent }).returning();
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
        idempotencyKey: `conversation-comment:${message!.id}`, payload: { issueId: f.issueId, commentId: message!.id },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, taskKey: f.issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: message!.id, wakeCommentId: message!.id } });
      return message!.id;
    };
    /** Sent while the turn works: the steering worker puts it in. */
    const sendInto = async (body: string) => {
      const id = await send(body);
      const [issueRow] = await db.select({ runId: issues.executionRunId }).from(issues).where(eq(issues.id, f.issueId));
      await waitForCondition("the turn to take messages", async () => (await getNativeSessionSteeringState(issueRow!.runId!)).disposition === "available", 30_000);
      await reconsiderQueuedCommentSteering(db, f);
      return id;
    };
    const answer = async (cardId: string) => {
      const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      await issueThreadInteractionService(db).answerQuestions(task!, cardId, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }, { userId });
      await questionResponseDeliveryService(db, { heartbeat } as never).deliver(cardId);
    };
    const settled = async () => {
      const read = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, error: heartbeatRuns.error, code: heartbeatRuns.errorCode, phase: nativeRunFinalizations.phase,
        failure: nativeRunFinalizations.failureCode, detail: nativeRunFinalizations.failureDetail }).from(heartbeatRuns)
        .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(eq(heartbeatRuns.agentId, agentId));
      let rows: Awaited<ReturnType<typeof read>> = [];
      await waitForCondition("the chat to come to rest", async () => {
        rows = await read();
        return heartbeat.getTaskDrainStatus().quiescent && rows.length > 0 && rows.every(row => !["queued", "running", "scheduled_retry"].includes(row.status) || row.failure !== null);
      }, 40_000).catch(error => { throw new Error(`${(error as Error).message}: ${JSON.stringify({ rows, turns })}`); });
      const bad = rows.filter(row => row.status !== "succeeded");
      if (bad.length) throw new Error(`A run did not succeed: ${JSON.stringify({ bad, turns, events: await db.select({ seq: heartbeatRunEvents.seq, type: heartbeatRunEvents.eventType,
        message: heartbeatRunEvents.message, item: sql`${heartbeatRunEvents.payload}#>>'{prpEvent,itemId}'` }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, bad[0]!.id)).orderBy(asc(heartbeatRunEvents.seq)) }, null, 1)}`);
    };
    /** At rest, whatever the first runs came to. */
    const settledFrom = async (_turn: number) => waitForCondition("the chat to come to rest", async () => heartbeat.getTaskDrainStatus().quiescent && !(await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.agentId, agentId), sql`${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`))).length, 40_000);
    const replies = async () => (await db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, f.issueId),
      eq(issueComments.authorAgentId, agentId))).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.body);
    const cards = async () => (await db.select({ kind: issueThreadInteractions.kind, status: issueThreadInteractions.status }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.issueId, f.issueId)).orderBy(asc(issueThreadInteractions.createdAt)));
    const waiting = async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")))).length;
    const status = async () => (await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId)))[0]!.status;
    /** What stands in the chat, for a case that waits in vain. */
    const dump = async () => JSON.stringify({ status: await status(), turns: turns.map(({ read, steps, cancelled }) => ({ read, steps, cancelled })),
      runs: await db.select({ status: heartbeatRuns.status, code: heartbeatRuns.errorCode, card: sql`${heartbeatRuns.contextSnapshot}->>'interactionStatus'` }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt)),
      wakes: await db.select({ status: agentWakeupRequests.status, key: agentWakeupRequests.idempotencyKey, wait: sql`${agentWakeupRequests.payload}->'executionWait'` }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.agentId, agentId)) }, null, 1);
    /** The server has put it on todo: the state and its row in the log, in one transaction. After a fall the row names the state, after a rescue of the task's files only the rescue. */
    const lifted = (action = "issue.updated") => db.transaction(async tx => {
      await tx.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
      await tx.insert(activityLog).values({ companyId, actorType: "system", actorId: "task-recovery", action, entityType: "issue", entityId: f.issueId, details: action === "issue.updated" ? { status: "todo", reason: "continuation_queued" } : {} });
    });
    /** Every run has ended, in whatever way. */
    const ended = async () => waitForCondition("every run to end", async () => {
      const rows = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      return heartbeat.getTaskDrainStatus().quiescent && rows.length > 0 && rows.every(row => !["queued", "running", "scheduled_retry"].includes(row.status));
    }, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await dump()}`); });
    const reply = async (words: string) => waitForCondition("the reply", async () => (await replies()).includes(words), 40_000)
      .catch(async error => { throw new Error(`${(error as Error).message}: ${await dump()}`); });
    return { ...f, send, sendInto, answer, settled, settledFrom, replies, cards, waiting, status, ended, reply, dump, lifted };
  }

  it.each(["a script", "the card tool"] as const)("the agent asks a question by %s: its turn stops there, what it wrote before is shown, and the person's answer starts the next one", async by => {
    how = by;
    const f = await chat();
    let after = false, cardId = "", instruction: string | undefined;
    script = async turn => {
      if (turn.number > 1) { await turn.final("Blue it is."); return; }
      await turn.comment("Beans go in the north bed.");
      await turn.card("questions", "Which colour?", {}, card => { cardId = card.id; instruction = card.instruction; });
      after = true;
      await turn.final("I asked you about the colour.");
    };
    const asked = await f.send("Where do the beans go?");
    await f.settled();
    expect({ after, instruction, turns: turns.map(turn => turn.cancelled), replies: await f.replies(), cards: await f.cards(), waiting: await f.waiting() }).toEqual({
      after: false, instruction: undefined, turns: [true], replies: ["Beans go in the north bed."], cards: [{ kind: "ask_user_questions", status: "pending" }], waiting: 0 });
    await f.answer(cardId);
    await f.settled();
    expect({ turns: turns.length, heard: turns[1]!.opening.includes("Blue"), last: (await f.replies()).at(-1), waiting: await f.waiting(),
      unanswered: await unansweredHandedInputs(db, f.companyId, f.issueId, [asked]) }).toEqual({ turns: 2, heard: true, last: "Blue it is.", waiting: 0, unanswered: [] });
  }, 120_000);

  // The setting says whether an answer that the agent had finished before its card is shown beside it. Without it, the next turn answers both.
  it.each(["shown", "not shown"] as const)("a turn that answers, reads a message and then asks (an answer before a card is %s): what has no answer in the chat waits on the card for the next turn", async before => {
    if (before === "shown") vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", "true");
    const f = await chat(), shown = before === "shown" ? ["Beans go in the north bed."] : [];
    const asked = Promise.withResolvers<void>();
    script = async turn => {
      if (turn.number > 1) { await turn.final("Beans north, peas south, in blue."); return; }
      await turn.final("Beans go in the north bed.");
      asked.resolve();
      await turn.read();
      await turn.card("questions", "Which colour?");
    };
    const first = await f.send("Where do the beans go?");
    await asked.promise;
    const second = await f.sendInto("And the peas?");
    await f.settled();
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turns[0]!.runId));
    expect({ turns: turns.map(turn => turn.cancelled), replies: await f.replies(), held: Object.keys((run!.result?.cardHolds ?? {}) as object).toSorted(), waiting: await f.waiting() }).toEqual({
      turns: [true], replies: shown, held: (shown.length ? [second] : [first, second]).toSorted(), waiting: 0 });
    const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await f.answer(card!.id);
    await f.settled();
    expect({ turns: turns.length, replies: await f.replies(), unanswered: await unansweredHandedInputs(db, f.companyId, f.issueId, [first, second]) }).toEqual({
      turns: 2, replies: [...shown, "Beans north, peas south, in blue."], unanswered: [] });
  }, 120_000);

  it.each(["before the question has stopped the turn", "as the question stops the turn"] as const)("the person's answer that comes %s is used exactly once, in the next turn", async when => {
    const f = await chat(), early = when === "before the question has stopped the turn";
    let cardId = "";
    script = async turn => {
      if (turn.number > 1) { await turn.final("Blue it is."); return; }
      await turn.card("questions", "Which colour?", {}, async card => { cardId = card.id; if (early) await f.answer(cardId); });
      await turn.final("Beans go in the north bed.");
    };
    await f.send("Where do the beans go?");
    await waitForCondition("the first turn", () => early ? Boolean(cardId) : Boolean(turns[0]?.cancelled), 30_000);
    if (!early) await f.answer(cardId);
    await f.reply("Blue it is.");
    await f.settled();
    // With the answer there first nothing is open any more, so that turn has nothing to stop for.
    expect({ turns: turns.map(turn => turn.cancelled), heard: turns.map(turn => turn.opening.includes("Blue")), replies: await f.replies(), cards: (await f.cards()).map(card => card.status), waiting: await f.waiting() }).toEqual({
      turns: [!early, false], heard: [false, true], replies: early ? ["Beans go in the north bed.", "Blue it is."] : ["Blue it is."], cards: ["answered"], waiting: 0 });
  }, 120_000);

  // The person answers the card before the server has stopped the turn for it: that turn works on, and the person goes on writing.
  // On a busy server the answer is posted some seconds after the run has ended. What looks for unanswered messages in between must not find any.
  it.each([["a script", "at once"], ["the card tool", "at once"], ["a script", "three seconds late"], ["the card tool", "three seconds late"]] as const)(
    "the person answers a card (%s) while its turn works, messages go in before and after, and the turn ends well (its answer posted %s): one answer for all, then one turn for the card", async (by, posted) => {
    how = by;
    const f = await chat();
    if (posted !== "at once") await db.execute(sql.raw(`create or replace function late_post() returns trigger language plpgsql as $$begin
      if new.issue_id = '${f.issueId}' and new.author_agent_id is not null then perform pg_sleep(3); end if; return new; end$$;
      create or replace trigger late_post before insert on issue_comments for each row execute function late_post()`));
    const asked = Promise.withResolvers<void>(), answered = Promise.withResolvers<void>(), openings: string[] = [];
    script = async turn => {
      openings.push(turn.opening);
      if (turn.number > 1) { await turn.final("Blue it is."); return; }
      asked.resolve();
      try {
        await turn.read();
        await turn.card("questions", "Which colour?", {}, card => f.answer(card.id));
      } finally { answered.resolve(); }
      await turn.read();
      await turn.final("Beans north, peas south, water at seven.");
    };
    const first = await f.send("Where do the beans go?");
    await asked.promise;
    const second = await f.sendInto("And the peas?");
    await answered.promise;
    const third = await f.sendInto("And when do I water?");
    await f.settled();
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turns[0]!.runId));
    expect({ turns: turns.map(turn => turn.cancelled), replies: await f.replies(), cards: (await f.cards()).map(card => card.status), waiting: await f.waiting(),
      givenBack: Object.keys((run!.result?.steeredWakeReleases ?? {}) as object).length, unanswered: await unansweredHandedInputs(db, f.companyId, f.issueId, [first, second, third]) }).toEqual({
      turns: [false, false], replies: ["Beans north, peas south, water at seven.", "Blue it is."], cards: ["answered"], waiting: 0, givenBack: 0, unanswered: [] });
    // The second turn is there for the card's answer alone.
    expect(openings[1]).toContain("Blue");
    for (const words of ["Where do the beans go?", "And the peas?", "And when do I water?"]) expect(openings[1], words).not.toContain(words);
  }, 120_000);

  it.each(["confirmation", "checkbox", "item_verdicts", "suggest_tasks"])("a card that is no question (%s) stops the turn at once, and what was written before it is posted", async kind => {
    const f = await chat();
    let after = false, instruction: string | undefined;
    script = async turn => {
      await turn.comment("The north bed is free. I need your word before I dig.");
      const card = turn.card(kind, "Dig the north bed?", kind === "checkbox" ? { options: [{ id: "a", label: "North" }, { id: "b", label: "South" }] }
        : kind === "item_verdicts" ? { items: [{ id: "a", label: "North" }] } : kind === "suggest_tasks" ? { tasks: [{ clientKey: "dig", title: "Dig the north bed" }] } : {}, made => { instruction = made.instruction; });
      await card;
      after = true;
      await turn.final("I have dug.");
    };
    await f.send("Can you dig the beds?");
    await f.settled();
    expect({ after, turns: turns.map(turn => turn.cancelled), replies: await f.replies(), cards: (await f.cards()).map(card => card.status), waiting: await f.waiting() }).toEqual({
      after: false, turns: [true], replies: ["The north bed is free. I need your word before I dig."], cards: ["pending"], waiting: 0 });
    if (kind !== "suggest_tasks") expect(instruction).toContain("Do nothing under this permission before it is given.");
  }, 120_000);

  it("two question cards in one turn, the first taken back by the script that put it up: the turn stops at the second, and one card waits", async () => {
    const f = await chat();
    script = async turn => {
      await turn.card("questions", "Which colour?", {}, async first => {
        const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
        await issueThreadInteractionService(db).withdrawInteraction(task!, first.id, { reason: "Asked again below." }, { agentId: f.agentId, runId: turn.runId });
      });
      await turn.comment("Beans go in the north bed.");
      await turn.card("questions", "Which colour and which size?");
      await turn.final("One question is open.");
    };
    await f.send("Where do the beans go?");
    await f.settled();
    expect({ turns: turns.map(turn => turn.cancelled), replies: await f.replies(), cards: (await f.cards()).map(card => card.status), waiting: await f.waiting() }).toEqual({
      turns: [true], replies: ["Beans go in the north bed."], cards: ["cancelled", "pending"], waiting: 0 });
  }, 120_000);

  // Only a reply answers what the person wrote. An answer that came during the turn does not: the turn can still fall before its reply.
  it("the person answers the card while the turn runs, and the turn then falls: the messages and the answer come back together, in one turn, once", async () => {
    const f = await chat();
    const asked = Promise.withResolvers<void>(), ended = Promise.withResolvers<void>(), given: string[] = [];
    script = async turn => {
      if (turn.number > 1) { given.push(turn.opening); await turn.final("Beans north, peas south, all in blue."); return; }
      asked.resolve();
      try {
        await turn.read();
        await turn.card("questions", "Which colour?", {}, card => f.answer(card.id));
        await turn.tool("look");
      } finally { ended.resolve(); }
      throw new Error("the provider went away");
    };
    const first = await f.send("Where do the beans go?");
    await asked.promise;
    const second = await f.sendInto("And the peas?");
    await ended.promise;
    await waitForCondition("the reply", async () => (await f.replies()).includes("Beans north, peas south, all in blue."), 90_000);
    expect(given).toHaveLength(1);
    for (const words of ["Where do the beans go?", "And the peas?"]) expect(given[0]!.split(words).length - 1, words).toBeGreaterThan(0);
    expect(given[0]).toContain("Blue");
    expect(await unansweredHandedInputs(db, f.companyId, f.issueId, [first, second])).toEqual([]);
    expect({ turns: turns.length, waiting: await f.waiting() }).toEqual({ turns: 2, waiting: 0 });
  }, 150_000);

  // The person answers while the turn that asked still runs, and it ends without a reply. What it read is then the answer's turn's to reply to, whatever
  // becomes of that turn. `falls`: how many turns after the asking one fall, and what they report as they do.
  const OVERLOADED = failedTurn().with(-1, turnFailed({ codexErrorInfo: "serverOverloaded", message: "overloaded" }));
  const FULL = failedTurn(["harness.diagnostic", { code: "semantic_tool_turn_receipt_limit" }]);
  const LOST: Fell["events"] = [["session.failed", { error: { code: "provider_exited", message: "the provider exited", recoverable: false }, expected: false,
    completedByExitedProcess: false, previousTurnCompleted: false, provider: "codex" }]];
  it.each([
    ["its turn works", { turns: 2 }],
    ["its turn falls", { turns: 3, falls: [failedTurn()] }],
    ["its turn stops at the Runner's receipt limit", { turns: 3, falls: [FULL], newSession: true }],
    ["its turn stops at the Runner's receipt limit, and so does the retry", { turns: 4, falls: [FULL, FULL], newSession: true }],
    ["its model is overloaded", { turns: 3, falls: [OVERLOADED], newSession: true }],
    ["its Runner is lost", { turns: 3, falls: [LOST], newSession: true }],
    ["the Runner refuses the saved session", { turns: 2, unattachable: 1, newSession: true }],
    ["the server cancels its run before it starts", { turns: 2, cancels: "the server" }],
    ["the person stops its run before it starts", { turns: 1, cancels: "the person" }],
    ["the answer comes after it and the answer's turn falls", { turns: 3, falls: [failedTurn()], late: true }],
    ["the answer comes after it and the model is overloaded", { turns: 3, falls: [OVERLOADED], newSession: true, late: true }],
    ["the answer comes after it and the Runner is lost", { turns: 3, falls: [LOST], newSession: true, late: true }],
    ["the answer comes after it and the answer's turn stops at the Runner's receipt limit", { turns: 3, falls: [FULL], newSession: true, late: true }],
    ["the answer comes after it, both messages are very long and the model is overloaded", { turns: 3, falls: [OVERLOADED], newSession: true, late: true, long: true }],
    ["the person writes before the fallen answer's turn is tried again", { turns: 3, falls: [failedTurn()], writes: true }],
  ] as Array<[string, { turns: number; falls?: Array<Fell["events"]>; unattachable?: number; cancels?: "the server" | "the person"; newSession?: true; late?: true;
    long?: true; writes?: true }]>)(
    "the person answers while the asking turn runs, and then %s: each message gets one reply, with the answer", async (_name, plan) => {
    let asking = "";
    const f = await chat();
    const asked = Promise.withResolvers<void>();
    const falls = [...plan.falls ?? []];
    script = async turn => {
      if (turn.number === 1) {
        asked.resolve();
        await turn.read();
        await turn.card("questions", "Which colour?", {}, async card => {
          asking = card.id;
          if (plan.late) return;
          if (plan.cancels) closeProcessRunAdmission();
          unattachable = plan.unattachable ?? 0;
          await f.answer(card.id);
        });
        await turn.aside("I asked you about the colour.");
        return;
      }
      const fall = falls.shift();
      if (fall) throw new Fell(fall);
      await turn.final("Beans north, peas south, all in blue.");
    };
    // Very long: together they are more than a new session's history has room for.
    const filler = plan.long ? ` ${"豆".repeat(3_900)}` : "";
    const first = await f.send(`Where do the beans go?${filler}`);
    await asked.promise;
    const second = await f.sendInto(`And the peas?${filler}`);
    if (plan.writes) {
      await waitForCondition("the answer's turn to fall", async () => turns.length === 2 && heartbeat.getTaskDrainStatus().quiescent, 60_000);
      await f.send("And when do I water?");
    }
    if (plan.late) {
      await f.ended();
      await f.answer(asking);
    }
    const runs = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, card: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'interactionId'` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId)).orderBy(asc(heartbeatRuns.createdAt));
    if (plan.cancels) {
      await waitForCondition("a run waits", async () => (await runs()).some(run => run.status === "queued"), 40_000);
      const [answer, ...others] = (await runs()).filter(run => run.status === "queued");
      if (!answer!.card || others.length) resetProcessRunAdmissionForTests();
      // Only the answer's run waits: what the asking turn read is not sent again beside it.
      expect({ answersTheCard: Boolean(answer!.card), others: others.length }).toEqual({ answersTheCard: true, others: 0 });
      if (plan.cancels === "the server") await heartbeat.cancelRun(answer!.id, "Cancelled by the server");
      else expect((await person().post(`/api/heartbeat-runs/${answer!.id}/cancel`).send({})).status).toBe(200);
      resetProcessRunAdmissionForTests();
      await heartbeat.resumeQueuedRuns();
    }
    // As the server's own passes do: a lost Runner gets its replacement, and a retry that waits comes due.
    const waits = () => db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
    // After the person's Stop, long enough for the server to send something if it were going to.
    const stopped = plan.cancels === "the person", least = Date.now() + (stopped ? 5_000 : 0);
    for (const end = Date.now() + 60_000; (turns.length < plan.turns || Date.now() < least) && Date.now() < end;) {
      await reconcileSafeNativeReplacements(db, new Date(Date.now() + 60_000));
      // Only once nothing runs: a retry made due while the fallen run still holds the task is dropped.
      if ((await waits()).length && heartbeat.getTaskDrainStatus().quiescent) await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
      await new Promise(resolve => setTimeout(resolve, 500));
    }
    await f.ended();
    // A new session knows only what its input says: the last one must have read both messages, or they are gone without a trace.
    if (plan.newSession) for (const words of ["Where do the beans go?", "And the peas?", "Blue"]) expect(turns.at(-1)!.opening, words).toContain(words);
    expect({ turns: turns.length, answerHeard: turns.slice(1).some(turn => turn.opening.includes("Blue")), waiting: await f.waiting(),
      unanswered: (await unansweredHandedInputs(db, f.companyId, f.issueId, [first, second])).length }).toEqual(
      // The person's Stop keeps the answer saved: that one request waits, for their next message.
      { turns: plan.turns, answerHeard: !stopped, waiting: stopped ? 1 : 0, unanswered: stopped ? 2 : 0 });
    if (stopped) {
      await f.send("And when do I water?");
      await f.ended();
      expect({ turns: turns.length, answerHeard: turns.at(-1)!.opening.includes("Blue") }).toEqual({ turns: 2, answerHeard: true });
    }
  }, 150_000);

  it("a turn that writes a note, reads two messages and asks waits on its card with all three messages", async () => {
    const f = await chat();
    const asked = Promise.withResolvers<void>();
    script = async turn => {
      if (turn.number > 1) { await turn.final("Beans north, peas south, water at seven, all in blue."); return; }
      await turn.comment("Let me look at the beds.");
      asked.resolve();
      await turn.read(); await turn.read();
      await turn.card("questions", "Which colour?");
    };
    const first = await f.send("Where do the beans go?");
    await asked.promise;
    const second = await f.sendInto("And the peas?");
    const third = await f.sendInto("And when do I water?");
    await waitForCondition("the card", async () => (await f.cards()).length > 0, 30_000);
    await f.settled();
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turns[0]!.runId));
    const held = Object.keys((run!.result?.cardHolds ?? {}) as object);
    expect({ turns: turns.length, reason: run!.result?.finalizationReasonCode, notes: (await f.replies()).filter(text => text.includes("Let me look")).length <= 1, held: held.toSorted(), waiting: await f.waiting() })
      .toEqual({ turns: 1, reason: "governed_response_waiting", notes: true, held: [first, second, third].toSorted(), waiting: 0 });
    const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await f.answer(card!.id);
    await f.settled();
    expect({ turns: turns.length, replies: (await f.replies()).at(-1), owed: await unansweredHandedInputs(db, f.companyId, f.issueId, [first, second, third]) }).toEqual({ turns: 2,
      replies: "Beans north, peas south, water at seven, all in blue.", owed: [] });
  }, 120_000);

  it("the person answers the card and then stops the turn: the answer waits for their next message and comes with it, and only what waited goes back to the person", async () => {
    const f = await chat();
    let returned: unknown;
    script = async turn => {
      if (turn.number > 1) { await turn.final("Blue it is."); return; }
      await turn.card("questions", "Which colour?", {}, card => f.answer(card.id));
      // As the Stop route does: it writes the press down, gives the waiting messages back, and the turn ends.
      const pressedAt = new Date(Date.now() + 1_000).toISOString();
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ personStop: { requestedAt: pressedAt, userId } })}::jsonb` })
        .where(eq(heartbeatRuns.id, turn.runId));
      await db.transaction(tx => returnQueuedStopInput(tx as never, { id: turn.runId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId }, { userId, pressedAt }));
      const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turn.runId));
      returned = (run!.result?.personStop as { returned?: string[] }).returned ?? [];
      await turn.final("Stopped.");
    };
    await f.send("Where do the beans go?");
    await f.settledFrom(1);
    expect({ returned, turns: turns.length, waiting: await f.waiting() }).toEqual({ returned: [], turns: 1, waiting: 1 });
    // The press above is dated a second ahead, and only a message sent after it brings the answer.
    await waitForCondition("the press to lie behind", async () => (await db.execute<{ over: boolean }>(sql`select bool_and(held_at < now()) as over from issue_question_response_deliveries
      where company_id = ${f.companyId}`))[0]!.over, 5_000);
    await f.send("Go on, please.");
    await waitForCondition("the answer's reply", async () => (await f.replies()).includes("Blue it is."), 40_000);
    await f.settled();
    const opening = turns[1]!.opening;
    expect({ turns: turns.length, answer: opening.includes("Which colour?: Blue"), note: opening.includes("already answered this card") }).toEqual({ turns: 2, answer: true, note: false });
  }, 120_000);

  it.each([["fell", "the answer to its question"], ["fell", "a message"], ["fell", "a cancel of its question and then a message"],
    ["was stopped by the person", "the answer to its question"], ["was stopped by the person", "a message"]] as const)("after a turn %s, %s starts the next turn", async (how, what) => {
    const f = await chat();
    let cardId = "";
    const working = Promise.withResolvers<void>();
    script = async turn => {
      if (turn.number > 1) { await turn.final("Blue it is."); return; }
      if (what !== "a cancel of its question and then a message") await turn.final("Beans go in the north bed.");
      else { working.resolve(); await turn.read(); }
      // It ends inside the script that put the card up, before the card has stopped it.
      await turn.card("questions", "Which colour?", {}, async card => { cardId = card.id; if (how !== "fell") await turn.read(); throw new Error("the provider went away"); });
    };
    await f.send("Where do the beans go?");
    if (what === "a cancel of its question and then a message") { await working.promise; await f.sendInto("And the peas?"); }
    if (how !== "fell") {
      await waitForCondition("the question", () => Boolean(cardId), 30_000);
      const stopped = await person().post(`/api/heartbeat-runs/${turns[0]!.runId}/cancel`).send({});
      expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
    }
    await f.ended();
    if (what === "a message") await f.send("Blue, please.");
    else if (what === "the answer to its question") await f.answer(cardId);
    else {
      const closed = await person().post(`/api/issues/${f.issueId}/interactions/${cardId}/cancel`).send({});
      expect(closed.status, JSON.stringify(closed.body)).toBe(200);
      await f.send("Blue, please.");
    }
    await f.reply("Blue it is.");
    if (what === "a cancel of its question and then a message") {
      // What the fallen turn had read goes out again too, once.
      await waitForCondition("nothing to wait", async () => await f.waiting() === 0 && heartbeat.getTaskDrainStatus().quiescent, 60_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
      const given = turns.slice(1).map(turn => turn.opening).join(" ") + JSON.stringify(turns.slice(1).map(turn => turn.read));
      expect(["Where do the beans go?", "And the peas?", "Blue, please."].filter(words => !given.includes(words))).toEqual([]);
      return;
    }
    expect({ turns: turns.length, given: turns[1]!.opening.includes("Blue"), waiting: await f.waiting() }).toEqual({ turns: 2, given: true, waiting: 0 });
  }, 120_000);

  // A chat can stand on todo: somebody set it there, or a stopped run left it there. Its messages start a turn from there, and so do the ones held on a question.
  it.each([["answers", "after a fall"], ["cancels", "after a fall"], ["answers", "after a rescue"], ["answers", "without a word in the log"]] as const)(
    "in a chat that stands on todo, the messages held on a question get their turn when the person %s it (put there %s)", async (act, put) => {
    const f = await chat(), working = Promise.withResolvers<void>();
    let cardId = "";
    script = async turn => {
      if (turn.number > 1) { await turn.final("North, south, blue."); return; }
      working.resolve();
      await turn.read();
      await turn.card("questions", "Which colour?", {}, card => { cardId = card.id; });
    };
    const asked = [await f.send("Where do the beans go?")];
    await working.promise;
    asked.push(await f.sendInto("And the peas?"));
    await waitForCondition("the question", () => Boolean(cardId), 30_000);
    await f.settled();
    if (put === "without a word in the log") await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    else await f.lifted(put === "after a rescue" ? "issue.workspace_recovered" : undefined);
    if (act === "answers") await f.answer(cardId);
    else expect((await person().post(`/api/issues/${f.issueId}/interactions/${cardId}/cancel`).send({})).status).toBe(200);
    await f.reply("North, south, blue.");
    if (act === "answers") expect(turns[1]!.opening).toContain("Blue");
    else expect(["Where do the beans go?", "And the peas?"].filter(words => !turns[1]!.opening.includes(words))).toEqual([]);
    expect({ turns: turns.length, waiting: await f.waiting(), unanswered: await unansweredHandedInputs(db, f.companyId, f.issueId, asked) }).toEqual({ turns: 2, waiting: 0, unanswered: [] });
  }, 120_000);

  it("a chat that the person blocks after their answer stays blocked, also while the log doesn't say yet who did it; opened again, the agent hears the answer once", async () => {
    const f = await chat(), working = Promise.withResolvers<void>();
    let cardId = "";
    script = async turn => {
      if (turn.number > 1) { await turn.final("North, south, blue."); return; }
      working.resolve();
      await turn.read();
      await turn.card("questions", "Which colour?", {}, card => { cardId = card.id; });
    };
    const asked = [await f.send("Where do the beans go?")];
    await working.promise;
    asked.push(await f.sendInto("And the peas?"));
    await waitForCondition("the question", () => Boolean(cardId), 30_000);
    await f.settled();
    closeProcessRunAdmission();
    await f.answer(cardId);
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(), unblockDescriptor: { owner: "board", action: "Buy the seeds." } }).where(eq(issues.id, f.issueId));
    // The edit's own row comes a second later.
    const row = new Promise(resolve => setTimeout(resolve, 1_000)).then(() => db.insert(activityLog).values({ companyId: f.companyId, actorType: "user", actorId: userId, action: "issue.updated", entityType: "issue", entityId: f.issueId, details: { status: "blocked" } }));
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRuns();
    await row;
    await f.ended();
    expect({ status: await f.status(), turns: turns.length }).toEqual({ status: "blocked", turns: 1 });
    await db.transaction(async tx => {
      await tx.update(issues).set({ status: "in_progress", blockedTransitionAt: null, unblockDescriptor: null }).where(eq(issues.id, f.issueId));
      await tx.insert(activityLog).values({ companyId: f.companyId, actorType: "user", actorId: userId, action: "issue.updated", entityType: "issue", entityId: f.issueId, details: { status: "in_progress" } });
    });
    asked.push(await f.send("Go on."));
    await f.reply("North, south, blue.");
    await f.settledFrom(2);
    expect({ heard: turns.slice(1).filter(turn => turn.opening.includes("Blue")).length, turns: turns.length, waiting: await f.waiting(),
      unanswered: await unansweredHandedInputs(db, f.companyId, f.issueId, asked) }).toEqual({ heard: 1, turns: 2, waiting: 0, unanswered: [] });
  }, 120_000);

  it("a task that a message has opened again takes the answer to its old card, once", async () => {
    const f = await chat(false);
    script = async turn => { await turn.card("questions", turn.number > 1 ? "And which size?" : "Which colour?"); };
    await f.send("Plant the beans.");
    await f.settled();
    const [card] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await db.insert(activityLog).values({ companyId: f.companyId, actorType: "user", actorId: userId, action: "issue.updated", entityType: "issue", entityId: f.issueId, details: { status: "done" } });
    // The path that opens a task again for a message doesn't name the state in the log.
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    await f.answer(card!.id);
    await waitForCondition("the turn with the answer", () => turns.length > 1, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
    await f.ended();
    expect(turns.slice(1).filter(turn => turn.opening.includes("Blue")).length).toBe(1);
  }, 120_000);

  it.each(["yes", "no"] as const)("a %s to a card that asks for permission takes the messages behind it along, also when a later turn has fallen", async word => {
    const f = await chat(), working = Promise.withResolvers<void>();
    let cardId = "";
    script = async turn => {
      if (turn.number > 2) { await turn.final("As you wish."); return; }
      if (turn.number === 2) throw new Error("the provider went away");
      working.resolve();
      await turn.read();
      await turn.card("confirmation", "Dig the north bed?", {}, card => { cardId = card.id; });
    };
    await f.send("Where do the beans go?");
    await working.promise;
    await f.sendInto("And the peas?");
    await f.settled();
    await f.send("Are you there?");
    await waitForCondition("the turn that falls", () => turns.length > 1, 40_000);
    await f.ended();
    const said = await person().post(`/api/issues/${f.issueId}/interactions/${cardId}/${word === "yes" ? "accept" : "reject"}`).send(word === "yes" ? {} : { reason: "Not today." });
    expect(said.status, JSON.stringify(said.body)).toBe(200);
    await f.reply("As you wish.");
    expect(["Where do the beans go?", "And the peas?"].filter(words => !turns[2]!.opening.includes(words))).toEqual([]);
    expect({ turns: turns.length, waiting: await f.waiting() }).toEqual({ turns: 3, waiting: 0 });
  }, 120_000);

  // The later word counts: an answer goes on from wherever the task stands, unless the person has parked the task after it.
  it.each([
    ["a Stop, then the answer", true], ["Blocked, then the answer", true], ["Backlog, then the answer", true],
    ["Backlog, then a message", true], ["Backlog, then the answer, and the task's state moves twice as it starts", true],
    ["the answer, then Blocked", false], ["the answer, then Backlog", false], ["the answer, then Done just as its turn starts", false],
    ["the answer, then Blocked, then the server looks after the task's files", false], ["the answer, then Backlog, then the server looks after the task's files", false],
  ] as const)("on a task: %s", async (order, starts) => {
    const f = await chat(false);
    script = async turn => {
      await turn.card("questions", turn.number > 1 ? "And which size?" : "Which colour?");
    };
    await f.send("Plant the beans.");
    await f.settled();
    const [card] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    const set = async (status: string) => { const done = await person().patch(`/api/issues/${f.issueId}`).send({ status, ...(status === "blocked" ? { unblockDescriptor: { owner: "board", action: "Buy the seeds." } } : {}) }); expect(done.status, JSON.stringify(done.body)).toBe(200); };
    // No run starts meanwhile, so what the person does falls before the answer's own start.
    closeProcessRunAdmission();
    if (order.includes("Done")) await f.lifted();
    if (order === "a Stop, then the answer") {
      await set("in_progress");
      await f.send("And the peas.");
      const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "queued")));
      const stopped = await person().post(`/api/heartbeat-runs/${run!.id}/cancel`).send({});
      expect(stopped.status, JSON.stringify(stopped.body)).toBe(200);
    }
    if (order === "Blocked, then the answer") await set("blocked");
    if (order.startsWith("Backlog, then")) await set("backlog");
    if (order === "Backlog, then a message") {
      expect((await person().post(`/api/issues/${f.issueId}/comments`).send({ body: "Blue, please." })).status).toBe(201);
      // The page's own service, which has no stand-in session, saves the run and only then looks whether runs may start. It has to find
      // that closed: opened in between, it starts the run itself, without the stand-in. So first the saved run, then the end of its wake.
      await waitForCondition("the message's run, left for our service", async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "queued")))).length > 0
        && heartbeat.getTaskDrainStatus().pendingWakes === 0, 30_000);
    } else await f.answer(card!.id);
    if (order.startsWith("the answer, then Blocked")) await set("blocked");
    if (order.startsWith("the answer, then Backlog")) await set("backlog");
    // The server's word about a workspace says nothing about the state.
    if (order.includes("files")) await db.insert(activityLog).values({ companyId: f.companyId, actorType: "system", actorId: "system", action: "issue.workspace_owner_stop_verified", entityType: "issue", entityId: f.issueId, details: {} });
    const parked = order.includes("Done") ? "done" : await f.status();
    let moves = order.includes("moves twice") ? 2 : 0;
    // Not inside the gate's transaction, which holds the task.
    between.look = async seenBy => { if (seenBy === db && moves-- > 0) await db.update(issues).set({ statusVersion: sql`${issues.statusVersion} + 1` }).where(eq(issues.id, f.issueId)); };
    // After the run's own look at the task, before it takes it. The close stands on the task a moment before it stands in the log.
    if (order.includes("Done")) between.look = async seenBy => {
      if (seenBy === db && (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "running")))).length)
        await db.update(issues).set({ status: "done", completedAt: new Date(), statusVersion: sql`${issues.statusVersion} + 1` }).where(and(eq(issues.id, f.issueId), eq(issues.status, "todo")));
    };
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRuns();
    if (starts) {
      await waitForCondition("the turn with the answer", () => turns.length > 1, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
      await f.ended();
      expect({ parked, turns: turns.length, given: turns[1]!.opening.includes("Blue") }).toEqual({ parked: order.startsWith("a Stop") ? "todo" : order.split(",")[0]!.toLowerCase(), turns: 2, given: true });
      return;
    }
    await f.ended();
    expect({ turns: turns.length, status: await f.status() }).toEqual({ turns: 1, status: parked });
  }, 120_000);

  it("answer now on one waiting message: that one alone is answered, the others keep their place and are answered one by one afterwards", async () => {
    const f = await chat();
    const working = Promise.withResolvers<void>(), second = Promise.withResolvers<void>();
    script = async turn => {
      if (turn.number === 1) { working.resolve(); await turn.read(); return; }
      if (turn.number === 2) { await turn.tool("look"); await second.promise; await turn.tool("look-again"); }
      await turn.final(`Answer ${turn.number}.`);
    };
    await f.send("Plan the garden.");
    await working.promise;
    const [running] = await db.select({ runId: issues.executionRunId }).from(issues).where(eq(issues.id, f.issueId));
    const waits: string[] = [];
    for (const body of ["What about the beans?", "And the peas?", "And the water?"]) waits.push(await f.send(body, { mode: "queue", runId: running!.runId, revision: randomUUID(), state: "pending" }));
    const queue = (await person().get(`/api/issues/${f.issueId}/queued-comments`)).body;
    const chosen = queue.entries.find((entry: { comment: { id: string } }) => entry.comment.id === waits[0]).comment;
    // The routes have a service of their own, without the stand-in session: ours starts the run.
    closeProcessRunAdmission();
    const pressed = await person().post(`/api/issues/${f.issueId}/queued-comments/interrupt`).send({ queueId: queue.queueId, revision: queue.revision, targetRunId: running!.runId,
      target: { commentId: chosen.id, revision: chosen.chatDeliveryIntent.revision, targetRunId: running!.runId } });
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRuns();
    await waitForCondition("the reply to the chosen message", () => turns.length > 1, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
    // The queue's worker looks at what still waits, as it does after every step of a turn.
    await waitForCondition("the turn to take messages", async () => (await getNativeSessionSteeringState(turns[1]!.runId)).disposition === "available", 30_000);
    await reconsiderQueuedCommentSteering(db, f);
    second.resolve();
    await f.reply("Answer 4.");
    const asked = (opening: string) => ["the beans?", "the peas?", "the water?"].filter(words => opening.includes(words));
    expect({ openings: turns.slice(1).map(turn => asked(turn.opening)), read: turns.slice(1).map(turn => turn.read), replies: await f.replies(), waiting: await f.waiting() }).toEqual({
      openings: [["the beans?"], ["the peas?"], ["the water?"]], read: [[], [], []], replies: ["Answer 2.", "Answer 3.", "Answer 4."], waiting: 0 });
  }, 120_000);

  it("the start with the person's answer is refused before the provider begins, and the person writes again: the next turn brings the answer and the message", async () => {
    const f = await chat();
    script = async turn => {
      if (turn.number === 1) { await turn.comment("Beans go in the north bed."); await turn.card("questions", "Which colour?"); return; }
      await turn.final("Blue, and peas south.");
    };
    await f.send("Where do the beans go?");
    await f.settled();
    const [card] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await closeIdleWarmNativeSessionsForRestart();
    refused = 1;
    await f.answer(card!.id);
    await waitForCondition("the start to be refused", async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "failed")))).length > 0, 30_000);
    expect(turns).toHaveLength(1);
    await f.send("And the peas?");
    await waitForCondition("the next turn's reply", async () => (await f.replies()).length > 1, 60_000);
    expect(turns).toHaveLength(2);
    expect(turns[1]!.opening).toContain("And the peas?");
    expect(turns[1]!.opening).toContain("Blue");
    // Once: the turn after that has nothing to bring.
    await f.send("And the leeks?");
    await waitForCondition("the third turn's reply", async () => (await f.replies()).length > 2, 60_000);
    expect(turns.map(turn => turn.opening.includes(`"interactionId":"${card!.id}"`))).toEqual([false, true, false]);
    expect(await f.waiting()).toBe(0);
  }, 150_000);

  it.each([["gets one", 0, false], ["gets one at the second try", 1, false], ["gets none, and the person stops it", 9, true]] as const)(
    "a card is answered while the run for a later message waits for a sandbox, and that run %s: the answer is heard, once, never beside another run, and nobody says that the card is open", async (_what, refuses, stop) => {
    const f = await chat();
    script = async turn => {
      if (turn.number === 1) { await turn.comment("Beans go in the north bed."); await turn.card("questions", "Which colour?"); return; }
      await turn.final(`Answer ${turn.number}.`);
    };
    await f.send("Where do the beans go?");
    await f.settled();
    const [card] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    await closeIdleWarmNativeSessionsForRestart();
    const word = Promise.withResolvers<void>(); sandboxes.says = word.promise; sandboxes.refuses = refuses;
    const message = await f.send("And the peas?");
    await waitForCondition("the run to wait for a sandbox", () => sandboxes.asked === 1, 30_000);
    const open = async () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), sql`${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`));
    let most = 0, watching = true;
    const watch = (async () => { while (watching) { most = Math.max(most, (await open()).length); await new Promise(resolve => setTimeout(resolve, 50)); } })();
    const heard = (words: string) => turns.slice(1).filter(turn => turn.opening.includes(words)).length, blue = stop ? "Which colour?: Blue" : `"interactionId":"${card!.id}"`;
    /** The time to the next try is over at once. */
    const tries = async () => { for (const end = Date.now() + 40_000; Date.now() < end;) {
      const rows = await open();
      if (!rows.length && heartbeat.getTaskDrainStatus().quiescent) { await new Promise(resolve => setTimeout(resolve, 1_500)); if (!(await open()).length) return; }
      if (rows.some(row => row.status === "scheduled_retry")) {
        await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
        await heartbeat.promoteDueScheduledRetries(); await heartbeat.resumeQueuedRuns();
      }
      await new Promise(resolve => setTimeout(resolve, 200));
    } };
    try {
      await f.answer(card!.id);
      expect({ runs: (await open()).length, waiting: await f.waiting() }).toEqual({ runs: 1, waiting: 1 });
      if (stop) { const stopped = await person().post(`/api/heartbeat-runs/${(await open())[0]!.id}/cancel`).send({}); expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300); }
      word.resolve(); sandboxes.says = null;
      await tries();
      sandboxes.refuses = 0;
      if (stop) {
        // The stopped answer doesn't go to the agent by itself. It waits for the person's next message.
        expect({ heard: heard(blue), waiting: await f.waiting(), open: await open() }).toEqual({ heard: 0, waiting: 1, open: [] });
        await f.send("Are you there?");
        await tries();
      }
      // A Stop holds the answer until the person's next message. Its receipt closes on the Runner's report of the opening it sent, which this stand-in doesn't give.
      expect({ most, answer: heard(blue), message: stop ? 1 : heard("And the peas?"), waiting: stop ? 0 : await f.waiting(), unanswered: await unansweredHandedInputs(db, f.companyId, f.issueId, stop ? [] : [message]) })
        .toEqual({ most: 1, answer: 1, message: 1, waiting: 0, unanswered: [] });
      // The turn before the answer's own knows of it.
      const told = turns.map(turn => turn.opening.includes("already answered this card") && turn.opening.includes("Which colour?"));
      expect(told).toEqual(stop ? [false, false] : [false, true, false]);
    } finally { watching = false; await watch; }
  }, 150_000);

  it("on a task a question stops the turn at once as well", async () => {
    const f = await chat(false);
    let after = false, instruction: string | undefined;
    script = async turn => { instruction = (await turn.card("questions", "Which colour?")).instruction; after = true; await turn.final("Done."); };
    await f.send("Plant the beans.");
    await f.settled();
    expect({ after, instruction, turns: turns.map(turn => turn.cancelled), cards: (await f.cards()).map(card => card.status) }).toEqual({
      after: false, instruction: undefined, turns: [true], cards: ["pending"] });
  }, 120_000);
});
