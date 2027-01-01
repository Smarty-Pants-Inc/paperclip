// Fork: a chat (or a task) whose agent puts up a card, for tests that press what a person presses. Real PostgreSQL, heartbeat service, executor,
// steering worker, card route, answer routes, Stop route and run end. Only the provider session is a stand-in: it records what Pi's driver
// records, and stops when it is cancelled. Cross-process work is ON, and the agent may write beside its card, as on a server that people use.
import { randomUUID } from "node:crypto";
import { mkdirSync } from "node:fs";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import { tmpdir } from "node:os";
import request from "supertest";
import { afterEach, beforeEach, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions,
  issues, nativeRunFinalizations, provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { approvalRoutes } from "../../routes/approvals.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { reconsiderQueuedCommentSteering, registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../../services/controller-instance-lease.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { issueThreadInteractionService } from "../../services/issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../../services/question-response-delivery.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { closeIdleWarmNativeSessionsForRestart, getNativeSessionSteeringState } from "../../services/native-runtime/native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "../../services/native-runtime/paperclip-runner-tool-authority.js";
import { resetProcessRunAdmissionForTests } from "../../services/heartbeat/run-admission.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";
import { stand } from "./chat-stand-in.fork.js";
import { nativeRestartFixture, waitForCondition } from "./native-restart.js";

export type Turn = {
  number: number; runId: string; opening: string;
  /** Words before a tool call (commentary) or the answer at the end (final, naming the messages put in since the last one). */
  comment(text: string): Promise<void>;
  final(text: string): Promise<void>;
  /** Waits for the next message put into this turn and takes it in. */
  read(): Promise<string>;
  card(kind: string, title: string, extra?: Record<string, unknown>, made?: (card: { id: string; instruction?: string }) => void): Promise<{ id: string; instruction?: string }>;
  tool(name: string): Promise<void>;
  /** Asks for an approval on the task through the API. */
  approval(title: string): Promise<void>;
  /** A question of the model's own program runs out of its live time: the server takes it over as a card, and the program's turn is interrupted. */
  liveQuestionTakenOver(title: string): Promise<void>;
  /** Hands in a report that waits for the answer to this card of its own. */
  waitFor(cardId: string, summary: string): Promise<void>;
  /** Hands in a report that it isn't done yet and goes on in a turn of its own. */
  goOn(summary: string): Promise<void>;
  /** Lists the task's cards through the API, as an agent looks whether the person has answered. */
  look(): Promise<void>;
  /** Hands in the turn's report itself, as the agent does with its finish tool on a task. */
  finish(summary: string): Promise<void>;
};
class Stopped extends Error {}

/** A resumed turn gets the compact form of the same completion contract. */
function contractOf(text: string) {
  const { completionContract, completion } = JSON.parse(text) as {
    completionContract?: { revision: string; criteria: { id: string }[] };
    completion: { revision: string; criterionIds: string[] };
  };
  return completionContract ?? { revision: completion.revision, criteria: completion.criterionIds.map(id => ({ id })) };
}
/** The server marks a stored question for itself (question-answer-mark.fork.ts). Nothing that it hands out shows such a mark: not to the page, not to the agent. */
const noMarks = (where: string, text: string) => { if (/answerStartsTurn|answeredOnPage/.test(text)) throw new Error(`${where} shows the server's own mark: ${text.slice(0, 2_000)}`); };
const withoutMarksInAnswers: express.RequestHandler = (req, res, next) => {
  const json = res.json.bind(res);
  res.json = body => { noMarks(`${req.method} ${req.originalUrl}`, JSON.stringify(body) ?? ""); return json(body); };
  next();
};
const KINDS: Record<string, string> = { questions: "ask_user_questions", confirmation: "request_confirmation", checkbox: "request_checkbox_confirmation", item_verdicts: "request_item_verdicts",
  suggest_tasks: "suggest_tasks" };

/** Call it inside a describe. `play` is what the agent does in each turn. `alone`: a server that shares its work with no other, as a small install runs it. */
export function chatCardTurns({ alone = false } = {}) {
  const environment = nativeRestartFixture();
  let db: Db & { $client: { end(): Promise<void> } };
  let heartbeat: ReturnType<typeof heartbeatService>;
  let leave: () => Promise<void> = async () => undefined;
  let script: (turn: Turn) => Promise<void>;
  let turns: Array<{ runId: string; opening: string; read: string[]; steps: string[]; cancelled: boolean }>;
  let how: "a script" | "the card tool" = "a script";
  /** Starts that are refused, as they are after the server that held the chat's session has died. */
  let refused = 0;
  const userId = "chat-person";

  const refuse = () => { if (refused > 0) { refused--; throw new Error("runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate"); } };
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
      attachRun: async input => { identity = input.identity; },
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
        noMarks("The agent's opening", text);
        const record = { runId: identity.runId, opening: text, read: [] as string[], steps: [] as string[], cancelled: false };
        const number = turns.push(record);
        const out: PrpEvent[] = []; let more = Promise.withResolvers<void>(), seq = 0, message = 0, done = false, answers: string[] = [];
        const emit = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, itemId?: string) => {
          out.push({ schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId, sourceEventId: `${sourceInstanceId}:${identity.runId}:${++seq}`,
            sourceSeq: seq, runId: identity.runId, normalizedSessionId: identity.sessionId, ...(eventType === "turn.submitted" ? {} : { turnId }), schemaVersion: 1, priority: 0,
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
        // The agent's own calls of the API, with its run.
        const api = () => {
          const app = express();
          app.use(withoutMarksInAnswers, express.json(), (req, _res, next) => {
            (req as unknown as { actor: unknown }).actor = { type: "agent", agentId: identity.agentId, companyId: identity.companyId, runId: identity.runId, source: "agent_jwt" };
            next();
          });
          app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), approvalRoutes(db), errorHandler);
          return request(app);
        };
        const turn: Turn = {
          number, runId: identity.runId, opening: text,
          comment: words => say(words, { channel: "progress", providerPhase: "commentary" }),
          final: words => { const named = answers; answers = []; return say(words, { channel: "final", providerPhase: "final_answer", answers: named }); },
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
          approval: title => tool(`${turnId}:approval`, async () => {
            const response = await api().post(`/api/companies/${identity.companyId}/approvals`).send({ type: "request_board_approval", payload: { title, summary: title }, issueIds: [identity.issueId] });
            if (response.status !== 201) throw new Error(`HTTP ${response.status}: ${JSON.stringify(response.body)}`);
          }),
          liveQuestionTakenOver: async title => {
            const requestId = `live-${randomUUID().slice(0, 8)}`, itemId = `${turnId}:${requestId}`;
            emit("runtime_request.expired", { reason: "durable_handoff", replayAllowed: false, requestKind: "runtime", requestType: "input", requestId, adapter: "stand-in",
              request: { schema: "paperclip.runtime_request.v2", requestKind: "runtime", requestId, type: "input", status: "pending", turnId, itemId,
                input: { schema: "paperclip.question_set.v1", title, questions: [{ id: "q1", prompt: title, required: true, answerMode: "single_select", options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } } });
            await handled();
          },
          waitFor: async (cardId, summary) => {
            const contract = contractOf(text), ref = `interaction:${cardId}`;
            emit("run.result.proposed", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary, completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false,
              criteria: contract.criteria.map(({ id }) => ({ criterionId: id, status: "unknown", evidenceRefs: [ref] })), remainingWork: [{ description: "What depends on the answer.", blocksCompletion: true }] },
              evidence: [{ ref }], verification: [], attentionRequests: [], artifacts: [], continuation: { kind: "response_wake", summary: "Go on with the answer.", idempotencyKey: `wait:${cardId}` } });
            await handled();
          },
          goOn: async summary => {
            const contract = contractOf(text);
            emit("run.result.proposed", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary, completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false,
              criteria: contract.criteria.map(({ id }) => ({ criterionId: id, status: "unknown", evidenceRefs: [] })), remainingWork: [{ description: "The rest.", blocksCompletion: true }] },
              evidence: [], verification: [], attentionRequests: [], artifacts: [], continuation: { kind: "same_agent", summary: "Do the rest.", idempotencyKey: `go-on:${turnId}` } });
            await handled();
          },
          look: () => tool(`${turnId}:look`, async () => {
            const response = await api().get(`/api/issues/${identity.issueId}/interactions`);
            if (response.status !== 200) throw new Error(`HTTP ${response.status}: ${JSON.stringify(response.body)}`);
          }),
          finish: async summary => {
            const contract = contractOf(text);
            emit("run.result.proposed", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary, completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
              criteria: contract.criteria.map(({ id }) => ({ criterionId: id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] }, evidence: [], verification: [], attentionRequests: [], artifacts: [] });
            await handled();
          },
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
                made?.({ id: result.interaction.id, instruction: result.instruction });
                return { id: result.interaction.id, instruction: result.instruction };
              } finally { authority.close(); }
            }
            const response = await api().post(`/api/issues/${identity.issueId}/interactions`).send({ kind: KINDS[kind], title, continuationPolicy: "wake_assignee",
              payload: { ...payload, ...extra } });
            if (response.status !== 201) throw new Error(`HTTP ${response.status}: ${JSON.stringify(response.body)}`);
            made?.(response.body);
            return response.body as { id: string; instruction?: string };
          }),
        };
        const playing = (async () => {
          // As the Runner records what it hands to the model. It is read before a person's answer is put into the turn.
          emit("turn.submitted", { text });
          emit("turn.started", {});
          emit("turn.accepted", { turnId });
          await item({ kind: "userMessage", content: [] }, `${turnId}:input:opening`);
          await script(turn);
        })().then(() => { emit("turn.completed", { status: "completed" }); }, error => {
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
      recoverSession: async (snapshot: { identity: NativeRunIdentity }) => { identity = snapshot.identity; return { recovered: true as const, session }; },
    } as unknown as NativeSessionBackend;
  };

  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", alone ? "false" : "true");
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", "true");
    turns = []; how = "a script"; refused = 0;
    // A server has its folder before its first run; without it, the first case that runs would fail at its start.
    mkdirSync(resolvePaperclipInstanceRoot(), { recursive: true });
    const url = environment.current.temporary.connectionString;
    db = createDb(url, { maxConnections: 12 }) as typeof db;
    await provisionProcessWorkClaims(db);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: !alone, canRun: () => true, onError: error => console.error(error) });
    const forget = registerNativeCommandTopics(db);
    const stopWork = alone ? async () => undefined : await startCrossProcessWork(db, url);
    const steering = registerBoardQueuedCommentSteering(db, coordinator);
    await steering.ready;
    // As index.ts starts a server that shares its work with others: its lease, its readiness to start runs, and the queue of runs.
    registerControllerInstanceDb(db);
    registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork: !alone, canDispatch: () => true });
    registerRunStartHandover(starts);
    await starts.ready; await starts.begin();
    stand.backend = backend as never;
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend as never });
    // As app.ts does it: a start that asks for the connected apps fails without it.
    registerAssignedMcpGateway(db, createToolGatewayService(db));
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
  afterEach(async () => { resetProcessRunAdmissionForTests(); await leave(); vi.unstubAllEnvs(); }, 60_000);

  /** The person through the real routes: at a server without sign-in, signed in at the page, here or through the cloud, or with a key of theirs. */
  const person = (as: "local_implicit" | "session" | "board_key" | "cloud_tenant" = "local_implicit") => {
    const app = express();
    app.use(withoutMarksInAnswers, express.json(), (req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [environment.current.companyId], source: as, isInstanceAdmin: true, ...(as === "session" ? { sessionId: "signed-in" } : {}) };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), headlessQueuesEventsRoutes(db, { deploymentMode: "local_trusted" } as never), agentRoutes(db), approvalRoutes(db), errorHandler);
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
    const send = async (body: string, chatDeliveryIntent: typeof issueComments.$inferInsert.chatDeliveryIntent = null, source = "issue.comment") => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user", authorUserId: userId, body, chatDeliveryIntent }).returning();
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
        idempotencyKey: `conversation-comment:${message!.id}`, payload: { issueId: f.issueId, commentId: message!.id },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, taskKey: f.issueId, source, wakeReason: "issue_commented", commentId: message!.id, wakeCommentId: message!.id } });
      return message!.id;
    };
    /** Sent while the turn works: the steering worker puts it in. */
    const sendInto = async (body: string) => {
      const id = await send(body);
      await putIn();
      return id;
    };
    /** Puts what waits for this task into its running turn, as the steering worker does once the turn takes messages. */
    const putIn = async () => {
      const [issueRow] = await db.select({ runId: issues.executionRunId }).from(issues).where(eq(issues.id, f.issueId));
      await waitForCondition("the turn to take messages", async () => (await getNativeSessionSteeringState(issueRow!.runId!)).disposition === "available", 30_000);
      await reconsiderQueuedCommentSteering(db, f);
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
    const dump = async () => JSON.stringify({ status: await status(), replies: await replies(), turns: turns.map(({ read, steps, cancelled }) => ({ read, steps, cancelled })),
      runs: await db.select({ status: heartbeatRuns.status, code: heartbeatRuns.errorCode, error: heartbeatRuns.error, card: sql`${heartbeatRuns.contextSnapshot}->>'interactionStatus'` }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt)),
      wakes: await db.select({ status: agentWakeupRequests.status, key: agentWakeupRequests.idempotencyKey, wait: sql`${agentWakeupRequests.payload}->'executionWait'` }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.agentId, agentId)) }, null, 1);
    /** Every run has ended, in whatever way. */
    const ended = async () => waitForCondition("every run to end", async () => {
      const rows = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      return heartbeat.getTaskDrainStatus().quiescent && rows.length > 0 && rows.every(row => !["queued", "running", "scheduled_retry"].includes(row.status));
    }, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await dump()}`); });
    const reply = async (words: string) => waitForCondition("the reply", async () => (await replies()).includes(words), 40_000)
      .catch(async error => { throw new Error(`${(error as Error).message}: ${await dump()}`); });
    return { ...f, userId, send, sendInto, putIn, answer, settled, settledFrom, replies, cards, waiting, status, ended, reply, dump };
  }

  return { chat, person, play: (agent: typeof script) => { script = agent; }, /** How the agent raises its cards in this test; by a script otherwise. */ askBy: (way: typeof how) => { how = way; }, /** The next starts are refused before the provider begins. */ refuseStarts: (times: number) => { refused = times; },
    turns: () => turns, db: () => db, heartbeat: () => heartbeat };
}
