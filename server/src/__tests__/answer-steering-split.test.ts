// Never-OK guard: a person's answer is never acted on twice (handed to the live run's Pi session more than once,
// or steered into it and then acted on again by its fallback run). Split deployment: PAPERCLIP_CROSS_PROCESS_WORK=true in BOTH processes. A child process is the API role
// (saves the person's answer, owns no run); this process is the controller that executes and owns the live
// run (its boot holds the run's coordinator row; its native steering workers listen on the database).
// The only stand-in is the Pi session boundary: the attached session reports its open turn, and
// steerNativeSession records the input it would hand to Pi (and, when a test says so, what the runner records
// once Pi takes it in).
import { spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agentWakeupRequests, createDb, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { ANSWERS, LIVE_TURN_ID, seedLiveRunWithPendingQuestion } from "./helpers/live-run-answer-fixture.js";

type PiInput = { runId: string; correlationId: string; message: string; expectedTurnId?: string };
const piInput = vi.hoisted(() => [] as PiInput[]);
const pi = vi.hoisted(() => ({ afterSend: undefined as undefined | ((input: PiInput) => Promise<void>) }));
vi.mock("../services/native-runtime/native-session-executor.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  return { ...actual, getNativeSessionSteeringState: async () => ({ disposition: "available", activeTurnId: LIVE_TURN_ID }),
    steerNativeSession: async (input: { runId: string; correlationId: string; message: string; expectedTurnId?: string }) => {
      const sent = { runId: input.runId, correlationId: input.correlationId, message: input.message, expectedTurnId: input.expectedTurnId };
      piInput.push(sent);
      await pi.afterSend?.(sent);
      return { turnId: LIVE_TURN_ID };
    } };
});

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: Db;
let stopController: (() => Promise<void>) | undefined;
const workerErrors: unknown[] = [];

beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
  vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
  database = await startEmbeddedPostgresTestDatabase("answer-steering-split-");
  db = createDb(database.connectionString);
  const { registerNativeCommandTopics } = await import("../services/native-runtime/native-command-delivery.js");
  const { startCrossProcessWork, crossProcessWorkEnabled } = await import("../services/cross-process-work.js");
  const { createDeliveryWorkCoordinator } = await import("../services/delivery-work-coordinator.js");
  const { registerBoardQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
  expect(crossProcessWorkEnabled()).toBe(true);
  const unregister = registerNativeCommandTopics(db);
  const stopWork = await startCrossProcessWork(db, database.connectionString, () => true);
  const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true,
    onError: error => workerErrors.push(error) });
  const steering = registerBoardQueuedCommentSteering(db, coordinator);
  await steering.ready;
  stopController = async () => {
    await steering.stop();
    await coordinator.stop();
    await stopWork();
    unregister();
  };
}, 90_000);

afterAll(async () => {
  await stopController?.();
  await db?.$client.end({ timeout: 1 });
  await database?.cleanup();
  vi.unstubAllEnvs();
});

function startApiProcess() {
  const child = spawn(process.execPath, ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url)),
    fileURLToPath(new URL("./helpers/answer-api-process.ts", import.meta.url))], {
    cwd: fileURLToPath(new URL("../../../", import.meta.url)), stdio: ["ignore", "ignore", "pipe", "ipc"],
    env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "api", HEARTBEAT_SCHEDULER_ENABLED: "false" },
  });
  let diagnostics = "";
  child.stderr!.on("data", bytes => { diagnostics = (diagnostics + String(bytes)).slice(-16_000); });
  const next = (kind: string) => new Promise<Record<string, unknown>>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`api process: no ${kind}: ${diagnostics}`)), 120_000);
    const onMessage = (message: unknown) => {
      const value = message as Record<string, unknown>;
      if (value.kind === "failed") { clearTimeout(timer); reject(new Error(`api process failed: ${String(value.error)}\n${diagnostics}`)); }
      if (value.kind !== kind) return;
      clearTimeout(timer); child.off("message", onMessage); resolve(value);
    };
    child.on("message", onMessage);
    child.once("exit", code => { clearTimeout(timer); reject(new Error(`api process exited ${code}: ${diagnostics}`)); });
  });
  return { child, next };
}

async function stopApiProcess(api: { child: ChildProcess; next: (kind: string) => Promise<Record<string, unknown>> }) {
  const stopped = api.next("stopped").catch(() => undefined);
  api.child.send({ kind: "stop" });
  await stopped;
}

const RUNNABLE = ["deferred_issue_execution", "queued", "claimed", "running"];

/** A person answers the card while the later run on the same task is live in this controller. */
async function answerWhileLive(options: { sourceComment: boolean; apiDelivers: boolean }, check: (seeded: Awaited<
  ReturnType<typeof seedLiveRunWithPendingQuestion>>) => Promise<void>) {
  const seeded = await seedLiveRunWithPendingQuestion(db, { sourceComment: options.sourceComment });
  const { runningProcesses } = await import("../adapters/utils.js");
  const { setNativeExecutionActive } = await import("../services/native-runtime/native-active-runs.js");
  // This controller is executing the live run: its in-memory liveness (heartbeat liveRunExecutions and the
  // native execution set its steering workers read) has it. An inert handle: nothing here may signal any process.
  runningProcesses.set(seeded.liveRunId, { child: { pid: undefined, exitCode: null, signalCode: null, kill: () => false } as never,
    graceSec: 0, processGroupId: null });
  setNativeExecutionActive(seeded.liveRunId, true);
  const api = startApiProcess();
  try {
    const ready = await api.next("ready");
    expect(ready.pid).not.toBe(process.pid);
    const answered = api.next("answered");
    api.child.send({ kind: "answer", connectionString: database.connectionString, deliver: options.apiDelivers,
      issue: { id: seeded.issueId, companyId: seeded.companyId, status: "in_progress" },
      interactionId: seeded.interactionId, userId: seeded.userId, answers: ANSWERS });
    await answered;
    if (!options.apiDelivers) {
      const { heartbeatService } = await import("../services/heartbeat.js");
      const { deliverNativeQuestionResponse } = await import("../services/native-runtime/native-question-bridge.js");
      const { questionResponseDeliveryService } = await import("../services/question-response-delivery.js");
      await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db),
        resolveNativeQuestion: interaction => deliverNativeQuestionResponse(db, interaction) }).deliver(seeded.interactionId);
    }
    await check(seeded);
    expect(workerErrors).toEqual([]);
  } finally {
    runningProcesses.delete(seeded.liveRunId);
    setNativeExecutionActive(seeded.liveRunId, false);
    await stopApiProcess(api);
  }
}

const sentTo = (interactionId: string) => piInput.filter(input => input.correlationId === interactionId);
async function answerWake(companyId: string, interactionId: string) {
  const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.idempotencyKey, `question-response:${interactionId}`)));
  return wake;
}

it.each([
  // The card has no source comment, and the controller's outbox worker delivers the answer
  // the API saved; the controller executes the live run, so its admission holds the answer wake behind it.
  { label: "the controller delivers an answer to a card with no source comment", sourceComment: false, apiDelivers: false },
  // The API process claims the delivery itself; the card's source comment holds the wake behind the live run.
  { label: "the API process delivers an answer to a card with a source comment", sourceComment: true, apiDelivers: true },
  // The API process claims the delivery of an answer to a card with no source comment: the live run executes in
  // the controller, outside the API process's own liveness, and the wake must still be held behind it.
  { label: "the API process delivers an answer to a card with no source comment", sourceComment: false, apiDelivers: true },
])("never acts on a person's answer twice when another process owns the live run: $label", async options => {
  await answerWhileLive(options, async seeded => {
    // The live run gets the answer exactly once: never zero (the person waits for the turn to end), never twice.
    await vi.waitFor(() => expect(sentTo(seeded.interactionId)).toHaveLength(1), { timeout: 20_000, interval: 100 });
    expect(sentTo(seeded.interactionId)[0]).toMatchObject({ runId: seeded.liveRunId, expectedTurnId: LIVE_TURN_ID });
    await vi.waitFor(async () => {
      const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.liveRunId));
      expect(parseAck(run?.result, seeded.interactionId)).toBe("acknowledged");
    }, { timeout: 10_000, interval: 100 });
    // Steered: its fallback wake is spent, or the next run acts on the answer again.
    expect(RUNNABLE).not.toContain((await answerWake(seeded.companyId, seeded.interactionId))?.status);
    // Another owner pass hands nothing more to Pi.
    const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
    await reconsiderQueuedCommentSteering(db, { companyId: seeded.companyId, issueId: seeded.issueId, agentId: seeded.agentId });
    expect(sentTo(seeded.interactionId)).toHaveLength(1);
  });
}, 180_000);

it("never acts on a person's answer twice when Pi took it in but its acknowledgement was lost", async () => {
  // Pi takes the answer in (the runner records the user message in the live turn), then the connection drops
  // before the acknowledgement: the send's outcome stays unknown.
  pi.afterSend = async sent => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, sent.runId));
    const seq = run.nextEventSeq;
    await db.update(heartbeatRuns).set({ nextEventSeq: seq + 1 }).where(eq(heartbeatRuns.id, run.id));
    await db.insert(heartbeatRunEvents).values({ companyId: run.companyId, runId: run.id, agentId: run.agentId, seq,
      eventType: "item.started", sourceInstanceId: run.runnerInstanceId, sourceEventId: `steered-${sent.correlationId}`, sourceSeq: seq,
      payload: { prpEvent: { sourceKind: "runner", runId: run.id, normalizedSessionId: run.nativeSessionId, turnId: sent.expectedTurnId,
        itemId: `${sent.expectedTurnId}:input:${sent.correlationId}`, eventType: "item.started",
        payload: { kind: "userMessage", text: sent.message } } } });
    throw new Error("runner connection closed before the steering acknowledgement");
  };
  try {
    await answerWhileLive({ sourceComment: false, apiDelivers: true }, async seeded => {
      await vi.waitFor(() => expect(sentTo(seeded.interactionId)).toHaveLength(1), { timeout: 20_000, interval: 100 });
      // Another owner pass never resends an answer whose send outcome is unknown.
      const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
      await reconsiderQueuedCommentSteering(db, { companyId: seeded.companyId, issueId: seeded.issueId, agentId: seeded.agentId });
      expect(sentTo(seeded.interactionId)).toHaveLength(1);
      // The live run then succeeds. Its release must see that Pi already took the answer in, so the fallback
      // wake starts no second run on it.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, seeded.liveRunId));
      const wake = await answerWake(seeded.companyId, seeded.interactionId);
      const { hasConsumedInteractionResponse } = await import("../services/queued-interaction-response.js");
      expect(await hasConsumedInteractionResponse(db, { companyId: seeded.companyId, issueId: seeded.issueId,
        runId: seeded.liveRunId, agentId: seeded.agentId, payload: wake.payload ?? {} })).toBe(true);
    });
  } finally {
    pi.afterSend = undefined;
  }
}, 180_000);

function parseAck(result: Record<string, unknown> | null | undefined, id: string) {
  return (result?.queuedSteeringAcknowledgements as Record<string, { status?: string }> | undefined)?.[id]?.status;
}
