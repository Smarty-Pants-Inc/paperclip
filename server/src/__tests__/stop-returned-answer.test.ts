// Never-OK guard: Stop never loses a person's answer that the agent had not read.
// One process is enough: the steer's acknowledgement spends the answer's fallback wake in one process too,
// and Pi's hand-back at Stop is settled by whichever process owns the run.
// Stand-ins: the Pi session boundary (the attached session reports its open turn, and steerNativeSession
// records the input it would hand to Pi), provider work of the next run (held before it starts), and that
// run's end (marked succeeded, then released through the wake queue's own release drain).
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, createDb, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { filterZombieCoalesceTarget } from "../services/heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { ANSWERS, LIVE_TURN_ID, seedLiveRunWithPendingQuestion } from "./helpers/live-run-answer-fixture.js";

const piInput = vi.hoisted(() => [] as Array<{ runId: string; correlationId: string }>);
vi.mock("../services/native-runtime/native-session-executor.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  return { ...actual, getNativeSessionSteeringState: async () => ({ disposition: "available", activeTurnId: LIVE_TURN_ID }),
    steerNativeSession: async (input: { runId: string; correlationId: string }) => {
      piInput.push({ runId: input.runId, correlationId: input.correlationId });
      return { turnId: LIVE_TURN_ID };
    } };
});
// Holds the next run before provider work.
const dispatch = vi.hoisted(() => ({ gate: undefined as Promise<void> | undefined }));
vi.mock("../services/budget-reservations.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/budget-reservations.js")>();
  return { ...actual, reserveRunBudget: async (...args: Parameters<typeof actual.reserveRunBudget>) => {
    await dispatch.gate;
    return actual.reserveRunBudget(...args);
  } };
});

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: Db;

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("stop-returned-answer-");
  db = createDb(database.connectionString);
}, 90_000);

afterAll(async () => {
  await db?.$client.end({ timeout: 1 });
  await database?.cleanup();
});

it("Stop never loses a person's answer that the agent had not read", async () => {
  const seeded = await seedLiveRunWithPendingQuestion(db);
  const answerWakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, seeded.companyId),
    eq(agentWakeupRequests.idempotencyKey, `question-response:${seeded.interactionId}`)));
  const { heartbeatService } = await import("../services/heartbeat.js");

  // The person answers while the task's later run is live; the answer is steered into its open turn.
  const { runningProcesses } = await import("../adapters/utils.js");
  const { setNativeExecutionActive } = await import("../services/native-runtime/native-active-runs.js");
  runningProcesses.set(seeded.liveRunId, { child: { pid: undefined, exitCode: null, signalCode: null, kill: () => false } as never,
    graceSec: 0, processGroupId: null });
  setNativeExecutionActive(seeded.liveRunId, true);
  try {
    const { issueThreadInteractionService } = await import("../services/issue-thread-interactions.js");
    const { deliverNativeQuestionResponse } = await import("../services/native-runtime/native-question-bridge.js");
    const { questionResponseDeliveryService } = await import("../services/question-response-delivery.js");
    const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/index.js");
    await issueThreadInteractionService(db).answerQuestions({ id: seeded.issueId, companyId: seeded.companyId, status: "in_progress" } as never,
      seeded.interactionId, { answers: ANSWERS } as never, { userId: seeded.userId });
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db),
      resolveNativeQuestion: interaction => deliverNativeQuestionResponse(db, interaction) }).deliver(seeded.interactionId);
    await reconsiderQueuedCommentSteering(db, { companyId: seeded.companyId, issueId: seeded.issueId, agentId: seeded.agentId });
  } finally {
    runningProcesses.delete(seeded.liveRunId);
    setNativeExecutionActive(seeded.liveRunId, false);
  }
  const [steered] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.liveRunId));
  expect(piInput.filter(input => input.correlationId === seeded.interactionId)).toHaveLength(1);
  expect((steered!.resultJson?.queuedSteeringAcknowledgements as Record<string, { status?: string }>)[seeded.interactionId]?.status)
    .toBe("acknowledged");
  // The acknowledgement spent the answer's fallback wake.
  expect((await answerWakes()).map(wake => wake.status)).toEqual(["cancelled"]);

  // The person presses Stop before the agent reads the answer (the press is recorded as the Stop route does),
  // and Pi hands the unread answer back (pi_stop_returned_input), once and then as a replayed notice.
  const { returnWakeComments, settleProviderReturnedStopInput } = await import("../services/person-stop-before-turn.js");
  await returnWakeComments(db, steered!, { pressedAt: new Date().toISOString(), userId: seeded.userId });
  for (let notice = 0; notice < 2; notice++) {
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.liveRunId));
    expect(stopped!.resultJson?.personStop).toBeTruthy();
    await settleProviderReturnedStopInput(db, stopped!, [seeded.interactionId]);
  }
  // The stopped turn ends; a person's Stop keeps the task and releases its checkout (native-run-finalizer.ts).
  await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, seeded.liveRunId));
  await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, seeded.issueId));

  // A Stop starts no turn by itself: the person's next message starts the task's next run, and when that
  // run ends the release drain runs the task's waiting work.
  const { instanceSettingsService } = await import("../services/instance-settings.js");
  await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
  await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" } }).where(eq(agents.id, seeded.agentId));
  const [message] = await db.insert(issueComments).values({ companyId: seeded.companyId, issueId: seeded.issueId, authorType: "user",
    authorUserId: seeded.userId, body: "Carry on." }).returning();
  const release = createWakeQueue(db, {
    resolveResponsibleUserId: async () => seeded.userId,
    getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
    resolveSessionBeforeForWakeup: async () => null,
    wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue,
      shouldQueueFollowupForRunningIssueWake },
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  }).releaseIssueExecution;
  const laterRuns = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, seeded.companyId),
    ne(heartbeatRuns.id, seeded.liveRunId), ne(heartbeatRuns.id, seeded.sourceRunId))).orderBy(heartbeatRuns.createdAt);
  const heartbeat = heartbeatService(db);
  let open!: () => void;
  dispatch.gate = new Promise<void>(resolve => { open = resolve; });
  try {
    await heartbeat.wakeup(seeded.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: seeded.userId, payload: { issueId: seeded.issueId, commentId: message!.id },
      contextSnapshot: { issueId: seeded.issueId, taskKey: seeded.issueId, wakeCommentId: message!.id } });
    // Run the task until it has no more work.
    for (let step = 0; step < 4; step++) {
      const next = (await laterRuns()).find(run => ["queued", "running"].includes(run.status));
      if (!next) break;
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: next.startedAt ?? new Date(), finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, next.id));
      await release({ companyId: seeded.companyId, runId: next.id, now: new Date(), suppressImmediateRecovery: true });
    }
  } finally {
    open();
    dispatch.gate = undefined;
    await heartbeat.drainActiveRunExecutions();
  }
  // The answer was acted on exactly once later, and nothing is left that would act on it again.
  const runs = await laterRuns();
  expect(runs.filter(run => run.contextSnapshot?.interactionId === seeded.interactionId)).toHaveLength(1);
  expect((await answerWakes()).filter(wake => !wake.runId &&
    ["queued", "deferred_issue_execution"].includes(wake.status))).toEqual([]);
}, 180_000);
