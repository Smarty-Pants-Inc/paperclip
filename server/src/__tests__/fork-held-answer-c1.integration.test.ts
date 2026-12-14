import { randomUUID as id } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, ne } from "drizzle-orm";
import {
  agents, agentWakeupRequests as wakes, authUsers, companies, companyMemberships, createDb, heartbeatRuns as runs,
  issueComments, issueQuestionResponseDeliveries as deliveries, issues, issueThreadInteractions, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import type { AskUserQuestionsInteraction } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The provider session is the only stand-in. In single-process mode R's live session is attached to this process:
// it reports R's active turn and takes the steered text. In split mode it is attached to another process, so this
// process sees no session and steering goes through R's recorded owner. The Runner's own reports (the steering
// acknowledgement, the turn reading the message, the turn ending) are written as R's run events. Everything else is
// the server's own code against a real Postgres.
type Steer = { runId: string; message: string; correlationId: string; expectedTurnId?: string; onAcknowledged?: () => Promise<void> };
const provider = vi.hoisted(() => ({ steers: [] as Steer[], turnId: "", runId: "", attachedHere: false }));
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  return {
    ...actual,
    getNativeSessionSteeringState: async (runId: string) => provider.attachedHere && runId === provider.runId
      ? { disposition: "available" as const, activeTurnId: provider.turnId }
      : { disposition: "temporarily_unavailable" as const, activeTurnId: null },
    steerNativeSession: async (input: Steer) => {
      provider.steers.push(input);
      await input.onAcknowledged?.();
      return { turnId: provider.turnId };
    },
  };
});

const { appendHeartbeatRunEvent } = await import("../services/heartbeat-run-events.js");
const { heartbeatService } = await import("../services/heartbeat.js");
const { questionResponseDeliveryService, questionResponseDeliveryValues } = await import("../services/question-response-delivery.js");
const { reconsiderQueuedCommentSteering } = await import("../modules/wake-queue/adapters/automatic-comment-steering.js");
const { currentControllerBootId } = await import("../services/controller-process-identity.js");
const { runningProcesses } = await import("../adapters/index.js");

let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("held-answer-c1-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});
afterEach(() => {
  vi.unstubAllEnvs();
  provider.steers.length = 0;
  if (provider.runId) runningProcesses.delete(provider.runId);
});

describe("C1: an answer given while a later run is live", () => {
  it.each([{ mode: "single-process", split: false }, { mode: "split", split: true }])(
    "is steered into that run once, settled by its provider evidence, and no successor takes it ($mode)", async ({ split }) => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", split ? "true" : "false");
      const word = split ? "PEAR" : "APPLE";
      const companyId = id(), issueId = id(), agentId = id(), userId = id(), interactionId = id(), runId = id(), turnId = id();
      const runnerInstanceId = id(), sessionId = id();
      Object.assign(provider, { turnId, runId, attachedHere: !split });
      const earlier = new Date(Date.now() - 60_000);
      await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
      await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
      await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "running", adapterType: "paperclip_runner" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });

      // The agent asks and ends its turn.
      const [source] = await db.insert(runs).values({ companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
        status: "succeeded", createdAt: earlier, finishedAt: earlier, contextSnapshot: { issueId } }).returning();
      await db.insert(issueThreadInteractions).values({ companyId, issueId, id: interactionId, createdByAgentId: agentId,
        kind: "ask_user_questions", status: "pending", sourceRunId: source.id,
        payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] } });

      // A comment starts a long run R on the same task.
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
        body: "Please also tidy the notes" }).returning();
      await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
        status: "running", startedAt: new Date(), responsibleUserId: userId, runnerInstanceId, nativeSessionId: sessionId, driverKind: "pi_rpc",
        contextSnapshot: { issueId, wakeCommentId: comment.id },
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } });
      // In single-process mode R executes in this process.
      if (!split) runningProcesses.set(runId, { child: {} as never, graceSec: 0, processGroupId: null });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      if (split) await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed",
        controllerBootId: currentControllerBootId(), controllerGeneration: 1, leaseOwner: "c1", leaseExpiresAt: new Date(Date.now() + 600_000) });
      let seq = 0;
      const evidence = async (eventType: string, kind?: string, itemId?: string, extra: Record<string, unknown> = {}) => {
        const prpEvent = { turnId, itemId, ...extra, payload: { kind, ...(extra.payload as object | undefined) } };
        await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
          nativeSource: { sourceInstanceId: runnerInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
      };
      // R's opening: the Runner submitted the comment's turn before the person answered.
      await evidence("turn.submitted", undefined, undefined, { sourceKind: "runner", runId, normalizedSessionId: sessionId,
        payload: { text: JSON.stringify({ schema: "paperclip.native-model-envelope.v3", task: { prompt: comment.body } }) } });
      await evidence("turn.accepted");
      await evidence("item.started", "userMessage", `${turnId}:input`);

      // The person answers the card while R is live.
      const [card] = await db.update(issueThreadInteractions).set({ status: "answered", resolvedByUserId: userId, resolvedAt: new Date(),
        result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: word }], summaryMarkdown: `Which word? ${word}` } })
        .where(eq(issueThreadInteractions.id, interactionId)).returning();
      await db.insert(deliveries).values(questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction));
      await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(interactionId);

      // It is steered into R once, before R's turn ends.
      await reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId });
      expect(provider.steers).toHaveLength(1);
      expect(provider.steers[0]).toMatchObject({ runId, correlationId: interactionId, expectedTurnId: turnId });
      expect(provider.steers[0]!.message).toContain(word);
      const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, interactionId)))[0]!;
      expect(await delivery()).toMatchObject({ status: "reserved", deliveryMode: "steered", targetRunId: runId, targetTurnId: turnId });

      // R's provider evidence settles that one reservation.
      await evidence("item.completed", "steering_acknowledgement", `${turnId}:steer:${interactionId}`);
      await evidence("item.started", "userMessage", `${turnId}:steered`);
      expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: runId, targetTurnId: turnId, heldAt: null });

      // Nothing sends it again, nothing remains held, and no successor run takes it.
      await reconsiderQueuedCommentSteering(db, { companyId, issueId, agentId });
      expect(provider.steers).toHaveLength(1);
      await evidence("turn.completed");
      const pending = await db.select().from(wakes).where(and(eq(wakes.companyId, companyId), eq(wakes.status, "deferred_issue_execution")));
      expect(pending.filter(wake => wake.payload?.interactionId === interactionId)).toEqual([]);
      const successors = await db.select().from(runs).where(and(eq(runs.companyId, companyId), ne(runs.id, runId), ne(runs.id, source.id)));
      expect(successors).toEqual([]);
    }, 60_000);
});
