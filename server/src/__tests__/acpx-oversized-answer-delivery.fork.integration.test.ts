// Fork-only (never-OK guard). A runner command is capped at 522,240 bytes. An ACPX question's combined
// answers are not checked against that cap before they are queued as request.resolve, so when they exceed
// it the real control plane refuses the command and the answer delivery retries it without bound instead
// of settling once with a notice. This drives the real runner path: real PostgreSQL, a real durable PRP
// control plane and socket, the real runtime question projection and answer service, and the real
// question-response delivery service (nothing mocked).
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueComments,
  issueQuestionResponseDeliveries,
  issues,
  issueThreadInteractions,
} from "@paperclipai/db";
import { DurablePrpControlPlane, type PrpEvent } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";
import { heartbeatService } from "../services/heartbeat.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import {
  deliverNativeQuestionResponse,
  projectNativeRuntimeRequest,
  registerNativeQuestionCommandTarget,
} from "../services/native-runtime/native-question-bridge.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";

const text = (label: string, length: number) => `${label}:${"x".repeat(length - label.length - 1)}`;

let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;

beforeAll(async () => {
  temporary = await startEmbeddedPostgresTestDatabase("acpx-oversized-answer-");
  db = createDb(temporary.connectionString);
}, 120_000);

afterAll(async () => {
  await db?.$client.end({ timeout: 0 });
  await temporary?.cleanup();
});

it.each([
  ["an oversized combined answer is delivered at most once and settles with a notice", true],
  ["resolves an in-flight native input request before creating a continuation", false],
] as const)("%s", async (_title, oversized) => {
  const companyId = randomUUID();
  const agentId = randomUUID();
  const issueId = randomUUID();
  const userId = randomUUID();
  const runId = randomUUID();
  const runnerInstanceId = randomUUID();
  const normalizedSessionId = randomUUID();
  await db.insert(authUsers).values({ id: userId, name: "Tester", email: `${userId}@example.test`,
    createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companies).values({ id: companyId, name: "Oversized ACPX answer", issuePrefix: `OA${companyId.slice(0, 6)}`,
    defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active",
    membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "ACPX worker", role: "engineer", status: "running",
    adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "codex", model: "gpt-5.4" },
    runtimeConfig: {}, permissions: {} });
  await db.insert(issues).values({ id: issueId, companyId, identifier: oversized ? "ACPX-OVERSIZED" : "ACPX-RESOLVED", title: "Answer an oversized question",
    status: "in_progress", priority: "medium", workMode: "standard", assigneeAgentId: agentId, responsibleUserId: userId });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
    nativeIssueId: issueId, issueId, runnerInstanceId, nativeSessionId: normalizedSessionId,
    invocationSource: "on_demand", triggerDetail: "system", startedAt: new Date(), runtimeModeResolvedAt: new Date(),
    responsibleUserId: userId,
    runnerProfileJson: { nativeExecutionInput: { provider: { kind: "acpx" } } },
    contextSnapshot: { issueId, taskId: issueId } });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

  const identity = { runnerInstanceId, environmentLeaseId: "lease-acpx-oversized", runId, normalizedSessionId,
    turnId: "turn-acpx-oversized", itemId: "item-acpx-oversized" };
  const build = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
  const binding = { companyId, issueId, runId, agentId, normalizedSessionId, runnerSourceInstanceId: runnerInstanceId };
  const root = mkdtempSync(join(tmpdir(), "paperclip-acpx-oversized-answer-"));
  let projected: Awaited<ReturnType<typeof projectNativeRuntimeRequest>> = null;
  const core = new DurablePrpControlPlane({
    stateDirectory: root,
    identity,
    expectedRunnerVersion: build.version,
    expectedRunnerDigest: build.digest,
    onCommittedEvent: async (event: PrpEvent) => {
      if (!oversized) {
        await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: event.eventType,
          payload: { prpEvent: event }, nativeSource: { sourceInstanceId: event.sourceInstanceId, sourceSeq: event.sourceSeq,
            sourceEventId: event.sourceEventId, protocolSchemaVersion: event.schemaVersion, canonicalPayload: { ...event } } });
      }
      if (event.eventType === "runtime_request.created") {
        projected = await projectNativeRuntimeRequest({ db, binding, event });
      }
    },
  });
  let runner: Awaited<ReturnType<typeof connectSyntheticRunner>> | undefined;
  let releaseTarget: (() => void) | undefined;
  try {
    await core.start();
    runner = await connectSyntheticRunner(core.connectUrl, core.issueBootstrapTicket(), identity, build);
    const attemptedCommands: { type: string; commandId: string | undefined }[] = [];
    releaseTarget = registerNativeQuestionCommandTarget({
      binding: { companyId, issueId, runId, agentId },
      queueCommand: (type, payload = {}, commandId) => {
        attemptedCommands.push({ type, commandId });
        const command = core.queueCommand(type, payload, commandId, true);
        return { commandId: command.commandId, controllerSeq: command.controllerSeq };
      },
    });

    // The ACPX runner emits a pending input question; the real projection turns it into a card.
    await runner.sendEvent(identity, 1, "runtime_request.created", { request: {
      schema: "paperclip.runtime_request.v2",
      requestKind: "runtime",
      requestId: "acpx-request-oversized",
      type: "input",
      status: "pending",
      prompt: "Answer both questions",
      input: {
        schema: "paperclip.question_set.v1",
        title: "Six long answers",
        questions: Array.from({ length: 6 }, (_, index) => ({
          id: `part-${index + 1}`,
          prompt: `What is part ${index + 1}?`,
          required: true,
          answerMode: "text" as const,
        })),
      },
      origin: { adapter: "acpx-runtime", provider: "acpx", method: "elicitation/create" },
      turnId: identity.turnId,
      itemId: identity.itemId,
    } });
    expect(projected).not.toBeNull();
    expect(projected!).toMatchObject({ kind: "ask_user_questions", status: "pending", sourceRunId: runId });

    // Only the large variant exceeds the combined PRP command cap.
    const answers = Array.from({ length: 6 }, (_, index) => ({
      questionId: `part-${index + 1}`,
      optionIds: [],
      otherText: text(`part-${index + 1}`, oversized ? 100_000 : 32),
    }));
    if (oversized) expect(Buffer.byteLength(answers.reduce((sum, answer) => sum + answer.otherText, ""), "utf8")).toBeGreaterThan(522_240);
    const answered = await issueThreadInteractionService(db).answerQuestions(
      { id: issueId, companyId },
      projected!.id,
      { answers },
      { userId },
    );
    expect(answered.status).toBe("answered");

    // Drive the real delivery worker over a bounded window of claims.
    const deliveries = questionResponseDeliveryService(db, {
      heartbeat: heartbeatService(db),
      resolveNativeQuestion: (candidate) => deliverNativeQuestionResponse(db, candidate),
    });
    if (!oversized) {
      const read = () => db.select().from(issueQuestionResponseDeliveries)
        .where(eq(issueQuestionResponseDeliveries.interactionId, projected!.id));
      expect(await deliveries.deliver(projected!.id)).toMatchObject({ status: "reserved", mode: "steered", targetRunId: runId });
      expect(await read()).toMatchObject([{ acknowledgedAt: null }]);
      const command = await runner.nextCommand();
      const { payload } = command.payload as { payload: { requestId: string; response: Record<string, unknown> } };
      expect(payload.requestId).toBe("acpx-request-oversized");
      expect(JSON.stringify(payload.response)).toContain(answers[0]!.otherText);
      runner.answer(command, {});
      await runner.sendEvent(identity, 2, "runtime_request.resolved", { ...payload, turnId: identity.turnId, action: "submit" });
      const delivered = await read();
      expect(delivered).toMatchObject([{ status: "delivered", targetRunId: runId, targetTurnId: identity.turnId, acknowledgedAt: expect.any(Date) }]);
      await deliveries.deliver(projected!.id);
      expect(await read()).toEqual(delivered);
      expect(attemptedCommands).toEqual([{ type: "request.resolve", commandId: `question_${projected!.id}` }]);
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
        .toEqual([{ id: runId }]);
      return;
    }
    for (let attempt = 0; attempt < 8; attempt += 1) await deliveries.deliver(projected!.id);

    const [delivery] = await db.select().from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.interactionId, projected!.id));
    const notices = (await db.select({ body: issueComments.body, clientRequestId: issueComments.clientRequestId })
      .from(issueComments).where(eq(issueComments.issueId, issueId)))
      .filter((comment) => comment.body.includes("not sent to the agent"));

    expect({
      attempts: delivery?.attemptCount,
      settled: delivery?.status === "delivered" || delivery?.status === "failed",
      status: delivery?.status,
      notices: notices.length,
      queueAttempts: attemptedCommands.length,
    }).toEqual({
      attempts: 1,
      settled: true,
      status: "failed",
      notices: 1,
      queueAttempts: 1,
    });
    // A refused command must never reach the journal, even if the runner hasn't drained its socket.
    for (const { type, commandId } of attemptedCommands) {
      expect(type).toBe("request.resolve");
      expect(commandId).toBeTruthy();
      expect(core.getCommand(commandId!)).toBeUndefined();
    }
  } finally {
    releaseTarget?.();
    runner?.close();
    await core.stop();
    rmSync(root, { recursive: true, force: true });
  }
}, 120_000);
