import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents,
  heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues,
} from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { PROVIDER_INPUT_ID_HOLDS_VALUE, providerInputRedactor } from "../services/provider-input-redaction.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { sendableInteractionResponses } from "../services/withheld-answers.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const choice = "sample_cedar";

describe("answered card delivery across admission and recovery", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("question-delivery-state-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function seed(chat = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID(), sourceRunId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Tester", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Answers", issuePrefix: `Q${companyId.slice(0, 6)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "running", role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Choose a tree", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" } : {}) });
    // Occupy the only provider slot so we can drive preparation on the actual queued runs without starting an adapter.
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() },
      { id: sourceRunId, companyId, agentId, status: "succeeded", invocationSource: "on_demand", finishedAt: new Date(),
        runtimeMode: "native", nativeIssueId: issueId, issueId, contextSnapshot: { issueId, taskId: issueId } },
    ]);
    const cards = issueThreadInteractionService(db);
    const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId,
      payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true,
        options: [{ id: choice, label: "Cedar" }, { id: "pine", label: "Pine" }] }] } }, { agentId, runId: sourceRunId });
    await cards.answerQuestions({ id: issueId, companyId }, card.id,
      { answers: [{ questionId: "tree", optionIds: [choice] }] }, { userId });
    const heartbeat = heartbeatService(db);
    const delivery = () => db.select().from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.interactionId, card.id)).then(rows => rows[0]!);
    const wake = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${card.id}`))).then(rows => rows[0]!);
    const notices = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
      .map(comment => comment.presentation?.title).filter(title => title?.startsWith("Answer not "));
    const register = (runId: string) => createRunSecretRedactionRegistry(db).register(companyId, runId, choice);
    const prepare = async (runId: string, recovering = false) => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const preparation = createHeartbeatRunPreparation(db);
      const issue = await preparation.getIssueExecutionContext(companyId, issueId);
      return prepareHeartbeatTaskContext(db, { run: run!, agent: agent!,
        task: { issueRef: issue, issueContext: issue, taskSession: null, context: { ...run!.contextSnapshot } },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering },
        services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext } });
    };
    return { companyId, agentId, issueId, userId, card, sourceRunId, heartbeat, delivery, wake, notices, register, prepare };
  }

  it.each([
    ["keeps the answer on its own wake behind a queued successor", false],
    ["reuses a durable wake receipt instead of issuing a duplicate continuation", true],
  ] as const)("%s", async (_title, existing) => {
    const f = await seed();
    const { companyId, agentId, issueId } = f;
    const queued = randomUUID(), key = `question-response:${f.card.id}`;
    const [receipt] = await db.insert(agentWakeupRequests).values({
      companyId, agentId, source: "automation", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: f.userId,
      idempotencyKey: existing ? key : null, payload: { issueId },
    }).returning();
    // The runtime is selected when a queued run actually starts.
    await db.insert(heartbeatRuns).values({ id: queued, companyId, agentId, issueId, status: "queued",
      invocationSource: "automation", responsibleUserId: f.userId, wakeupRequestId: receipt!.id,
      contextSnapshot: { issueId, taskId: issueId, ...(existing ? { interactionId: f.card.id } : {}) } });
    await db.update(agentWakeupRequests).set({ runId: queued }).where(eq(agentWakeupRequests.id, receipt!.id));
    await db.update(issues).set({ executionRunId: queued }).where(eq(issues.id, issueId));
    const service = questionResponseDeliveryService(db, { heartbeat: f.heartbeat });
    const outcome = await service.deliver(f.card.id);
    if (existing) {
      expect(outcome).toMatchObject({ status: "fallback_queued", mode: "coalesced", targetRunId: queued });
      expect((await f.wake()).id).toBe(receipt!.id);
    } else {
      // Interaction wakes do not coalesce with another queued message.
      expect(outcome).toMatchObject({ status: "fallback_queued", mode: "wake_fallback", targetRunId: null });
      expect(await f.wake()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await f.heartbeat.cancelRun(queued);
    }
    const wake = await f.wake();
    const runId = wake.runId!;
    expect(runId).toBeTruthy();
    if (!existing) expect(runId).not.toBe(queued);
    expect(await f.delivery()).toMatchObject({ status: "fallback_queued", targetTurnId: null });
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId));
    const prepared = await f.prepare(runId);
    expect(prepared.executionContinuation?.humanResponses?.filter(answer => answer.id === f.card.id)).toHaveLength(1);

    // The provider's durable acceptance, not queue admission, acknowledges the answer.
    const sourceInstanceId = randomUUID(), turnId = randomUUID();
    const prpEvent = { runId, turnId, sourceInstanceId, sourceSeq: 1, sourceEventId: randomUUID(),
      sourceKind: "runner", eventType: "turn.accepted", payload: { turnId } };
    const accept = () => appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: prpEvent.eventType,
      payload: { prpEvent }, nativeSource: { sourceInstanceId, sourceSeq: 1,
        sourceEventId: prpEvent.sourceEventId, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    await accept();
    const delivered = await f.delivery();
    expect(delivered).toMatchObject({ status: "delivered", targetRunId: runId, targetTurnId: turnId, acknowledgedAt: expect.any(Date) });
    await accept();
    await service.deliver(f.card.id);
    expect(await f.delivery()).toEqual(delivered);
    expect(await f.wake()).toEqual(wake);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.sourceEventId, prpEvent.sourceEventId))).toHaveLength(1);
  });

  it.each(["bootstrap", "resume", "turn", "admitted", "undispatched"])("rebuilding the same run after late registration: %s", async proof => {
    const f = await seed();
    const service = questionResponseDeliveryService(db, { heartbeat: f.heartbeat });
    const outcome = await service.deliver(f.card.id);
    expect(outcome).toMatchObject({ status: "fallback_queued", mode: "wake_fallback", targetRunId: expect.any(String) });
    const runId = outcome!.targetRunId!;
    const before = await f.delivery();
    const first = await f.prepare(runId);
    const answer = first.executionContinuation?.humanResponses?.find(item => item.id === f.card.id);
    expect(answer).toBeDefined();
    const dispatched = proof !== "undispatched";
    const interactionResponses = await materializeNativeInteractionResponses({ db, companyId: f.companyId, issueId: f.issueId,
      runId, agentId: f.agentId, interactionIds: [f.card.id] });
    expect(interactionResponses.map(r => r.interactionId)).toEqual([f.card.id]);
    const nativeExecutionInput = buildNativeExecutionInput({ companyId: f.companyId, runId, agentId: f.agentId,
      issue: { id: f.issueId, title: "Choose a tree", identifier: "TASK-1", description: null, workMode: "standard" },
      taskPrompt: "Continue", wakePayload: first.paperclipWakePayload, interactionResponses,
      workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: randomUUID(), provider: "codex", runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Continue", criteria: [{ id: "reply", requirement: "Reply" }] } } });
    // Isolate each durable witness. An unrelated opening alone must not protect this delivery.
    const witness = proof === "undispatched" ? { bootstrap: { [randomUUID()]: nativeSha256(answer) } }
      : proof === "bootstrap" || proof === "resume" ? { [proof]: { [f.card.id]: nativeSha256(answer) } } : {};
    await db.update(heartbeatRuns).set({ runtimeMode: "native", status: "running", nativeIssueId: f.issueId,
      runnerProfileJson: { nativeOpeningHumanResponses: witness, ...(proof === "admitted" ? { nativeExecutionInput } : {}) },
    }).where(eq(heartbeatRuns.id, runId));
    if (proof === "turn") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId,
      eventType: "turn.accepted", sourceEventId: randomUUID(), seq: 1, payload: { prpEvent: { runId, turnId: "first", sourceKind: "runner" } } });
    await f.register(runId);
    const rebuilt = await f.prepare(runId, true);
    expect(rebuilt.executionContinuation?.withheldAnswers?.count).toBe(1);
    const after = await f.delivery();
    if (dispatched) {
      expect(after).toEqual(before);
      expect(await f.notices()).toEqual(["Answer not passed to the agent"]);
    } else {
      expect(after).toMatchObject({ status: "failed", lastErrorCode: PROVIDER_INPUT_ID_HOLDS_VALUE, errorCount: 1 });
      expect(await f.notices()).toEqual(["Answer not sent"]);
    }
  }, 60_000);

  it.each([false, true])("preparation finishes before wakeup returns to the claimant (withheld: %s)", async refused => {
    const f = await seed();
    let prepared = false;
    // Only the order changes: hold the result of real wake admission until that run's preparation finishes.
    const service = questionResponseDeliveryService(db, { heartbeat: {
      cancelRun: f.heartbeat.cancelRun,
      async wakeup(...args) {
        const run = await f.heartbeat.wakeup(...args);
        if (!run) return run;
        expect((await f.delivery()).status).toBe("delivering");
        if (refused) await f.register(run.id);
        const context = await f.prepare(run.id);
        expect(context.executionContinuation?.humanResponses?.some(answer => answer.id === f.card.id)).toBe(!refused);
        prepared = true;
        return run;
      },
    } });
    const outcome = await service.deliver(f.card.id);
    expect(prepared).toBe(true);
    const wake = await f.wake();
    expect(wake.runId).toBeTruthy();
    const status = refused ? "failed" : "fallback_queued";
    const duplicate = await service.deliver(f.card.id);
    expect({ outcome, duplicate, delivery: await f.delivery(), notices: await f.notices() }).toMatchObject({
      outcome: { status, targetRunId: wake.runId, mode: "wake_fallback" }, duplicate: { status, duplicate: true },
      delivery: { status, errorCount: refused ? 1 : 0, acknowledgedAt: refused ? null : expect.any(Date),
        lastErrorCode: refused ? PROVIDER_INPUT_ID_HOLDS_VALUE : null }, notices: refused ? ["Answer not sent"] : [],
    });
  }, 60_000);

  it.each([false, true])("a chat answer behind queued work follows its own promoted wake (withheld: %s)", async refused => {
    const f = await seed(true);
    const [a] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      invocationSource: "on_demand", status: "queued", contextSnapshot: { issueId: f.issueId, taskId: f.issueId } }).returning();
    await db.update(issues).set({ executionRunId: a!.id }).where(eq(issues.id, f.issueId));
    const service = questionResponseDeliveryService(db, { heartbeat: f.heartbeat });
    const admitted = await service.deliver(f.card.id);
    expect(await f.wake()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await f.heartbeat.cancelRun(a!.id);
    const runId = (await f.wake()).runId!;
    expect(runId).toBeTruthy();
    expect(runId).not.toBe(a!.id);
    if (refused) await f.register(runId);
    const scope = { companyId: f.companyId, issueId: f.issueId, runId };
    const answers = await materializeNativeInteractionResponses({ db, ...scope, agentId: f.agentId, interactionIds: [f.card.id] });
    expect(answers).toHaveLength(1);
    const sent = await sendableInteractionResponses(db, await providerInputRedactor(db, scope), answers, scope);
    expect(sent).toHaveLength(refused ? 0 : 1);
    expect({ admitted, delivery: await f.delivery(), notices: await f.notices() }).toMatchObject({
      admitted: { status: "fallback_queued", mode: "wake_fallback", targetRunId: null },
      delivery: refused ? { status: "failed", targetRunId: runId, lastErrorCode: PROVIDER_INPUT_ID_HOLDS_VALUE }
        : { status: "fallback_queued", deliveryMode: "wake_fallback", lastErrorCode: null },
      notices: refused ? ["Answer not sent"] : [],
    });
  }, 60_000);
});
