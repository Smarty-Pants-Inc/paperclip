import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueThreadInteractions, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createReleaseIssueExecution } from "../application/use-cases.js";
import { ALREADY_REPORTED_WAKE_REASON, createPostgresWakeQueueAdapter } from "./postgres.js";
import { recordDeclinedInteractionRead } from "../../../services/chat-interaction-outcome-report.js";
import { recordInteractionResponseRead, resultRevisionSql } from "../../../services/queued-interaction-response.js";

const support = await getEmbeddedPostgresTestSupport();

// The prose a chat turn wrote before it was parked at its own card is shown beside the card and answers nothing. Two readers decide, when a run ends, that an earlier reply of the
// run already answered a person's card (a mid-run answer the run read, a declined action it read): a display-only comment (its key is native-prose-before-card:...) must not satisfy
// either, or the answer's continuation is cancelled and the person's answer is lost. Real PostgreSQL, the real release and the real wake queue.
describe.skipIf(!support.supported)("prose shown beside a card is no reply to a person's card answer", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("wake-prose-beside-card-readers-");
    db = createDb(database.connectionString);
    const [company] = await db.insert(companies).values({ name: "Display prose readers", issuePrefix: "CDP" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Lead", adapterType: "process" }).returning();
    companyId = company!.id;
    agentId = agent!.id;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  const release = (runId: string) => createReleaseIssueExecution({
    issueLock: createPostgresWakeQueueAdapter(db, {
      resolveResponsibleUserId: async () => "person",
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => null,
    }),
    recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} } as never,
  })({ companyId, runId, now: new Date() });

  // The person answers a card while the run is live; the run reads the answer, then saves one reply.
  async function midRunAnswer(replyKind: "ordinary" | "display") {
    const [issue] = await db.insert(issues).values({ companyId, title: "Mid-run card answer", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", status: "running",
      responsibleUserId: "person", startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId: issue!.id } }).returning();
    // An earlier turn asked. The turn that asked itself never counts as having heard the answer.
    const [asking] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", status: "succeeded",
      startedAt: new Date(Date.now() - 90_000), finishedAt: new Date(Date.now() - 80_000), contextSnapshot: {} }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId: issue!.id, kind: "ask_user_questions", status: "answered",
      sourceRunId: asking!.id, createdByAgentId: agentId, resolvedByUserId: "person", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "price", prompt: "Price?", selectionMode: "single", options: [{ id: "custom", label: "Price", freeText: true }] }] } as never,
      result: { version: 1, answers: [{ questionId: "price", optionIds: [], otherText: "$90" }] } as never }).returning({
        id: issueThreadInteractions.id, kind: issueThreadInteractions.kind, status: issueThreadInteractions.status,
        resolvedAt: issueThreadInteractions.resolvedAt, resultSha256: resultRevisionSql(sql`${issueThreadInteractions.result}`),
      });
    const context = { issueId: issue!.id, taskId: issue!.id, interactionId: card!.id, interactionKind: card!.kind,
      interactionStatus: card!.status, mutation: "interaction", source: "issue.interaction.respond", wakeReason: "issue_commented" };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "person",
      payload: { ...context, _paperclipWakeContext: context } }).returning();
    // The receipt the answers route records when the run reads the card's answer.
    await recordInteractionResponseRead(db, { companyId, agentId, runId: run!.id, issue: issue!, interactions: [card!] });
    await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorAgentId: agentId, createdByRunId: run!.id, body: replyKind === "ordinary" ? "The answer is $90." : "I checked both projects.",
      ...(replyKind === "display" ? { clientRequestId: `native-prose-before-card:${run!.id}:turn` } : {}) });
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: new Date() }).where(eq(issues.id, issue!.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    const result = await release(run.id);
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    return { wakeStatus: saved!.status, outcome: result.outcome.kind };
  }

  it("control: an ordinary reply saved after the run read the answer consumes it, and the answer's continuation is cancelled", async () => {
    expect(await midRunAnswer("ordinary")).toEqual({ wakeStatus: "cancelled", outcome: "released" });
  }, 60_000);

  it("prose shown beside a card does not consume the answer: the continuation still runs", async () => {
    expect(await midRunAnswer("display")).toEqual({ wakeStatus: "queued", outcome: "promoted" });
  }, 60_000);

  // The person declined a tool action; the earlier turn read the decline, then saved one reply.
  async function declinedAction(replyKind: "ordinary" | "display") {
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat with CEO", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: `person-${randomUUID()}`, conversationState: "waiting" }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId: issue!.id, kind: "request_confirmation", status: "rejected",
      resolvedAt: new Date(Date.now() - 30_000), resolvedByUserId: "person",
      payload: { version: 1, prompt: "Approve Read launch notes?", toolAction: { connectionId: randomUUID() } } as never }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "automation",
      startedAt: new Date(Date.now() - 31_000), contextSnapshot: { issueId: issue!.id } }).returning();
    await recordDeclinedInteractionRead(db, { companyId, agentId, runId: run!.id, issue: issue!,
      interactions: [{ id: card!.id, kind: card!.kind, status: card!.status, payload: card!.payload }] });
    await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorAgentId: agentId, createdByRunId: run!.id,
      body: replyKind === "ordinary" ? "Understood. The approval was declined, so I won't use the app." : "I checked both projects.",
      ...(replyKind === "display" ? { clientRequestId: `native-prose-before-card:${run!.id}:turn` } : {}) });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: new Date() }).where(eq(issues.id, issue!.id));
    const context = { issueId: issue!.id, taskId: issue!.id, interactionId: card!.id, interactionIds: [card!.id], interactionKind: "request_confirmation",
      interactionStatus: card!.status, wakeReason: "issue_commented", source: "tool_action_review" };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "person",
      payload: { ...context, mutation: "interaction", _paperclipWakeContext: context } }).returning();
    await release(run.id);
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    return { status: saved!.status, error: saved!.error };
  }

  it("control: an ordinary reply after the decline was read reports it, so the decline continuation is skipped as already reported", async () => {
    expect(await declinedAction("ordinary")).toMatchObject({ status: "skipped", error: ALREADY_REPORTED_WAKE_REASON });
  }, 60_000);

  it("prose shown beside a card reports nothing: the decline continuation still runs", async () => {
    expect((await declinedAction("display")).status).toBe("queued");
  }, 60_000);
});
