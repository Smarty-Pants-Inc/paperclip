import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agents, companies, createDb, databaseStatementCount, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { applyRunnerGoalPrpEvent } from "./runner-goals.js";

// Real code on a real database. Every turn event of a native run (turn.started, turn.completed, ...) goes through
// applyRunnerGoalPrpEvent (native-session-executor.ts projectSessionGoalEvent), whether or not the task has a goal.
describe("database statements of a turn event's goal projection", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("runner-goal-turn-statements-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function task(chat?: { generation: number }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Goals", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "running", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "active",
        conversationSessionGeneration: chat.generation } : {}) });
    return { companyId, agentId, issueId, adapterType: "paperclip_runner" };
  }
  const session = (binding: { companyId: string; agentId: string; issueId: string }) => db.select().from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.taskKey, binding.issueId))).then(rows => rows);
  const turn = (eventType: string, sourceSeq: number, extra: { sourceRunId?: string } = {}) =>
    ({ eventType, sourceSeq, payload: {}, ...extra });

  it("projects a turn event of a task that has its session in at most three statements", async () => {
    const binding = await task();
    await applyRunnerGoalPrpEvent(db, binding, turn("turn.started", 1));
    const before = databaseStatementCount();
    await expect(applyRunnerGoalPrpEvent(db, binding, turn("turn.completed", 2))).resolves.toBeNull();
    // The task's lock, its session's lock and the session's cursor: the session exists, so nothing is inserted.
    expect(databaseStatementCount() - before).toBeLessThanOrEqual(3);
    expect((await session(binding))[0]).toMatchObject({ goalSourceCursor: 2 });
  });

  it("still creates the task's session on its first turn", async () => {
    const binding = await task();
    expect(await session(binding)).toHaveLength(0);
    await expect(applyRunnerGoalPrpEvent(db, binding, turn("turn.started", 1))).resolves.toBeNull();
    const rows = await session(binding);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ adapterType: "paperclip_runner", goalSourceCursor: 1, goalJson: null });
    // A second first-turn projection for the same task (a replay) neither duplicates the session nor moves it back.
    await applyRunnerGoalPrpEvent(db, binding, turn("turn.started", 1));
    expect(await session(binding)).toHaveLength(1);
    expect((await session(binding))[0]).toMatchObject({ goalSourceCursor: 1 });
  });

  it("still projects a goal the provider reports, and marks it working on the next turn", async () => {
    const binding = await task();
    await applyRunnerGoalPrpEvent(db, binding, { eventType: "session.capabilities.updated", sourceSeq: 1, payload: { sessionGoals: {
      availability: "available", actions: ["set", "pause", "resume", "clear"], autonomousUpdates: true, persistentAcrossResume: true,
      maxObjectiveChars: 4_000, tokenBudgetControl: true, usageReporting: true } } });
    const goal = { objective: "Finish across turns", status: "active", tokenBudget: 2_000, tokensUsed: 25, elapsedSeconds: 3,
      iterations: 1, createdAt: "2026-08-28T12:00:00.000Z", updatedAt: "2026-08-28T12:00:03.000Z", completedAt: null };
    await expect(applyRunnerGoalPrpEvent(db, binding, { eventType: "session.goal.updated", sourceSeq: 2,
      payload: { workingNow: false, goal } })).resolves.toMatchObject({ goal: { objective: "Finish across turns", status: "active", workingNow: false } });
    await expect(applyRunnerGoalPrpEvent(db, binding, turn("turn.started", 3)))
      .resolves.toMatchObject({ goal: { status: "active", workingNow: true } });
    expect((await session(binding))[0]).toMatchObject({ goalSourceCursor: 3, goalStatus: "active" });
  });

  it("still ignores a chat turn event from a run of an earlier conversation, and projects the current one", async () => {
    const binding = await task({ generation: 2 });
    const run = async (generation: number) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId: binding.companyId, agentId: binding.agentId, status: "running",
        runtimeMode: "native", nativeIssueId: binding.issueId, contextSnapshot: { issueId: binding.issueId,
          conversationSessionGeneration: generation } });
      return id;
    };
    const earlier = await run(1);
    await expect(applyRunnerGoalPrpEvent(db, binding, turn("turn.started", 1, { sourceRunId: earlier }))).resolves.toBeNull();
    expect(await session(binding)).toHaveLength(0);
    const current = await run(2);
    await applyRunnerGoalPrpEvent(db, binding, turn("turn.started", 1, { sourceRunId: current }));
    expect((await session(binding))[0]).toMatchObject({ goalSourceCursor: 1 });
    await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, current));
    await applyRunnerGoalPrpEvent(db, binding, turn("turn.completed", 2, { sourceRunId: current }));
    expect((await session(binding))[0]).toMatchObject({ goalSourceCursor: 1 });
  });
});
