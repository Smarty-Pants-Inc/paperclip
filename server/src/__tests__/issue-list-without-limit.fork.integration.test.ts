import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { agents, heartbeatRuns, issueRecoveryActions, issues, issueThreadInteractions } from "@paperclipai/db";
import { issueService } from "../services/issues.js";
import { seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A company export and a plugin list tasks without a limit. A database statement takes at most 65,535 values one by
// one, so whatever the list looks up for its tasks has to go in one piece, however many tasks there are.
describe("a task list without a limit, above the most values one statement takes", () => {
  const pg = useEmbeddedPostgres("issue-list-without-limit-");
  const TASKS = 66_000;
  const TO_A_PAUSED_AGENT = 100;

  const inBatches = async <T>(rows: T[], insert: (batch: T[]) => PromiseLike<unknown>) => {
    for (let start = 0; start < rows.length; start += 2_000) await insert(rows.slice(start, start + 2_000));
  };

  it("lists every task with who must act on it", async () => {
    const { db } = pg;
    const { companyId } = await seedCompanyWithBoardAccess(db, "Long list");
    const [working, paused] = await db.insert(agents).values([
      { companyId, name: "Worker", status: "idle", adapterType: "process" },
      { companyId, name: "Paused one", status: "paused", adapterType: "process" },
    ]).returning();
    // Every task is one that the list has to look further into: an open card to an agent, and behind it an open
    // recovery after a provider limit. The first hundred cards are to an agent that cannot run.
    const tasks = Array.from({ length: TASKS }, (_, index) => ({ id: randomUUID(), run: randomUUID(), index }));
    await inBatches(tasks, batch => db.insert(issues).values(batch.map(task => ({
      id: task.id, companyId, title: `Task ${task.index}`, status: "blocked", identifier: `LONG-${task.index}`,
      assigneeAgentId: working!.id,
    }))));
    await inBatches(tasks, batch => db.insert(heartbeatRuns).values(batch.map(task => ({
      id: task.run, companyId, agentId: working!.id, scopeKind: "issue" as const, issueId: task.id, status: "failed",
      errorCode: "native_provider_usage_limit", contextSnapshot: { issueId: task.id }, finishedAt: new Date(),
    }))));
    await inBatches(tasks, batch => db.insert(issueThreadInteractions).values(batch.map(task => ({
      companyId, issueId: task.id, kind: "request_confirmation", status: "pending", continuationPolicy: "none",
      addresseeAgentId: task.index < TO_A_PAUSED_AGENT ? paused!.id : working!.id,
      payload: { version: 1 as const, prompt: "Is this right?" },
    }))));
    await inBatches(tasks, batch => db.insert(issueRecoveryActions).values(batch.map(task => ({
      companyId, sourceIssueId: task.id, kind: "stranded_assigned_issue" as const, status: "active" as const,
      ownerType: "board" as const, cause: "native_provider_usage_limit", fingerprint: task.id,
      evidence: { runId: task.run }, nextAction: "Choose how this goes on.",
    }))));

    const listed = await issueService(db).list(companyId, { includeRoutineExecutions: true });

    expect(listed).toHaveLength(TASKS);
    const actions = new Map(listed.map(task => [task.id, (task as { actionRequired?: { action: string } | null }).actionRequired?.action]));
    expect(actions.size).toBe(TASKS);
    const count = (from: number, to: number) => tasks.slice(from, to).reduce((found, task) => {
      const action = actions.get(task.id) ?? "none";
      return found.set(action, (found.get(action) ?? 0) + 1);
    }, new Map<string, number>());
    expect(count(0, TO_A_PAUSED_AGENT)).toEqual(new Map([["Decide approval", TO_A_PAUSED_AGENT]]));
    expect(count(TO_A_PAUSED_AGENT, TASKS)).toEqual(new Map([["Resolve recovery", TASKS - TO_A_PAUSED_AGENT]]));
  }, 600_000);
});
