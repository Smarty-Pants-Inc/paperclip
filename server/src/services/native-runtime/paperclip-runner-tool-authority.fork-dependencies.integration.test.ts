// test-budget:allow-standalone-db: exercise native receipts and dependency wake history together without the route suite's fixtures.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { issueService } from "../issues.js";
import { readDependencyWakeCircuit } from "../recovery/dependency-wake-circuit-breaker.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

describe("native set_dependencies activity", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-dependency-history-", { localOnly: true });
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => {
    await db?.$client.end();
    await temporary?.cleanup();
  });

  it.each(["add", "clear", "clear private"])("records the agent and run once on %s and resets the failure streak", async (operation) => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const issuePrefix = `D${companyId.slice(0, 7)}`;
    const identifier = `${issuePrefix}-1`;
    const blocker = { id: randomUUID(), title: "Dependency", identifier: `${issuePrefix}-2` };
    const now = Date.now();
    await db.insert(companies).values({ id: companyId, name: "Dependencies", issuePrefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "running" });
    await db.insert(issues).values([
      { companyId, id: issueId, identifier, title: "Work", status: "todo", assigneeAgentId: agentId },
      { companyId, ...blocker, status: "todo", visibility: operation === "clear private" ? "private" : "open" },
    ]);
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, issueId, status: "failed", finishedAt: new Date(now - 10_000) },
      { companyId, agentId, issueId, id: runId, status: "running", runtimeMode: "native", nativeIssueId: issueId },
    ]);
    await issueService(db).checkout(issueId, agentId, ["todo"], runId);
    // The earlier failure happened with this set of blockers. On clear, no new
    // relation timestamp remains; only the activity can tell the breaker it changed.
    const adding = operation === "add";
    if (!adding) await db.insert(issueRelations).values({ companyId, type: "blocks", issueId: blocker.id,
      relatedIssueId: issueId, createdAt: new Date(now - 20_000) });
    const circuit = (blockerIssueIds: string[]) => readDependencyWakeCircuit(db, { companyId, agentId, issueId, blockerIssueIds, now });
    await expect(circuit(adding ? [] : [blocker.id])).resolves.toMatchObject({ state: "backoff", consecutiveFailures: 1 });

    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const next = adding ? [blocker.id] : [];
    const set = (idempotencyKey: string) => authority.execute({ tool: "set_dependencies", callId: randomUUID(),
      arguments: { idempotencyKey, blockedByTaskIds: next } });
    await expect(set("edit")).resolves.toMatchObject({ disposition: "applied" });
    await expect(issueService(db).getDependencyReadiness(issueId)).resolves.toMatchObject({ blockerIssueIds: next });
    expect.soft(await circuit(next)).toEqual({ state: "closed", consecutiveFailures: 0 });
    await set("edit"); // receipt replay
    await set("unchanged"); // new call, same set
    const rows = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.blockers_updated")));
    expect(rows).toMatchObject([{
      entityType: "issue", actorType: "agent", actorId: agentId, agentId, runId,
      details: { identifier, blockedByIssueIds: next, addedBlockedByIssueIds: adding ? [blocker.id] : [],
        removedBlockedByIssueIds: operation === "clear" ? [blocker.id] : [], blockedByIssues: adding ? [blocker] : [],
        addedBlockedByIssues: adding ? [blocker] : [], removedBlockedByIssues: operation === "clear" ? [blocker] : [] },
    }]);
    if (operation === "clear private") {
      const details = JSON.stringify(rows[0]!.details);
      for (const value of Object.values(blocker)) expect(details).not.toContain(value);
    }
  });
});
