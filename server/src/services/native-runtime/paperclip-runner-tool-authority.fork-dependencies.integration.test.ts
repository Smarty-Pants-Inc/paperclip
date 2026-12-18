// test-budget:allow-standalone-db: exercise native receipts and dependency wake history together without the route suite's fixtures.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { activityRoutes } from "../../routes/activity.js";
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

  async function fixture(privateBlocker = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const issuePrefix = `D${companyId.slice(0, 7)}`;
    const identifier = `${issuePrefix}-1`;
    const blocker = { id: randomUUID(), title: "Dependency", identifier: `${issuePrefix}-2` };
    const now = Date.now();
    await db.insert(companies).values({ id: companyId, name: "Dependencies", issuePrefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "running" });
    await db.insert(issues).values([
      { companyId, id: issueId, identifier, title: "Work", status: "todo", assigneeAgentId: agentId },
      { companyId, ...blocker, status: "todo", visibility: privateBlocker ? "private" : "open" },
    ]);
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, issueId, status: "failed", finishedAt: new Date(now - 10_000) },
      { companyId, agentId, issueId, id: runId, status: "running", runtimeMode: "native", nativeIssueId: issueId },
    ]);
    await issueService(db).checkout(issueId, agentId, ["todo"], runId);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const set = (idempotencyKey: string, blockedByTaskIds: string[]) => authority.execute({ tool: "set_dependencies", callId: randomUUID(),
      arguments: { idempotencyKey, blockedByTaskIds } });
    const history = () => db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.blockers_updated")));
    return { companyId, agentId, issueId, runId, identifier, blocker, now, set, history };
  }

  it.each(["add", "clear", "clear private"])("records the agent and run once on %s and resets the failure streak", async (operation) => {
    const { companyId, agentId, issueId, runId, identifier, blocker, now, set, history } = await fixture(operation === "clear private");
    // The earlier failure happened with this set of blockers. On clear, no new
    // relation timestamp remains; only the activity can tell the breaker it changed.
    const adding = operation === "add";
    if (!adding) await db.insert(issueRelations).values({ companyId, type: "blocks", issueId: blocker.id,
      relatedIssueId: issueId, createdAt: new Date(now - 20_000) });
    const circuit = (blockerIssueIds: string[]) => readDependencyWakeCircuit(db, { companyId, agentId, issueId, blockerIssueIds, now });
    await expect(circuit(adding ? [] : [blocker.id])).resolves.toMatchObject({ state: "backoff", consecutiveFailures: 1 });

    const next = adding ? [blocker.id] : [];
    await expect(set("edit", next)).resolves.toMatchObject({ disposition: "applied" });
    await expect(issueService(db).getDependencyReadiness(issueId)).resolves.toMatchObject({ blockerIssueIds: next });
    expect.soft(await circuit(next)).toEqual({ state: "closed", consecutiveFailures: 0 });
    await set("edit", next); // receipt replay
    await set("unchanged", next); // new call, same set
    const rows = await history();
    const reference = { id: blocker.id, identifier: blocker.identifier };
    expect(rows).toMatchObject([{
      entityType: "issue", actorType: "agent", actorId: agentId, agentId, runId,
      details: { identifier, blockedByIssueIds: next, addedBlockedByIssueIds: adding ? [blocker.id] : [],
        removedBlockedByIssueIds: operation === "clear" ? [blocker.id] : [], blockedByIssues: adding ? [reference] : [],
        addedBlockedByIssues: adding ? [reference] : [], removedBlockedByIssues: operation === "clear" ? [reference] : [] },
    }]);
    if (operation === "clear private") {
      const details = JSON.stringify(rows[0]!.details);
      for (const value of Object.values(blocker)) expect(details).not.toContain(value);
    }
  });

  it("records an uppercase UUID as an addition and ignores changes of spelling", async () => {
    const { blocker, set, history } = await fixture();
    await set("upper", [blocker.id.toUpperCase()]);
    await set("same lower", [blocker.id]);
    await set("same upper", [blocker.id.toUpperCase()]);
    expect(await history()).toMatchObject([{ details: {
      blockedByIssueIds: [blocker.id], addedBlockedByIssueIds: [blocker.id], removedBlockedByIssueIds: [],
    } }]);
  });

  it("does not expose a formerly open blocker's title in another task's activity after it becomes private", async () => {
    const { companyId, issueId, blocker, set, history } = await fixture();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "member", status: "active" });
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, source: "session", companyIds: [companyId] };
      next();
    });
    app.use("/api", activityRoutes(db));
    const read = (id: string) => request(app).get(`/api/issues/${id}/activity`);
    await set("add", [blocker.id]);
    await read(blocker.id).expect(200);
    await issueService(db).update(blocker.id, { visibility: "private" });
    await read(blocker.id).expect(403);
    const response = await read(issueId).expect(200);
    expect(response.body).toContainEqual(expect.objectContaining({ action: "issue.blockers_updated" }));
    expect(JSON.stringify(response.body)).not.toContain(blocker.title);
    expect(JSON.stringify(await history())).not.toContain(blocker.title);
  });
});
