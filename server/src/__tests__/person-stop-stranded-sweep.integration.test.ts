// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream recovery suites so upstream syncs merge cleanly; it needs the real heartbeat service and its own company, agent and run fixtures
import { randomUUID as id } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns as runs, issues, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";

let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("person-stop-stranded-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

/** The stranded-work sweep stands down for a run a person stopped, whatever status it settled in. */
async function strandedAfter(resultJson: Record<string, unknown>) {
  const companyId = id(), issueId = id(), agentId = id(), userId = id(), run = id();
  const ended = new Date(Date.now() - 20 * 60_000);
  await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: ended, updatedAt: ended });
  await db.insert(companies).values({ id: companyId, name: "Stranded", issuePrefix: `S${companyId.slice(0, 5).toUpperCase()}`,
    defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Pi", role: "engineer", status: "idle", adapterType: "process",
    runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Stranded", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
  await db.insert(runs).values({ id: run, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
    errorCode: "native_session_interrupted", error: "A person stopped this run while it waited for its owner to release it.",
    invocationSource: "issue", triggerDetail: "comment", createdAt: new Date(ended.getTime() - 60_000), startedAt: new Date(ended.getTime() - 60_000),
    finishedAt: ended, responsibleUserId: userId, contextSnapshot: { issueId }, resultJson });
  const result = await heartbeatService(db).reconcileStrandedAssignedIssues({ issueId });
  const others = (await db.select().from(runs).where(eq(runs.companyId, companyId))).filter(row => row.id !== run);
  const [after] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
  return { exempted: result.operatorCancelExempted, others: others.length, status: after!.status };
}

describe("a failed run a person stopped, and the stranded-work sweep", () => {
  it("is the person's move: no wake, no escalation, the task is left as it is", async () => {
    const stopped = await strandedAfter({ personStop: { requestedAt: new Date(Date.now() - 21 * 60_000).toISOString() } });
    expect(stopped).toEqual({ exempted: 1, others: 0, status: "in_progress" });
  });

  it("a restart-class failure nobody stopped is still the sweep's to recover", async () => {
    const unstopped = await strandedAfter({});
    expect(unstopped.exempted).toBe(0);
  });
});
