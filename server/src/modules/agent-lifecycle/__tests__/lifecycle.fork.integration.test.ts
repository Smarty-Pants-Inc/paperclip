import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, caseAccessSources, caseHandoffs, cases, companies, issues, applyPendingMigrations, closeRegisteredClients, createDb, type Db } from "@paperclipai/db";
import { resolveExternalTestDatabaseUrl } from "../../../__tests__/helpers/external-test-database.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createAgentLifecycle } from "../../../services/agent-lifecycle.js";

// Fork rule: permanently purging an agent that a saved case handoff names is refused with 409
// agent_case_history_retained, so the handoff ledger keeps its agent records. Upstream's lifecycle.test.ts
// ("purges a terminated %s by removing its dormant case handoffs") expects deletion instead and is a known red.
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_AGENT_LIFECYCLE_TEST_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("agent purge with retained case handoffs (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (external) { await applyPendingMigrations(external); db = createDb(external, { maxConnections: 6 }); }
    else { database = await startEmbeddedPostgresTestDatabase("paperclip-agent-lifecycle-fork-"); db = createDb(database.connectionString); }
  }, 90_000);
  afterAll(async () => {
    if (external) await closeRegisteredClients(external);
    else await database?.cleanup();
  });

  async function caseFixture(state: "delivered" | "cancelled" | "pending_dispatch" = "delivered") {
    const companyId = randomUUID(), sourceId = randomUUID(), targetId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Case deletion", issuePrefix: `D${companyId.slice(0, 6)}` });
    await db.insert(agents).values([sourceId, targetId].map(id => ({ id, companyId,
      name: "Retained worker", status: "terminated", lifecycleState: "terminated" as const })));
    const [issue] = await db.insert(issues).values({ companyId, title: "Workflow task", status: "todo",
      assigneeAgentId: targetId }).returning();
    const [record] = await db.insert(cases).values({ companyId, caseNumber: 1, identifier: `D${companyId}-C1`,
      caseType: "deletion", title: "Workflow record", workIssueId: issue!.id }).returning();
    await db.insert(caseAccessSources).values({ companyId, caseId: record!.id, sourceKind: "issue", sourceId: issue!.id });
    const [handoff] = await db.insert(caseHandoffs).values({ companyId, caseId: record!.id, issueId: issue!.id,
      version: 1, fromAgentId: sourceId, toAgentId: targetId, phase: "verification", instructions: "Retain this history",
      actorType: "user", actorId: "board", wakeupRequestId: randomUUID(), idempotencyKey: randomUUID(),
      inputFingerprint: "fixture", state }).returning();
    return { companyId, sourceId, targetId, issue: issue!, record: record!, handoff: handoff! };
  }

  it.each(["sourceId", "targetId"] as const)("preserves history and explains why its %s cannot be purged", async role => {
    const f = await caseFixture();

    await expect(createAgentLifecycle(db).purgeAgent(f[role])).rejects.toMatchObject({ status: 409,
      details: { code: "agent_case_history_retained" } });

    expect(await db.select().from(caseHandoffs).where(eq(caseHandoffs.id, f.handoff.id))).toEqual([f.handoff]);
    expect(await db.select().from(issues).where(eq(issues.id, f.issue.id))).toEqual([f.issue]);
    expect(await db.select().from(agents).where(eq(agents.id, f[role]))).toMatchObject([{ lifecycleState: "terminated" }]);
  });
});
