// test-budget:allow-standalone-db: what a run's saved context grants is decided by the tool-access policy over the run, task, project, routine, profile and policy rows together; embedded Postgres, no mocks.
/**
 * A run keeps the context it was admitted with. Two rules keep that context from granting more than it should:
 * - a task that moved to another project: the blocks of the project it moved to refuse before any grant, whatever
 *   the policies' priorities (priority orders policies within one project, not across the move);
 * - a routine's permissions come only from a task the server bound to the run, never from a task id a caller
 *   supplied for a run that has none.
 */
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, createDb, heartbeatRuns, issues, projects, routines, toolApplications, toolCatalogEntries, toolConnections,
  toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles,
} from "@paperclipai/db";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Db = ReturnType<typeof createDb>;

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a run's saved context and what it grants", () => {
  let db: Db;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-run-context-grants-");
    db = createDb(temp.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  async function seed() {
    const [company] = await db.insert(companies).values({ name: `Run context ${randomUUID()}`, issuePrefix: `RC${randomUUID().slice(0, 6).toUpperCase()}` }).returning();
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Agent", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [admitted, moved] = await db.insert(projects).values([{ companyId, name: "Admitted" }, { companyId, name: "Moved to" }]).returning();
    const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: `fixture-${randomUUID()}`, name: "Fixture", type: "mcp_http", status: "active" }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId, applicationId: application!.id, name: "Connection", uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true, config: { url: "https://example.invalid/mcp" },
    }).returning();
    const [entry] = await db.insert(toolCatalogEntries).values({
      companyId, applicationId: application!.id, connectionId: connection!.id, name: "send_email", toolName: "send_email", riskLevel: "write",
      versionHash: randomUUID(), schemaHash: randomUUID(),
    }).returning();
    return { companyId, agentId: agent!.id, admittedId: admitted!.id, movedId: moved!.id, connectionId: connection!.id, entryId: entry!.id };
  }
  type Seed = Awaited<ReturnType<typeof seed>>;

  async function profileFor(s: Seed, target: { targetType: "agent" | "routine"; targetId: string }) {
    const [profile] = await db.insert(toolProfiles).values({ companyId: s.companyId, profileKey: `p-${randomUUID()}`, name: "Send email", defaultAction: "deny" }).returning();
    await db.insert(toolProfileBindings).values({ companyId: s.companyId, profileId: profile!.id, ...target });
    await db.insert(toolProfileEntries).values({ companyId: s.companyId, profileId: profile!.id, selectorType: "tool_name", effect: "include", toolName: "send_email" });
  }

  const decide = (s: Seed, runContext: Record<string, unknown>) => toolAccessPolicyService(db).decide({
    companyId: s.companyId,
    actor: { actorType: "agent", actorId: s.agentId, agentId: s.agentId },
    runContext,
    request: { connectionId: s.connectionId, catalogEntryId: s.entryId, toolName: "send_email" },
  } as never);

  it("a block of the project a task moved to refuses before an older allow at the same priority", async () => {
    const s = await seed();
    await profileFor(s, { targetType: "agent", targetId: s.agentId });
    const [task] = await db.insert(issues).values({ companyId: s.companyId, projectId: s.admittedId, title: "Task", status: "in_progress", assigneeAgentId: s.agentId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: s.companyId, agentId: s.agentId, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: task!.id, projectId: s.admittedId },
    }).returning();
    // The allow is older and both have the default priority: in one project the allow would be read first.
    await db.insert(toolPolicies).values({ companyId: s.companyId, name: "Allow send", policyType: "allow", selectors: { toolName: "send_email" } });
    await db.insert(toolPolicies).values({ companyId: s.companyId, name: "Block in the moved-to project", policyType: "block", selectors: { toolName: "send_email", projectIds: [s.movedId] } });
    expect(await decide(s, { heartbeatRunId: run!.id })).toMatchObject({ allowed: true });
    await db.update(issues).set({ projectId: s.movedId }).where(eq(issues.id, task!.id));
    expect(await decide(s, { heartbeatRunId: run!.id })).toMatchObject({ allowed: false, reasonCode: "deny_policy_block" });
  });

  it("on a move, a block of EITHER project (the admitted one, both, or the moved-to one) refuses before any grant, at any priority", async () => {
    const cases: Array<{ name: string; block: (s: Seed) => Record<string, unknown>; blockPriority: number; allowPriority: number }> = [
      { name: "a block of the admitted project only, an older allow", block: (s) => ({ toolName: "send_email", projectIds: [s.admittedId] }), blockPriority: 100, allowPriority: 100 },
      { name: "a block of both projects (no project selector), an older allow", block: () => ({ toolName: "send_email" }), blockPriority: 100, allowPriority: 100 },
      { name: "a block of the moved-to project, an allow of a lower number", block: (s) => ({ toolName: "send_email", projectIds: [s.movedId] }), blockPriority: 100, allowPriority: 10 },
      { name: "a block of the admitted project, an allow of a lower number", block: (s) => ({ toolName: "send_email", projectIds: [s.admittedId] }), blockPriority: 100, allowPriority: 10 },
    ];
    for (const entry of cases) {
      const s = await seed();
      await profileFor(s, { targetType: "agent", targetId: s.agentId });
      const [task] = await db.insert(issues).values({ companyId: s.companyId, projectId: s.admittedId, title: "Task", status: "in_progress", assigneeAgentId: s.agentId }).returning();
      const [run] = await db.insert(heartbeatRuns).values({
        companyId: s.companyId, agentId: s.agentId, invocationSource: "assignment", status: "running",
        contextSnapshot: { issueId: task!.id, projectId: s.admittedId },
      }).returning();
      await db.insert(toolPolicies).values({ companyId: s.companyId, name: "Allow send", policyType: "allow", priority: entry.allowPriority, selectors: { toolName: "send_email" } });
      await db.insert(toolPolicies).values({ companyId: s.companyId, name: entry.name, policyType: "block", priority: entry.blockPriority, selectors: entry.block(s) });
      await db.update(issues).set({ projectId: s.movedId }).where(eq(issues.id, task!.id));
      expect(await decide(s, { heartbeatRunId: run!.id }), entry.name).toMatchObject({ allowed: false, reasonCode: "deny_policy_block" });
    }
  });

  it("a routine's profile is granted only through a task the server bound to the run", async () => {
    const s = await seed();
    const [routine] = await db.insert(routines).values({ companyId: s.companyId, projectId: s.admittedId, title: "Routine", assigneeAgentId: s.agentId }).returning();
    await profileFor(s, { targetType: "routine", targetId: routine!.id });
    const [task] = await db.insert(issues).values({
      companyId: s.companyId, projectId: s.admittedId, title: "Routine task", status: "in_progress", assigneeAgentId: s.agentId,
      originKind: "routine_execution", originId: routine!.id,
    }).returning();
    const bound = await db.insert(heartbeatRuns).values({
      companyId: s.companyId, agentId: s.agentId, invocationSource: "assignment", status: "running", contextSnapshot: { issueId: task!.id, projectId: s.admittedId },
    }).returning().then((rows) => rows[0]!);
    expect(await decide(s, { heartbeatRunId: bound.id })).toMatchObject({ allowed: true, reasonCode: "allow_profile" });
    // A run with no task of its own (an unscoped heartbeat) names none to a caller: the caller's task id grants nothing.
    const unbound = await db.insert(heartbeatRuns).values({
      companyId: s.companyId, agentId: s.agentId, invocationSource: "timer", status: "running", contextSnapshot: {},
    }).returning().then((rows) => rows[0]!);
    expect(await decide(s, { heartbeatRunId: unbound.id, issueId: task!.id })).toMatchObject({ allowed: false });
  });
});
