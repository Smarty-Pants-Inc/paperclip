import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issues, projects, toolActionRequests, toolInvocations, toolPolicies, toolRateLimitCounters } from "@paperclipai/db";
import { initializeRunIdentity } from "../services/run-identity.js";
import { createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres,
  runSessionInput } from "./helpers/tool-gateway-service-harness.js";

// Exercise the shipped gateway's local fixture tools. No outside service or adapter is required.
describeToolGatewayEmbeddedPostgres("tool review after a project move", () => {
  const h = createToolGatewayDbHarness();
  const read = "mcp-remote-fixture:echo", write = "mcp-remote-fixture:update_note";
  async function prepare(from: "project" | "none" = "project", clear = false) {
    const { company, agent, issue, run } = await createRunFixture(h.db);
    const companyId = company.id;
    const [a, b] = await h.db.insert(projects).values([{ companyId, name: "Admitted" }, { companyId, name: "Current" }]).returning();
    const projectId = from === "project" ? a!.id : null;
    await h.db.update(issues).set({ projectId }).where(eq(issues.id, issue.id));
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue.id, admittedProjectId: projectId, projectId } })
      .where(eq(heartbeatRuns.id, run.id));
    await initializeRunIdentity(h.db, { companyId, runId: run.id, issueId: issue.id, responsibleUserId: null, cause: "company_default" });
    await h.db.update(issues).set({ projectId: clear ? null : b!.id }).where(eq(issues.id, issue.id));
    const gateway = createTestToolGatewayService(h.db);
    const session = await gateway.createSession(runSessionInput(company, agent, run));
    const rule = (policyType: "require_approval" | "block" | "allow" | "rate_limit", toolName: string, priority: number, target?: string) =>
      h.db.insert(toolPolicies).values({ companyId, name: `${toolName}-${policyType}`, policyType, priority,
        selectors: { toolName, ...(target ? { projectIds: [target] } : {}) },
        ...(policyType === "rate_limit" ? { config: { limit: 1, windowSeconds: 3600, keyBy: ["agent", "tool"] } } : {}) });
    const call = (message: string) => gateway.executeTool({ sessionToken: session.token, tool: read, parameters: { message } });
    return { gateway, companyId, issue, rule, call, a: a!.id, b: b!.id, session };
  }

  it("a move to no project still applies the old block before a global allow", async () => {
    const f = await prepare("project", true);
    await f.rule("allow", read, 10);
    await f.rule("block", read, 100, f.a);
    await expect(f.call("blocked")).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it("applies the third project's restrictions when a task moves again after the session opened", async () => {
    const f = await prepare();
    const [third] = await h.db.insert(projects).values({ companyId: f.companyId, name: "Third" }).returning();
    await f.rule("allow", read, 10, f.a);
    await f.rule("block", read, 100, third!.id);
    await expect(f.call("before second move")).resolves.toMatchObject({ status: "completed" });
    await h.db.update(issues).set({ projectId: third!.id }).where(eq(issues.id, f.issue.id));
    await expect(f.call("after second move")).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it.each(["project", "none"] as const)("executes an approved action once after a move from %s", async from => {
    const f = await prepare(from);
    await f.rule("allow", write, 10);
    await f.rule("require_approval", write, 100, f.b);
    await expect(f.gateway.executeTool({ sessionToken: f.session.token, tool: write, parameters: { noteId: "one", body: "Review" } }))
      .rejects.toMatchObject({ status: 409, reasonCode: "approval_required" });
    const [card] = await h.db.select().from(toolActionRequests);
    const approved = await f.gateway.approveActionRequest({ companyId: f.companyId, actionRequestId: card!.id, actor: { userId: "board-user" } });
    expect(approved).toMatchObject({ status: "executed" });
    expect(await h.db.select().from(toolInvocations).where(eq(toolInvocations.status, "succeeded"))).toHaveLength(1);
  });

  it("a destination approval alone grants neither visibility nor a review card", async () => {
    const f = await prepare();
    await f.rule("require_approval", write, 1, f.b);
    const visible = await f.gateway.listToolsForSession(f.session.token);
    expect(visible.map(tool => tool.name)).not.toContain(write);
    await expect(f.gateway.executeTool({ sessionToken: f.session.token, tool: write, parameters: { noteId: "one", body: "Review" } }))
      .rejects.toMatchObject({ status: 403 });
    expect(await h.db.select().from(toolActionRequests)).toHaveLength(0);
  });

  it.each(["global", "destination"] as const)("enforces the %s rate limit once, even before approval", async source => {
    const f = await prepare("none");
    await f.rule("rate_limit", read, 1, source === "destination" ? f.b : undefined);
    await f.rule("allow", read, 10);
    await expect(f.call("first")).resolves.toMatchObject({ status: "completed" });
    const counters = await h.db.select().from(toolRateLimitCounters);
    expect(counters.map(row => row.remaining)).toEqual([0]);
    await f.rule("require_approval", read, 5);
    await expect(f.call("second")).rejects.toMatchObject({ reasonCode: "rate_limited" });
    expect(await h.db.select().from(toolActionRequests)).toHaveLength(0);
  });
});
