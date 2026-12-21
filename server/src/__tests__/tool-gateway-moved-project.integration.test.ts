/**
 * A task is moved to another project after its run was admitted. The run's saved context still
 * names the project it was admitted with; the product otherwise lets that run finish on its admitted context and
 * applies the move at the next admission (execution-workspaces.ts). The tool gateway compared the saved project
 * with the task's CURRENT project and refused the run with 403 run_context_mismatch, which failed the setup read of
 * a company's connection instructions (setup_failed) and every later gateway call of the run.
 */
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issues, projects, toolActionRequests, toolInvocations, toolPolicies, toolProfileBindings, toolProfileEntries,
  toolProfiles } from "@paperclipai/db";
import type { PluginToolDispatcher } from "../services/plugin-tool-dispatcher.js";
import { toolAccessService } from "../services/tool-access.js";
import { ToolGatewayHttpError } from "../services/tool-gateway.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { grantLegacyPluginTools } from "./helpers/legacy-plugin-tools.js";
import {
  createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres, reviewNotePolicyRow, runSessionInput,
} from "./helpers/tool-gateway-service-harness.js";

const paragraph = "Use the release handbook before changing a deployment. Cite the relevant release checklist.";

function allowFixtureDispatcher(): PluginToolDispatcher {
  return {
    initialize: async () => {}, teardown: () => {},
    listToolsForAgent: () => [{ name: "fixture:read_status", displayName: "Read status", description: "Returns status.",
      parametersSchema: { type: "object" }, pluginId: "fixture-plugin" }],
    getTool: () => null,
    executeTool: async () => ({ pluginId: "fixture-plugin", toolName: "read_status", result: { data: { ok: true } } }),
    registerPluginTools: () => {}, unregisterPluginTools: () => {}, toolCount: () => 1,
    getRegistry: () => ({}) as never,
  } as unknown as PluginToolDispatcher;
}

describeToolGatewayEmbeddedPostgres("tool gateway: a task moved to another project after its run was admitted", () => {
  const h = createToolGatewayDbHarness();

  /** A run admitted with project A, then its task moved to project B. */
  async function movedTask() {
    const fixture = await createRunFixture(h.db);
    const [admitted, moved] = await h.db.insert(projects).values([
      { companyId: fixture.company.id, name: "Admitted project" }, { companyId: fixture.company.id, name: "Moved-to project" },
    ]).returning();
    await h.db.update(issues).set({ projectId: admitted!.id }).where(eq(issues.id, fixture.issue.id));
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: fixture.issue.id, projectId: admitted!.id } })
      .where(eq(heartbeatRuns.id, fixture.run.id));
    await h.db.update(issues).set({ projectId: moved!.id }).where(eq(issues.id, fixture.issue.id));
    return { ...fixture, admitted: admitted!, moved: moved! };
  }

  it("reads the company's connection instructions at setup instead of failing the run", async () => {
    const f = await movedTask();
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(h.db, f.company.id);
    const service = toolAccessService(h.db);
    await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text: paragraph } });
    await service.finishGalleryAppConnection(f.company.id, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [f.agent.id] },
    });
    const gateway = createTestToolGatewayService(h.db);
    const instructions = await gateway.resolveConnectionInstructionsForRun({ companyId: f.company.id, agentId: f.agent.id, runId: f.run.id });
    expect(instructions?.text ?? "").toContain(paragraph);
  });

  async function allowedFixtureTool(f: Awaited<ReturnType<typeof movedTask>>) {
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow read fixture", policyType: "allow",
      selectors: { toolName: "fixture:read_status" } });
    return createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
  }
  const callTool = (gateway: ReturnType<typeof createTestToolGatewayService>, f: Awaited<ReturnType<typeof movedTask>>, projectId?: string) =>
    gateway.executePluginTool({ actor: { type: "agent", companyId: f.company.id, agentId: f.agent.id, runId: f.run.id },
      tool: "fixture:read_status", parameters: {},
      runContext: { companyId: f.company.id, agentId: f.agent.id, runId: f.run.id, projectId: projectId ?? "" } });
  const succeeded = async () => (await h.db.select().from(toolInvocations)).filter(row => row.status === "succeeded");
  const blockIn = (f: Awaited<ReturnType<typeof movedTask>>, projectId: string) => h.db.insert(toolPolicies).values({
    companyId: f.company.id, name: "Blocked in a project", policyType: "block", priority: 0,
    selectors: { toolName: "fixture:read_status", projectIds: [projectId] } });

  it("(1) lets the run open a gateway session and call a tool on the project it was admitted with", async () => {
    const f = await movedTask();
    const gateway = await allowedFixtureTool(f);
    const session = await gateway.createSession(runSessionInput(f.company, f.agent, f.run));
    expect(session.projectId).toBe(f.admitted.id);
    for (const projectId of [undefined, f.admitted.id]) {
      await expect(callTool(gateway, f, projectId)).resolves.toMatchObject({ pluginId: "fixture-plugin", toolName: "read_status" });
    }
    expect(await h.db.select().from(toolInvocations)).toHaveLength(2);
  });

  it("(1b) keeps the run's own tool session usable after the move: its search is not refused as a changed task", async () => {
    const f = await movedTask();
    const gateway = await allowedFixtureTool(f);
    const session = await gateway.createSession(runSessionInput(f.company, f.agent, f.run));
    expect(session.projectId).toBe(f.admitted.id);
    const binding = { companyId: f.company.id, agentId: f.agent.id, runId: f.run.id, issueId: f.issue.id, sessionToken: session.token };
    await expect(gateway.searchRunTools({ ...binding, query: "" })).resolves.toMatchObject({ tools: expect.any(Array) });
    // The session still belongs to its own task only.
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issue.id, projectId: f.moved.id } })
      .where(eq(heartbeatRuns.id, f.run.id));
    await expect(gateway.searchRunTools({ ...binding, query: "" })).rejects.toMatchObject({ reasonCode: "run_tool_scope_mismatch" });
  });

  it("(2) refuses a tool the project the task moved INTO blocks", async () => {
    const f = await movedTask();
    const gateway = await allowedFixtureTool(f);
    await blockIn(f, f.moved.id);
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(2b) refuses a tool a profile of the project the task moved INTO excludes", async () => {
    const f = await movedTask();
    const gateway = await allowedFixtureTool(f);
    const [profile] = await h.db.insert(toolProfiles).values({ companyId: f.company.id, profileKey: `moved-${f.moved.id}`,
      name: "Moved-to project", defaultAction: "allow" }).returning();
    await h.db.insert(toolProfileBindings).values({ companyId: f.company.id, profileId: profile!.id, targetType: "project", targetId: f.moved.id });
    await h.db.insert(toolProfileEntries).values({ companyId: f.company.id, profileId: profile!.id, selectorType: "tool_name",
      effect: "exclude", toolName: "fixture:read_status" });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it.each([
    ["the same default priority, the allow older", { allow: 100, block: 100 }],
    ["an allow that outranks the block (lower priority number)", { allow: 50, block: 100 }],
  ])("(2c) a block of the project the task moved INTO refuses before an allow of the admitted project: %s", async (_label, priority) => {
    const f = await movedTask();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow in the admitted project", policyType: "allow", priority: priority.allow,
      selectors: { toolName: "fixture:read_status", projectIds: [f.admitted.id] } });
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Block in the moved-to project", policyType: "block", priority: priority.block,
      selectors: { toolName: "fixture:read_status", projectIds: [f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it.each([
    ["an allow of the admitted project that outranks it", { allow: 50, block: 100 }],
    ["an older allow at the same priority", { allow: 100, block: 100 }],
  ])("(2e) a block that matches BOTH the admitted and the moved-to project still refuses before an allow of the admitted project: %s", async (_label, priority) => {
    const f = await movedTask();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow in the admitted project", policyType: "allow", priority: priority.allow,
      selectors: { toolName: "fixture:read_status", projectIds: [f.admitted.id] } });
    // One block that selects both projects: the moved-to project alone would refuse the call.
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Block in either project", policyType: "block", priority: priority.block,
      selectors: { toolName: "fixture:read_status", projectIds: [f.admitted.id, f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it.each([
    ["an allow at priority 10 against a block at 100", { allow: 10, block: 100 }],
    ["an older allow at the same priority", { allow: 100, block: 100 }],
  ])("(2f) a block that selects only the ADMITTED project still refuses after the move, before any grant: %s", async (_label, priority) => {
    const f = await movedTask();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow everywhere", policyType: "allow", priority: priority.allow,
      selectors: { toolName: "fixture:read_status" } });
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Block in the admitted project", policyType: "block", priority: priority.block,
      selectors: { toolName: "fixture:read_status", projectIds: [f.admitted.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(2h) after a move to NO project, a block that selects only the admitted project still refuses before a global allow", async () => {
    const f = await movedTask();
    await h.db.update(issues).set({ projectId: null }).where(eq(issues.id, f.issue.id));
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow everywhere", policyType: "allow", priority: 10,
      selectors: { toolName: "fixture:read_status" } });
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Block in the admitted project", policyType: "block", priority: 100,
      selectors: { toolName: "fixture:read_status", projectIds: [f.admitted.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(2i) a required approval of the project the task moved INTO never grants a call: with no grant, the call is refused, not asked", async () => {
    const f = await movedTask();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Approval in the moved-to project", policyType: "require_approval",
      selectors: { toolName: "fixture:read_status", projectIds: [f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_default" });
    expect(await h.db.select().from(toolActionRequests)).toHaveLength(0);
  });

  it("(2j) approving the required approval of the project the task moved INTO runs the call on the admitted project", async () => {
    const f = await movedTask();
    // Real runner calls carry immutable identity in their signed approval.
    await initializeRunIdentity(h.db, { companyId: f.company.id, runId: f.run.id, issueId: f.issue.id, responsibleUserId: null, cause: "company_default" });
    await h.db.insert(toolPolicies).values([
      { companyId: f.company.id, name: "Allow note writes", policyType: "allow", priority: 10, selectors: { toolName: "mcp-remote-fixture:update_note" } },
      { ...reviewNotePolicyRow(f.company), priority: 100, selectors: { toolName: "mcp-remote-fixture:update_note", projectIds: [f.moved.id] } },
    ]);
    const gateway = createTestToolGatewayService(h.db);
    const session = await gateway.createSession(runSessionInput(f.company, f.agent, f.run));
    expect(session.projectId).toBe(f.admitted.id);
    await expect(gateway.executeTool({ sessionToken: session.token, tool: "mcp-remote-fixture:update_note",
      parameters: { noteId: "n1", body: "reviewed body" } })).rejects.toMatchObject({ reasonCode: "approval_required" });
    const [actionRequest] = await h.db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, f.company.id));
    // The approved call is rebuilt on the run's admitted project, which the run's saved context names.
    await expect(gateway.approveActionRequest({ companyId: f.company.id, actionRequestId: actionRequest!.id, actor: { userId: "board-user" } }))
      .resolves.toMatchObject({ status: "executed", resultSummary: expect.stringContaining("bodyLength") });
  });

  /** A run admitted under NO project (saved as an explicit null), whose task is now in a project. */
  async function admittedWithNoProject() {
    const f = await movedTask();
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issue.id, admittedProjectId: null } }).where(eq(heartbeatRuns.id, f.run.id));
    return f;
  }

  it("(8) a run admitted under no project gets no grant from the project its task is in now, and that project's blocks apply", async () => {
    const f = await admittedWithNoProject();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow only in the project the task is in now", policyType: "allow",
      selectors: { toolName: "fixture:read_status", projectIds: [f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403 });
    await blockIn(f, f.moved.id);
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(8b) a run admitted under no project still runs where no policy refuses, and refuses a caller that names the project its task is in", async () => {
    const f = await admittedWithNoProject();
    const gateway = await allowedFixtureTool(f);
    await expect(callTool(gateway, f)).resolves.toMatchObject({ toolName: "read_status" });
    await expect(callTool(gateway, f, f.moved.id)).rejects.toMatchObject({ status: 403, reasonCode: "run_context_mismatch" });
  });

  it.each([
    ["a task moved from NO project into the project", "none"],
    ["a task moved from another project into the project", "other"],
  ] as const)("(2g) a required approval of the project the task moved INTO is asked before a global allow: %s", async (_label, from) => {
    const f = from === "none" ? await admittedWithNoProject() : await movedTask();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow everywhere", policyType: "allow", priority: 10,
      selectors: { toolName: "fixture:read_status" } });
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Approval in the moved-to project", policyType: "require_approval", priority: 100,
      selectors: { toolName: "fixture:read_status", projectIds: [f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 409, message: "Tool action requires approval" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(2d) without the move, the same admitted-project allow still lets the call through (guard)", async () => {
    const f = await movedTask();
    await h.db.update(issues).set({ projectId: f.admitted.id }).where(eq(issues.id, f.issue.id));
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow in the admitted project", policyType: "allow",
      selectors: { toolName: "fixture:read_status", projectIds: [f.admitted.id] } });
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Block in the other project", policyType: "block",
      selectors: { toolName: "fixture:read_status", projectIds: [f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).resolves.toMatchObject({ toolName: "read_status" });
  });

  it("(3) still refuses a tool the project the task moved OUT OF blocks", async () => {
    const f = await movedTask();
    const gateway = await allowedFixtureTool(f);
    await blockIn(f, f.admitted.id);
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    await expect(callTool(gateway, f, f.admitted.id)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(4) still refuses a caller that names a project other than the run's saved one", async () => {
    const f = await movedTask();
    const gateway = await allowedFixtureTool(f);
    await expect(gateway.createSession({ ...runSessionInput(f.company, f.agent, f.run), projectId: f.moved.id }))
      .rejects.toMatchObject({ status: 403, reasonCode: "run_context_mismatch" } satisfies Partial<ToolGatewayHttpError>);
    await expect(callTool(gateway, f, f.moved.id))
      .rejects.toMatchObject({ status: 403, reasonCode: "run_context_mismatch" } satisfies Partial<ToolGatewayHttpError>);
    expect(await h.db.select().from(toolInvocations)).toEqual([]);
  });

  /**
   * What preparation persists after a move: heartbeat.ts re-reads the task's LIVE project into context.projectId so the
   * run works in the moved-to project's workspace, while the run keeps the project it was admitted under in
   * admittedProjectId (admitted-project.ts). The gateway must decide on the admitted one.
   */
  async function preparedAfterMove() {
    const f = await movedTask();
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issue.id, projectId: f.moved.id, admittedProjectId: f.admitted.id } })
      .where(eq(heartbeatRuns.id, f.run.id));
    return f;
  }

  it("(5) after preparation re-read the live project, still refuses a tool the ADMITTED project blocks", async () => {
    const f = await preparedAfterMove();
    const gateway = await allowedFixtureTool(f);
    await blockIn(f, f.admitted.id);
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(6) after preparation, a grant that only the project the task moved INTO has does not apply", async () => {
    const f = await preparedAfterMove();
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow only in the moved-to project", policyType: "allow",
      selectors: { toolName: "fixture:read_status", projectIds: [f.moved.id] } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: allowFixtureDispatcher() });
    await expect(callTool(gateway, f)).rejects.toMatchObject({ status: 403 });
    expect(await succeeded()).toHaveLength(0);
  });

  it("(7) after preparation, a caller naming the live project is still refused; the admitted project is accepted", async () => {
    const f = await preparedAfterMove();
    const gateway = await allowedFixtureTool(f);
    await expect(callTool(gateway, f, f.moved.id)).rejects.toMatchObject({ status: 403, reasonCode: "run_context_mismatch" });
    await expect(callTool(gateway, f, f.admitted.id)).resolves.toMatchObject({ toolName: "read_status" });
  });

  it("still refuses a caller-supplied project that is not the issue's when the run saved none (guard)", async () => {
    const fixture = await createRunFixture(h.db);
    const [issueProject, other] = await h.db.insert(projects).values([
      { companyId: fixture.company.id, name: "Issue project" }, { companyId: fixture.company.id, name: "Other project" },
    ]).returning();
    await h.db.update(issues).set({ projectId: issueProject!.id }).where(eq(issues.id, fixture.issue.id));
    const gateway = createTestToolGatewayService(h.db);
    await expect(gateway.createSession({ ...runSessionInput(fixture.company, fixture.agent, fixture.run), projectId: other!.id }))
      .rejects.toMatchObject({ status: 403, reasonCode: "run_context_mismatch" } satisfies Partial<ToolGatewayHttpError>);
  });
});
