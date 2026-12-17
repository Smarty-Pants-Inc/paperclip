// test-budget:allow-standalone-db: a refusal a model reads is built by the gateway, the tool-access policy and the database together; embedded Postgres and the real gateway service, no unit mocks.
/**
 * What an agent reads when a policy refuses or holds its tool call is fixed text, a reason code and ids. A policy's
 * own description is the board's note: a rule that matches several tasks carries text about the others, so it never
 * reaches the agent that was refused.
 */
import { expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { heartbeatRuns, issueThreadInteractions, issues, routines, toolPolicies } from "@paperclipai/db";
import type { PluginToolDispatcher } from "../services/plugin-tool-dispatcher.js";
import { agentFacingExplanation } from "../services/tool-gateway.js";
import { grantLegacyPluginTools } from "./helpers/legacy-plugin-tools.js";
import {
  createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres,
  reviewNotePolicyRow, runSessionInput,
} from "./helpers/tool-gateway-service-harness.js";

const NOTE = "board note: private matter of another task, do not repeat";

function fixtureDispatcher(): PluginToolDispatcher {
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

describeToolGatewayEmbeddedPostgres("tool gateway: what a policy refusal tells the agent", () => {
  const h = createToolGatewayDbHarness();

  async function refusedBy(policyType: "block" | "require_approval" | "trust_rule+block", variant: "plain" | "routine" | "no_task" = "plain") {
    const f = await createRunFixture(h.db);
    let selectors: Record<string, unknown> = { toolName: "fixture:read_status" };
    let routineId: string | null = null;
    if (variant === "routine") {
      const [routine] = await h.db.insert(routines).values({ companyId: f.company.id, projectId: f.issue.projectId ?? null, title: "Mail intake", assigneeAgentId: f.agent.id } as never).returning();
      await h.db.update(issues).set({ originKind: "routine_execution", originId: routine!.id }).where(eq(issues.id, f.issue.id));
      selectors = { toolName: "fixture:read_status", routineIds: [routine!.id] };
      routineId = routine!.id;
    }
    if (variant === "no_task") {
      await h.db.update(heartbeatRuns).set({ issueId: null, nativeIssueId: null, contextSnapshot: {} }).where(eq(heartbeatRuns.id, f.run.id));
    }
    await grantLegacyPluginTools(h.db, f.company.id, "fixture");
    await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "Allow read fixture", policyType: "allow", priority: 500,
      selectors: { toolName: "fixture:read_status" } });
    if (policyType === "trust_rule+block") {
      // A remembered permission is read first; it cannot override the block that follows, and the refusal is the block's.
      await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "A remembered permission", description: NOTE, policyType: "trust_rule", priority: 0,
        selectors: { toolName: "fixture:read_status" }, config: { trustRule: { argumentFilters: { allowAny: true } } } });
      await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "A rule with a private note", description: NOTE, policyType: "block", priority: 10,
        selectors: { toolName: "fixture:read_status" } });
    } else await h.db.insert(toolPolicies).values({ companyId: f.company.id, name: "A rule with a private note", description: NOTE, policyType, priority: 0,
      selectors });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: fixtureDispatcher() });
    const error = await gateway.executePluginTool({
      actor: { type: "agent", companyId: f.company.id, agentId: f.agent.id, runId: f.run.id },
      tool: "fixture:read_status", parameters: {},
      runContext: { companyId: f.company.id, agentId: f.agent.id, runId: f.run.id, projectId: "" },
    }).then((result) => ({ result } as { result?: unknown; status?: number; message?: string; reasonCode?: string; details?: unknown }), (e: { status?: number; message?: string; reasonCode?: string; details?: unknown }) => e);
    if (routineId) await h.db.delete(routines).where(eq(routines.id, routineId));
    const cards = await h.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issue.id));
    return { error, cards };
  }

  it("a block never carries the policy's description to the agent", async () => {
    const { error } = await refusedBy("block");
    expect(error?.status).toBe(403);
    expect(error?.reasonCode).toBe("deny_policy_block");
    expect(JSON.stringify({ message: error?.message, details: error?.details })).not.toContain("private matter");
    expect(error?.message).toContain("blocked by policy");
  });

  it("a block that overrides a remembered permission never carries the policy's description either", async () => {
    const { error } = await refusedBy("trust_rule+block");
    expect(error?.status).toBe(403);
    expect(JSON.stringify({ message: error?.message, details: error?.details })).not.toContain("private matter");
  });

  for (const variant of ["routine", "no_task"] as const) {
    it(`a held call on a ${variant} run carries no policy description to the agent`, async () => {
      const { error, cards } = await refusedBy("require_approval", variant);
      expect(error?.status).toBeGreaterThanOrEqual(400);
      expect(JSON.stringify({ message: error?.message, details: error?.details, status: error?.status, code: error?.reasonCode })).not.toContain("private matter");
      expect(JSON.stringify(cards)).not.toContain("private matter");
    });
  }

  it("a held call (require approval) carries no policy description to the agent, in its error or in the card on the task", async () => {
    const { error, cards } = await refusedBy("require_approval");
    expect(error).toMatchObject({ status: 409, reasonCode: "approval_required" });
    expect(JSON.stringify({ message: error?.message, details: error?.details })).not.toContain("private matter");
    expect(cards.length).toBeGreaterThan(0);
    expect(JSON.stringify(cards)).not.toContain("private matter");
  });

  it("a reviewed connection tool held for approval carries no policy description in the agent's error", async () => {
    const f = await createRunFixture(h.db);
    await h.db.insert(toolPolicies).values({ ...reviewNotePolicyRow(f.company), description: NOTE });
    const gateway = createTestToolGatewayService(h.db);
    const session = await gateway.createSession(runSessionInput(f.company, f.agent, f.run));
    const error = await gateway.executeTool({
      sessionToken: session.token, tool: "mcp-remote-fixture:update_note", parameters: { noteId: "n1", body: "short" },
    }).then(() => null, (e: { status?: number; message?: string; reasonCode?: string; details?: unknown }) => e);
    expect(error?.reasonCode).toBe("approval_required");
    expect(JSON.stringify({ message: error?.message, details: error?.details })).not.toContain("private matter");
  });

  it("the text an agent may read replaces an approval policy's description and leaves every other explanation as it is", () => {
    expect(agentFacingExplanation({ reasonCode: "requires_approval_policy", explanation: NOTE })).toBe("Tool access requires approval.");
    expect(agentFacingExplanation({ reasonCode: "deny_policy_block", explanation: "Tool access is blocked by policy." })).toBe("Tool access is blocked by policy.");
    expect(agentFacingExplanation({ reasonCode: "requires_review_changed_tool", explanation: "Tool definition changed." })).toBe("Tool definition changed.");
  });
});
