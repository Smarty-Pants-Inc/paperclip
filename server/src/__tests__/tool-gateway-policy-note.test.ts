// test-budget:allow-standalone-db: a refusal a model reads is built by the gateway, the tool-access policy and the database together; embedded Postgres and the real gateway service, no unit mocks.
/**
 * What an agent reads when a policy refuses or holds its tool call is fixed text, a reason code and ids. A policy's
 * own description is the board's note: a rule that matches several tasks carries text about the others, so it never
 * reaches the agent that was refused.
 */
import { expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { issueThreadInteractions, toolPolicies } from "@paperclipai/db";
import type { PluginToolDispatcher } from "../services/plugin-tool-dispatcher.js";
import { grantLegacyPluginTools } from "./helpers/legacy-plugin-tools.js";
import {
  createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres,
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

  async function refusedBy(policyType: "block" | "require_approval" | "trust_rule+block") {
    const f = await createRunFixture(h.db);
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
      selectors: { toolName: "fixture:read_status" } });
    const gateway = createTestToolGatewayService(h.db, { pluginToolDispatcher: fixtureDispatcher() });
    const error = await gateway.executePluginTool({
      actor: { type: "agent", companyId: f.company.id, agentId: f.agent.id, runId: f.run.id },
      tool: "fixture:read_status", parameters: {},
      runContext: { companyId: f.company.id, agentId: f.agent.id, runId: f.run.id, projectId: "" },
    }).then((result) => ({ result } as { result?: unknown; status?: number; message?: string; reasonCode?: string; details?: unknown }), (e: { status?: number; message?: string; reasonCode?: string; details?: unknown }) => e);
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

  it("a held call (require approval) carries no policy description to the agent, in its error or in the card on the task", async () => {
    const { error, cards } = await refusedBy("require_approval");
    expect(error).toMatchObject({ status: 409, reasonCode: "approval_required" });
    expect(JSON.stringify({ message: error?.message, details: error?.details })).not.toContain("private matter");
    expect(cards.length).toBeGreaterThan(0);
    expect(JSON.stringify(cards)).not.toContain("private matter");
  });
});
