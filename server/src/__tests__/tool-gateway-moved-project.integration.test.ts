import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issues, projects, toolInvocations, toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { toolAccessService } from "../services/tool-access.js";
import {
  createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres, runSessionInput,
} from "./helpers/tool-gateway-service-harness.js";

const paragraph = "Use the release handbook before changing a deployment. Cite the relevant release checklist.";
const toolName = "mcp-remote-fixture:echo";

describeToolGatewayEmbeddedPostgres("tool gateway: a task moved to another project after its run was admitted", () => {
  const h = createToolGatewayDbHarness();

  async function movedTask(mode: "legacy" | "prepared" | "none" = "legacy") {
    const fixture = await createRunFixture(h.db);
    const companyId = fixture.company.id;
    const [admitted, moved] = await h.db.insert(projects).values([
      { companyId, name: "Admitted project" }, { companyId, name: "Moved-to project" },
    ]).returning();
    const a = admitted!.id, b = moved!.id;
    const issueId = fixture.issue.id;
    await h.db.update(issues).set({ projectId: mode === "none" ? null : a }).where(eq(issues.id, issueId));
    await h.db.update(heartbeatRuns).set({ contextSnapshot: mode === "none" ? { issueId, admittedProjectId: null }
      : mode === "prepared" ? { issueId, projectId: b, admittedProjectId: a } : { issueId, projectId: a } })
      .where(eq(heartbeatRuns.id, fixture.run.id));
    await h.db.update(issues).set({ projectId: b }).where(eq(issues.id, issueId));
    const gateway = createTestToolGatewayService(h.db);
    const rule = (policyType: "allow" | "block", projectIds?: string[], priority = 100) => h.db.insert(toolPolicies).values({
      companyId, name: `Fixture ${policyType}`, policyType, priority, selectors: { toolName, ...(projectIds ? { projectIds } : {}) },
    });
    const session = (projectId?: string) => gateway.createSession({ ...runSessionInput(fixture.company, fixture.agent, fixture.run),
      ...(projectId ? { projectId } : {}) });
    const call = async (projectId?: string) => gateway.executeTool({ sessionToken: (await session(projectId)).token,
      tool: toolName, parameters: { message: "fixture" } });
    return { ...fixture, a, b, companyId, gateway, rule, session, call };
  }
  const succeeded = async () => h.db.select().from(toolInvocations).where(eq(toolInvocations.status, "succeeded"));
  const mismatch = { status: 403, reasonCode: "run_context_mismatch" };
  const blocked = { status: 403, reasonCode: "deny_policy_block" };

  it("reads the company's connection instructions at setup instead of failing the run", async () => {
    const f = await movedTask();
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(h.db, f.companyId);
    const service = toolAccessService(h.db);
    await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text: paragraph } });
    await service.finishGalleryAppConnection(f.companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [f.agent.id] },
    });
    const instructions = await f.gateway.resolveConnectionInstructionsForRun({ companyId: f.companyId, agentId: f.agent.id, runId: f.run.id });
    expect(instructions?.text ?? "").toContain(paragraph);
  });

  it.each(["legacy", "prepared"] as const)("keeps the saved project and refuses a caller naming any other one: %s", async mode => {
    const f = await movedTask(mode);
    await f.rule("allow", [f.a]);
    expect((await f.session()).projectId).toBe(f.a);
    await expect(f.call(f.b)).rejects.toMatchObject(mismatch);
    await expect(f.call(f.a)).resolves.toMatchObject({ status: "completed" });
    expect(await succeeded()).toHaveLength(1);
  });

  it("refuses a tool excluded by a destination profile", async () => {
    const f = await movedTask();
    await f.rule("allow");
    const [profile] = await h.db.insert(toolProfiles).values({ companyId: f.companyId, profileKey: `moved-${f.b}`,
      name: "Moved-to project", defaultAction: "allow" }).returning();
    await h.db.insert(toolProfileBindings).values({ companyId: f.companyId, profileId: profile!.id, targetType: "project", targetId: f.b });
    await h.db.insert(toolProfileEntries).values({ companyId: f.companyId, profileId: profile!.id, selectorType: "tool_name",
      effect: "exclude", toolName });
    await expect(f.call()).rejects.toMatchObject(blocked);
  });

  for (const block of ["admitted", "destination", "both"] as const) {
    it.each([10, 100])(`checks a ${block} block even before an older allow at priority %i`, async priority => {
      const f = await movedTask("prepared");
      await f.rule("allow", block === "admitted" ? undefined : [f.a], priority);
      await f.rule("block", block === "both" ? [f.a, f.b] : [block === "admitted" ? f.a : f.b]);
      await expect(f.call()).rejects.toMatchObject(blocked);
      expect(await succeeded()).toHaveLength(0);
    });
  }

  it.each(["none", "prepared"] as const)("imports destination blocks but not destination grants: %s", async mode => {
    const f = await movedTask(mode);
    await f.rule("allow", [f.b]);
    await expect(f.call()).rejects.toMatchObject({ status: 403 });
    await expect(f.call(f.b)).rejects.toMatchObject(mismatch);
    await f.rule("block", [f.b]);
    await expect(f.call()).rejects.toMatchObject(blocked);
    expect(await succeeded()).toHaveLength(0);
  });

  it("a run admitted without a project still receives a global grant", async () => {
    const f = await movedTask("none");
    await f.rule("allow");
    await expect(f.call()).resolves.toMatchObject({ status: "completed" });
  });

  it("without a move the admitted grant still applies", async () => {
    const f = await movedTask();
    await h.db.update(issues).set({ projectId: f.a }).where(eq(issues.id, f.issue.id));
    await f.rule("allow", [f.a]);
    await f.rule("block", [f.b], 0);
    await expect(f.call()).resolves.toMatchObject({ status: "completed" });
  });

  it("refuses a caller-supplied project when the run saved none and the issue belongs elsewhere", async () => {
    const f = await movedTask();
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issue.id } }).where(eq(heartbeatRuns.id, f.run.id));
    await expect(f.session(f.a)).rejects.toMatchObject(mismatch);
  });
});
