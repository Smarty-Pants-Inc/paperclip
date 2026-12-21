import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, companyMemberships, heartbeatRuns, issues, toolApplications, toolConnections } from "@paperclipai/db";
import * as heartbeatRuntimeSelection from "../services/heartbeat/runtime-selection.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  buildEffectiveRunSessionConfigMetadata,
  resolveTaskSessionConfigFreshness,
} from "../services/heartbeat/workspaces.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { toolAccessService } from "../services/tool-access.js";
import {
  createRemoteMcpToolFixture,
  createRunFixture,
  createTestToolGatewayService,
  createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres,
} from "./helpers/tool-gateway-service-harness.js";

// Fork (pi_rpc): the standing connection guidance is bound to the run's grants, and a Pi conversation is kept only across a PROSE edit
// under the same source and grant. These cells show that what a kept conversation is told is only what THIS run's grants give it:
// another agent's grant, a revoked or narrowed grant and an identity the connection is unavailable to contribute nothing, over the real
// gateway and a real database. The first group does not depend on the carry; the last cell shows the freshness engine keeps only the
// category it is allowed (session preparation allows it only when the saved checkpoint proves a same-grant prose edit).
describeToolGatewayEmbeddedPostgres("standing connection guidance is scoped to the run's grants (fork)", () => {
  // Base compatibility: on today's base the export does not exist yet; the FIX adds it. Missing export yields null so the cell fails on its guidance assertions.
  const connectionGuidanceUpdateNotice = (standing: { text: string } | null | undefined): string | null =>
    (heartbeatRuntimeSelection as typeof heartbeatRuntimeSelection & {
      connectionGuidanceUpdateNotice?: (value: { text: string } | null | undefined) => string | null;
    }).connectionGuidanceUpdateNotice?.(standing) ?? null;
  const harness = createToolGatewayDbHarness();
  const TEXT = "Use the alpha release checklist.";

  /** One GitHub connection with guidance, granted to agent A only; agent B of the same company has a run and no grant. */
  async function granted() {
    const db = harness.db;
    const run = await createRunFixture(db);
    const service = toolAccessService(db);
    const { application, connection, catalogEntry } = await createRemoteMcpToolFixture(db, run.company.id);
    await db.update(toolApplications).set({ name: "GitHub alpha" }).where(eq(toolApplications.id, application.id));
    await db.update(toolConnections).set({
      name: "GitHub alpha", authKind: "api_key", credentialSource: "paperclip_vault",
      config: { url: "https://8.8.8.8/mcp", sourceTemplateKey: "github", connectionMethodKey: "app-installation", methodConfig: { appId: "1234", installationId: "5678", repositories: "test/0" } },
    }).where(eq(toolConnections.id, connection.id));
    await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text: TEXT } });
    const grant = (agentIds: string[], enabled = [catalogEntry.id]) => service.finishGalleryAppConnection(run.company.id, connection.id, {
      enabledCatalogEntryIds: enabled, askFirstCatalogEntryIds: [], access: { agentIds },
    });
    await grant([run.agent.id]);
    await db.insert(companyMemberships).values({ companyId: run.company.id, principalType: "user", principalId: "instruction-owner", membershipRole: "member", status: "active" });
    await initializeRunIdentity(db, { companyId: run.company.id, runId: run.run.id, issueId: run.issue.id, responsibleUserId: "instruction-owner", cause: "instruction" });
    const [other] = await db.insert(agents).values({ companyId: run.company.id, name: "Agent B", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [otherIssue] = await db.insert(issues).values({ companyId: run.company.id, title: "B's work", status: "in_progress", assigneeAgentId: other!.id }).returning();
    const [otherRun] = await db.insert(heartbeatRuns).values({ companyId: run.company.id, agentId: other!.id, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: otherIssue!.id } }).returning();
    await initializeRunIdentity(db, { companyId: run.company.id, runId: otherRun!.id, issueId: otherIssue!.id, responsibleUserId: "instruction-owner", cause: "instruction" });
    return { db, run, service, connection, catalogEntry, grant, gateway: createTestToolGatewayService(db),
      binding: { companyId: run.company.id, agentId: run.agent.id, runId: run.run.id },
      otherBinding: { companyId: run.company.id, agentId: other!.id, runId: otherRun!.id } };
  }

  /** A Pi runner task session's fingerprint inputs; only the connection guidance differs between cells. */
  const input = (guidance: unknown) => ({
    adapterType: "paperclip_runner",
    effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", paperclipConnectionInstructions: guidance } as Record<string, unknown>,
    agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
  });
  const metadata = (guidance: unknown) => buildEffectiveRunSessionConfigMetadata(input(guidance));
  const decide = async (saved: unknown, current: unknown) => resolveTaskSessionConfigFreshness({
    hasTaskSession: true, configuredModel: null,
    taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session" }, null, await metadata(saved)),
    configMetadata: await metadata(current),
    compatibleConfigMetadata: [], compatibleChangedCategories: ["instructions"], connectionGuidanceProseOnly: true,
  });

  it("another agent of the company, with no grant, never receives the guidance, its name, or its grant, and an edit of it moves only the granted agent", async () => {
    const { service, connection, grant, run, gateway, binding, otherBinding } = await granted();
    const mine = await gateway.resolveConnectionInstructionsForRun(binding);
    expect(mine?.text).toContain(TEXT);
    expect(await gateway.resolveConnectionInstructionsForRun(otherBinding)).toBeNull();
    await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text: "Use the beta release checklist." } });
    const edited = await gateway.resolveConnectionInstructionsForRun(binding);
    expect(edited?.digest).not.toBe(mine?.digest);
    expect(await gateway.resolveConnectionInstructionsForRun(otherBinding)).toBeNull();
    // The notice a kept conversation is told is built from this run's own block: the other agent has none, so it is told nothing.
    expect(connectionGuidanceUpdateNotice(edited)).toContain("Use the beta release checklist.");
    expect(connectionGuidanceUpdateNotice(await gateway.resolveConnectionInstructionsForRun(otherBinding))).toBeNull();
    // Control: the same agent with the grant does receive it, so the null above is the grant's doing and not the fixture's.
    await grant([run.agent.id, otherBinding.agentId]);
    expect((await gateway.resolveConnectionInstructionsForRun(otherBinding))?.text).toContain("Use the beta release checklist.");
  });

  it("a revoked grant, and a grant narrowed to no tool, take the guidance out of the block, so the notice cannot carry it", async () => {
    const revoked = await granted();
    const before = await revoked.gateway.resolveConnectionInstructionsForRun(revoked.binding);
    expect(before?.text).toContain(TEXT);
    await revoked.grant([]);
    const afterRevoke = await revoked.gateway.resolveConnectionInstructionsForRun(revoked.binding);
    expect(afterRevoke).toBeNull();
    expect(connectionGuidanceUpdateNotice(afterRevoke)).toBeNull();

    const narrowed = await granted();
    expect((await narrowed.gateway.resolveConnectionInstructionsForRun(narrowed.binding))?.text).toContain(TEXT);
    await narrowed.grant([narrowed.run.agent.id], []);
    const afterNarrow = await narrowed.gateway.resolveConnectionInstructionsForRun(narrowed.binding);
    expect(JSON.stringify(afterNarrow)).not.toContain(TEXT);
    expect(connectionGuidanceUpdateNotice(afterNarrow)).toBeNull();
  });

  it("guidance turned off while the grant stays leaves the block without it and the connection's tools in place", async () => {
    const { service, connection, gateway, binding } = await granted();
    expect((await gateway.resolveConnectionInstructionsForRun(binding))?.text).toContain(TEXT);
    await service.updateConnection(connection.id, { agentInstructions: { enabled: false, text: TEXT } });
    const off = await gateway.resolveConnectionInstructionsForRun(binding);
    expect(JSON.stringify(off)).not.toContain(TEXT);
    // The grant itself is untouched: the connection is still the agent's, it just has no standing instructions.
    const [row] = await harness.db.select().from(toolConnections).where(eq(toolConnections.id, connection.id));
    expect(row!.enabled).toBe(true);
    expect(row!.status).toBe("active");
  });

  // No new category: a prose edit moves adapterConfig for the granted agent only, while the second stored hash (guidance
  // reduced to its source list) stays equal; the other agent has no guidance, so nothing moves for it.
  it("a prose guidance edit moves only the granted agent's adapterConfig hash and keeps its second hash, and moves nothing for the other agent", async () => {
    const { service, connection, gateway, binding, otherBinding } = await granted();
    const saved = await gateway.resolveConnectionInstructionsForRun(binding);
    const savedOther = await gateway.resolveConnectionInstructionsForRun(otherBinding);
    await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text: "Use the beta release checklist." } });
    const current = await gateway.resolveConnectionInstructionsForRun(binding);
    const currentOther = await gateway.resolveConnectionInstructionsForRun(otherBinding);
    const savedMeta = await metadata(saved), currentMeta = await metadata(current);
    expect(typeof savedMeta.connectionGuidanceFingerprint).toBe("string");
    expect(savedMeta.fingerprint).not.toBe(currentMeta.fingerprint);
    expect(savedMeta.categoryFingerprints.adapterConfig).not.toBe(currentMeta.categoryFingerprints.adapterConfig);
    expect(savedMeta.connectionGuidanceFingerprint).toBe(currentMeta.connectionGuidanceFingerprint);
    const savedParams = attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session" }, null, savedMeta)!;
    expect(typeof savedParams.__paperclipConfigConnectionGuidanceFingerprint).toBe("string");
    expect(await decide(saved, current)).toMatchObject({ reset: false, keptChangedCategories: ["adapterConfig"] });
    expect(await decide(savedOther, currentOther)).toMatchObject({ reset: false, keptChangedCategories: [] });
  });
});
