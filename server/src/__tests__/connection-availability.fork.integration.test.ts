import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, connectionGrants, heartbeatRuns, toolConnectionInstalls, toolPolicies } from "@paperclipai/db";
import { renderPaperclipWakePrompt, writePaperclipSkillSyncPreference, type PaperclipSkillEntry } from "@paperclipai/adapter-utils/server-utils";
import { canonicalNativeRuntimeContextDigest } from "../vendor/paperclip-runner/index.js";
import { prepareConnectionInstructionDelivery } from "../services/connection-instructions.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { applyMcpConnectionSkills } from "../services/mcp-skill-runtime.js";
import { mcpSkillsService } from "../services/mcp-skills.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { materializeSelectedSkills } from "../services/native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { toolAccessService } from "../services/tool-access.js";
import { createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres } from "./helpers/tool-gateway-service-harness.js";

const guidance = "Consult the internal returns ledger.\n\n---\n\nKeep the confirmation.";
const companyKey = "company/c/hiring";
const hash = (s: string) => createHash("sha256").update(s).digest("hex");

describeToolGatewayEmbeddedPostgres("Pi keeps a task conversation across changes in connection availability", () => {
  const harness = createToolGatewayDbHarness();
  async function fixture(mode: "policy" | "grant", savedVisible: boolean, options: { legacy?: boolean; skill?: boolean; upgrade?: boolean } = {}) {
    const db = harness.db;
    const { company, agent, issue, run } = await createRunFixture(db);
    const companyId = company.id, agentId = agent.id, issueId = issue.id, sessionId = randomUUID();
    const config = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };
    const [runner] = await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: config }).where(eq(agents.id, agentId)).returning();
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const service = toolAccessService(db), gateway = createTestToolGatewayService(db);
    const edit = (text: string) => service.updateConnection(connection.id, { agentInstructions: { enabled: true, text } });
    await edit(guidance);
    await service.finishGalleryAppConnection(companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
    });
    if (options.skill) {
      const mcp = mcpSkillsService(db);
      const uri = "skill://acme/billing/refunds/SKILL.md";
      const text = "---\nname: refunds\ndescription: Process refunds\n---\n\n# refunds\n\nCheck the ledger.\n";
      const file = { uri, digest: `sha256:${hash(text)}`, size: Buffer.byteLength(text) };
      const skill = await mcp.applyEntry(connection, { uri, frontmatter: { name: "refunds", description: "Process refunds" }, resources: [file] });
      await mcp.approve(companyId, skill!.id, { manifestDigest: skill!.manifestDigest! }, "reviewer");
      await mcp.cacheFile(skill!, file, Buffer.from(text));
    }
    const blockId = randomUUID();
    async function visible(allow: boolean) {
      if (mode === "grant") await db.update(connectionGrants).set({ status: allow ? "active" : "revoked", isDefault: allow })
        .where(eq(connectionGrants.connectionId, connection.id));
      else if (allow) await db.delete(toolPolicies).where(eq(toolPolicies.id, blockId));
      else await db.insert(toolPolicies).values({ id: blockId, companyId, name: "Pause ledger", policyType: "block", priority: 1000, selectors: { connectionId: connection.id } });
    }
    async function turn(runId: string, versionId: string, taskSession: Record<string, unknown> | null) {
      const binding = { companyId, agentId, runId: run.id };
      const context: Record<string, unknown> = { issueId, taskKey: issueId };
      const standing = await gateway.resolveConnectionInstructionsForRun(binding);
      const delivered = await prepareConnectionInstructionDelivery({ resolve: async () => standing, context, config, native: true });
      const { loaded } = await gateway.resolveConnectionSkillsForRun(binding);
      const applied = await applyMcpConnectionSkills({ ...writePaperclipSkillSyncPreference(delivered, []), paperclipRuntimeSkills: [] as PaperclipSkillEntry[] }, loaded);
      const apps = await materializeSelectedSkills(applied, applied.paperclipRuntimeSkills, true);
      const hiring = { key: companyKey, runtimeName: "hiring", versionId };
      const runtimeSkillEntries = [...applied.paperclipRuntimeSkills, hiring];
      const runtimeConfig = { ...applied, paperclipRuntimeSkills: runtimeSkillEntries };
      const prepared = await prepareHeartbeatSession(db, {
        run: { id: runId, createdAt: new Date() }, agent: runner,
        task: { context, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
          acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
          explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
        config: { runtimeConfig, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null, secretManifest: [], runtimeSkillEntries, routineEnvContext: { env: null } },
        workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default", projectExecutionWorkspacePolicy: null,
          issueExecutionWorkspaceSettings: null, executionPolicy: null, requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
        environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
        getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
      } as never);
      const runtimeContext = nativeRuntimeContextFixture();
      if (standing) runtimeContext.connectionInstructions = standing;
      runtimeContext.skills = [{ ...hiring, bundle: { ...runtimeContext.instructions.bundle, digest: hash(versionId) } }, ...apps];
      runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
      const execution = buildNativeExecutionInput({ companyId, runId, agentId, normalizedSessionId: sessionId, provider: "codex", runtimeContext,
        issue: { id: issueId, identifier: "DOT-2", title: "Returns", description: null, workMode: "standard" }, taskPrompt: "Current turn",
        workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
      });
      execution.provider = { kind: "pi_rpc", model: "fixture/model" };
      execution.session.driverKind = "pi_rpc";
      return { execution, prepared, standing, apps, context, runtimeConfig };
    }
    if (!savedVisible) await visible(false);
    const id = randomUUID();
    const previous = await turn(id, "v1", null);
    expect(Boolean(previous.standing)).toBe(savedVisible);
    expect(previous.apps).toHaveLength(savedVisible && options.skill ? 1 : 0);
    const profile = { nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"), nativeExecutionInput: previous.execution,
      sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread", providerSessionId: "provider-thread", cursor: "42",
        identity: { runId: id, sessionId, companyId, issueId, agentId },
        semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "previous" },
        terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
        activeTurnId: "old-turn", terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: "provider-thread" }] } };
    const [saved] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, invocationSource: "on_demand", status: "succeeded", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerProfileJson: profile, contextSnapshot: { issueId, skillVersions: { [companyKey]: "v1" } } }).returning();
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId }, previous.prepared.configuredModel, previous.prepared.sessionConfigMetadata)!;
    if (options.legacy) delete sessionParamsJson.paperclipConnectionSources;
    const next = async () => {
      const current = await turn(randomUUID(), options.upgrade ? "v2" : "v1", { lastRunId: id, sessionDisplayId: "provider-thread", goalSourceId: null, sessionParamsJson });
      const auth = await current.prepared.authorizeSavedContext({ saved: previous.execution.runtimeContext.aggregateDigest,
        current: current.execution.runtimeContext.aggregateDigest, savedRunId: id });
      const rebind = () => rebindNativeSessionCheckpoint({ previousRun: saved!, currentExecution: current.execution,
        allowPiConnectionNotice: auth.connectionNoticeReplayed, allowPiSkillVersionChange: auth.skillVersionsReplayed.length > 0 });
      return { ...current, rebind, sessionId };
    };
    return { visible, next, edit, companyId, connection, agentId };
  }

  for (const mode of ["policy", "grant"] as const) for (const saved of [true, false]) {
    for (const legacy of [true, false]) it(`${mode} ${saved ? "hides" : "restores"} guidance and an app skill on a ${legacy ? "pre-update" : "current"} save with a company skill upgrade`, async () => {
      const f = await fixture(mode, saved, { legacy, skill: true, upgrade: true });
      await f.visible(!saved);
      const current = await f.next();
      expect(Boolean(current.standing)).toBe(!saved);
      expect(current.apps).toHaveLength(saved ? 0 : 1);
      if (saved) expect(JSON.stringify([current.runtimeConfig, current.context])).not.toMatch(/Remote connection|returns ledger|refunds/);
      expect(current.prepared.resetTaskSession).toBe(false);
      expect(current.prepared.taskResumeSessionId).toBe(current.sessionId);
      expect(current.rebind()?.sessionId).toBe("provider-thread");
      if (saved) expect(renderPaperclipWakePrompt(current.context.paperclipWake)).toMatch(/unavailable/i);
    });
  }
  it("keeps the conversation across a policy change with guidance alone", async () => {
    const f = await fixture("policy", true);
    await f.visible(false);
    const current = await f.next();
    expect(current.prepared.resetTaskSession).toBe(false);
    expect(current.rebind()?.sessionId).toBe("provider-thread");
  });
  for (const change of ["edit", "hidden edit", "different grant", "reassignment"] as const) it(`resets for a ${change}`, async () => {
    const f = await fixture("policy", change !== "hidden edit");
    if (change.includes("edit")) await f.edit("New returns policy.");
    if (change === "hidden edit") await f.visible(true);
    if (change === "different grant") {
      await harness.db.update(connectionGrants).set({ status: "revoked", isDefault: false }).where(eq(connectionGrants.connectionId, f.connection.id));
      await harness.db.insert(connectionGrants).values({ companyId: f.companyId, connectionId: f.connection.id, kind: "organization", status: "active", isDefault: true });
    }
    if (change === "reassignment") {
      await harness.db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, f.connection.id));
      await f.visible(false);
    }
    const current = await f.next();
    expect(current.prepared.resetTaskSession).toBe(true);
    expect(current.rebind()).toBeNull();
  });
});
