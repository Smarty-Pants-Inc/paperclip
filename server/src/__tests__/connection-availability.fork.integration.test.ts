import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "./helpers/embedded-postgres.js";
import { activityLog, agents, completionContracts, createDb, connectionGrantDelegations, connectionGrants, heartbeatRuns, issues, nativeRunFinalizations, toolApplications, toolConnectionInstalls, toolConnections, toolPolicies } from "@paperclipai/db";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { applyRunnerGoalPrpEvent } from "../services/runner-goals.js";
import { renderPaperclipWakePrompt, writePaperclipSkillSyncPreference, type PaperclipSkillEntry } from "@paperclipai/adapter-utils/server-utils";
import { canonicalNativeRuntimeContextDigest } from "../vendor/paperclip-runner/index.js";
import { prepareConnectionInstructionDelivery } from "../services/connection-instructions.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { applyMcpConnectionSkills } from "../services/mcp-skill-runtime.js";
import { mcpSkillsService } from "../services/mcp-skills.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { matchesRemoteWarmExecution } from "../services/native-runtime/native-session-executor.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { materializeSelectedSkills } from "../services/native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { toolAccessService } from "../services/tool-access.js";
import { createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres } from "./helpers/tool-gateway-service-harness.js";

// These cases hold the rule from before conversation-keep-rule.fork.ts and its exact-match comparisons, which its switch gives back.
const keepRuleSwitch = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});
afterAll(() => { if (keepRuleSwitch.before === undefined) delete process.env[keepRuleSwitch.name]; else process.env[keepRuleSwitch.name] = keepRuleSwitch.before; });

const guidance = "Consult the internal returns ledger.\n\n---\n\nKeep the confirmation.";
const companyKey = "company/c/hiring";
const hash = (s: string) => createHash("sha256").update(s).digest("hex");

describeToolGatewayEmbeddedPostgres("Pi keeps a task conversation across changes in connection availability", () => {
  const harness = createToolGatewayDbHarness();
  type Options = { legacy?: boolean; skill?: boolean; upgrade?: boolean; delegated?: boolean; none?: boolean };
  async function appSkill(connection: Awaited<ReturnType<typeof createRemoteMcpToolFixture>>["connection"], db: typeof harness.db) {
    const companyId = connection.companyId;
    const mcp = mcpSkillsService(db);
    const uri = "skill://acme/billing/refunds/SKILL.md";
    const text = "---\nname: refunds\ndescription: Process refunds\n---\n\n# refunds\n\nCheck the ledger.\n";
    const file = { uri, digest: `sha256:${hash(text)}`, size: Buffer.byteLength(text) };
    const skill = await mcp.applyEntry(connection, { uri, frontmatter: { name: "refunds", description: "Process refunds" }, resources: [file] });
    await mcp.approve(companyId, skill!.id, { manifestDigest: skill!.manifestDigest! }, "reviewer");
    await mcp.cacheFile(skill!, file, Buffer.from(text));
  }
  async function task(mode: "policy" | "grant", options: Options, db = harness.db) {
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
    if (options.delegated) {
      const [owner] = await db.insert(agents).values({ companyId, name: "Ledger owner", role: "engineer", adapterType: "process" }).returning();
      await db.update(toolConnections).set({ credentialPolicy: "per_agent" }).where(eq(toolConnections.id, connection.id));
      const [grant] = await db.update(connectionGrants).set({ kind: "agent", subjectAgentId: owner!.id, isDefault: false })
        .where(eq(connectionGrants.connectionId, connection.id)).returning();
      await db.insert(connectionGrantDelegations).values({ companyId, grantId: grant!.id, agentId, createdByUserId: "reviewer" });
    }
    if (options.skill) await appSkill(connection, db);
    const blockId = randomUUID();
    async function visible(allow: boolean) {
      if (mode === "grant") await db.update(connectionGrants).set({ status: allow ? "active" : "revoked", isDefault: allow })
        .where(eq(connectionGrants.connectionId, connection.id));
      else if (allow) await db.delete(toolPolicies).where(eq(toolPolicies.id, blockId));
      else await db.insert(toolPolicies).values({ id: blockId, companyId, name: "Pause ledger", policyType: "block", priority: 1000, selectors: { connectionId: connection.id } });
    }
    async function turn(runId: string, versionId: string, taskSession: Record<string, unknown> | null, gatewayRunId = run.id) {
      const binding = { companyId, agentId, runId: gatewayRunId };
      const context: Record<string, unknown> = { issueId, taskKey: issueId };
      const standing = await gateway.resolveConnectionInstructionsForRun(binding);
      const delivered = await prepareConnectionInstructionDelivery({ resolve: async () => standing, context, config, native: true });
      const { loaded } = await gateway.resolveConnectionSkillsForRun(binding);
      const applied = await applyMcpConnectionSkills({ ...writePaperclipSkillSyncPreference(delivered, []), paperclipRuntimeSkills: [] as PaperclipSkillEntry[] }, loaded);
      const apps = await materializeSelectedSkills(applied, applied.paperclipRuntimeSkills, true);
      const hiring = { key: companyKey, runtimeName: "hiring", versionId };
      const runtimeSkillEntries = [hiring, ...applied.paperclipRuntimeSkills];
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
    return { db, companyId, agentId, issueId, sessionId, turn, visible, edit, connection, service, run };
  }
  async function fixture(mode: "policy" | "grant", savedVisible: boolean, options: Options = {}) {
    const { db, companyId, agentId, issueId, sessionId, turn, visible, edit, connection, service } = await task(mode, options);
    if (options.none) await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connection.id));
    if (!savedVisible) await visible(false);
    const id = randomUUID();
    const previous = await turn(id, "v1", null);
    expect(Boolean(previous.standing)).toBe(savedVisible && !options.none);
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
    if (options.legacy) delete sessionParamsJson.__paperclipConnectionSources;
    const next = async (sourceId: string = id) => {
      const current = await turn(randomUUID(), options.upgrade ? "v2" : "v1", { lastRunId: id, sessionDisplayId: "provider-thread", goalSourceId: null, sessionParamsJson });
      const auth = await current.prepared.authorizeSavedContext({ saved: previous.execution.runtimeContext.aggregateDigest,
        current: current.execution.runtimeContext.aggregateDigest, savedRunId: sourceId });
      const allowPiConnectionNotice = "connectionAvailability" in auth && auth.connectionAvailability
        ? [{ availability: auth.connectionAvailability }] : auth.connectionNoticeReplayed;
      const rebind = () => rebindNativeSessionCheckpoint({ previousRun: saved!, currentExecution: current.execution,
        allowPiConnectionNotice, allowPiSkillVersionChange: auth.skillVersionsReplayed.length > 0 });
      const warm = () => matchesRemoteWarmExecution(previous.execution, current.execution, false, allowPiConnectionNotice);
      return { ...current, rebind, warm, sessionId };
    };
    async function connect(text: string, target: "company" | "agent", withSkill: boolean) {
      await db.update(toolApplications).set({ name: "First ledger" }).where(eq(toolApplications.id, connection.applicationId));
      const added = await createRemoteMcpToolFixture(db, companyId);
      await db.update(toolConnections).set({ name: "Second ledger" }).where(eq(toolConnections.id, added.connection.id));
      await service.updateConnection(added.connection.id, { agentInstructions: { enabled: true, text } });
      await service.finishGalleryAppConnection(companyId, added.connection.id, {
        enabledCatalogEntryIds: [added.catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
      });
      if (target === "company") await db.update(toolConnectionInstalls).set({ targetType: "company", targetId: companyId })
        .where(eq(toolConnectionInstalls.connectionId, added.connection.id));
      if (withSkill) await appSkill(added.connection, db);
      return added.connection;
    }
    return { visible, next, edit, companyId, connection, agentId, service, connect };
  }

  // Publish the task pointer through the control plane after each accepted turn. A later preparation
  // must read that saved pointer, not the in-memory metadata of the turn before the policy changed.
  describe("a hidden app across successive checkpoint publications", () => {
    // Publication writes durable result rows that outlive the gateway harness's per-case cleanup.
    let store: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
    let db: ReturnType<typeof createDb>;
    beforeAll(async () => {
      store = await startEmbeddedPostgresTestDatabase("pi-hidden-source-", { localOnly: true });
      db = createDb(store.connectionString);
    }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
    afterAll(async () => { await db?.$client.end(); await store?.cleanup(); });
    for (const legacy of [false, true]) it.each(["different grant", "edit", "unchanged"])(
      `keeps the first app's evidence when a second disappears (${legacy ? "pre-update" : "current"}): %s`, async change => {
      const { companyId, agentId, issueId, sessionId, turn, visible, edit, connection, service, run } = await task("policy", {}, db);
      await db.update(toolApplications).set({ name: "First ledger" }).where(eq(toolApplications.id, connection.applicationId));
      await db.update(toolConnections).set({ name: "First ledger connection" }).where(eq(toolConnections.id, connection.id));
      const second = await createRemoteMcpToolFixture(db, companyId);
      await service.updateConnection(second.connection.id, { agentInstructions: { enabled: true, text: "Check the second ledger." } });
      await service.finishGalleryAppConnection(companyId, second.connection.id, {
        enabledCatalogEntryIds: [second.catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
      });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      const contractId = randomUUID(), adapterType = "paperclip_runner";
      const scope = { companyId, agentId, issueId };
      const contract = { completionContractId: contractId, completionContractSha256: "publication-contract" };
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
        schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
        completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: { revision: "standalone-v1", objective: "Conformance", criteria: [{ id: "objective", requirement: "Complete" }] },
        canonicalSha256: contract.completionContractSha256, createdByActorType: "system", createdByActorId: "test" });
      const pointer = () => createHeartbeatRunState(db).getTaskSession(companyId, agentId, adapterType, issueId);
      async function publish(expected: string[], preUpdate = false) {
        const runId = randomUUID(), sourceInstanceId = randomUUID();
        const prior = await pointer();
        await db.insert(heartbeatRuns).values({ ...scope, ...contract, id: runId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
          nativeSessionId: sessionId, runnerInstanceId: sourceInstanceId, startedAt: new Date(), contextSnapshot: { issueId } });
        await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
        const current = await turn(runId, "v1", prior, runId);
        expect([connection.id, second.connection.id].filter(id => current.standing?.text.includes(id))).toEqual(expected);
        expect(current.prepared.resetTaskSession).toBe(false);
        if (prior) expect(current.prepared.taskResumeSessionId).toBe(sessionId);
        await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: current.execution } }).where(eq(heartbeatRuns.id, runId));
        const identity = { ...scope, runId, sessionId };
        const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", controllerBootId: owner.bootId,
          controllerGeneration: 1, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
        const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId }, current.prepared.configuredModel, current.prepared.sessionConfigMetadata);
        if (preUpdate && sessionParamsJson) delete sessionParamsJson.__paperclipConnectionSources;
        const port = new PaperclipControlPlanePort(db, { ...identity, ...contract, sourceInstanceId, controlPlaneSourceInstanceId: randomUUID() },
          { taskSessionPublicationOwner: owner, taskSessionPublication: { taskKey: issueId, adapterType, sessionParamsJson } });
        await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId });
        await applyRunnerGoalPrpEvent(db, { ...scope, adapterType }, { eventType: "turn.completed", sourceRunId: runId,
          sourceInstanceId, sourceSeq: 1, payload: { status: "completed" } });
        await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "turn" });
        await port.checkpointSession({ backendKind: "runner", identity, sessionId: "provider-thread", providerSessionId: "provider-thread",
          activeTurnId: null, pendingRuntimeRequests: [], goal: null, semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL });
        const [published] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning();
        expect(published!.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
        expect(await pointer()).toMatchObject({ lastRunId: runId, sessionParamsJson: { sessionId } });
      }
      // The earlier release could also save a conversation while the first app was already hidden.
      if (!legacy) await publish([connection.id, second.connection.id]);
      await visible(false);
      await publish([second.connection.id], legacy);
      if (change === "different grant") await service.addConnectionInstallation(connection.id, { isDefault: true });
      if (change === "edit") {
        await edit("Use the replacement ledger.");
        // The PATCH route records this activity after its service call. Pre-update rows have only this evidence.
        if (legacy) await db.insert(activityLog).values({ companyId, actorType: "user", actorId: "owner", action: "tool_connection.updated",
          entityType: "tool_connection", entityId: connection.id, details: { agentInstructionsChanged: true } });
      }
      if (legacy) await publish([second.connection.id]);
      await db.insert(toolPolicies).values({ companyId, policyType: "block", name: "Pause second ledger", selectors: { connectionId: second.connection.id } });
      await publish([]);
      await visible(true);
      const finalId = randomUUID();
      await db.insert(heartbeatRuns).values({ ...scope, id: finalId, status: "running", runtimeMode: "native", nativeIssueId: issueId, contextSnapshot: { issueId } });
      const previous = await pointer();
      const restored = await turn(finalId, "v1", previous, finalId);
      expect(restored.standing?.text).toContain(connection.id);
      expect(restored.standing?.text).not.toContain(second.connection.id);
      expect(restored.prepared.resetTaskSession).toBe(change !== "unchanged");
      expect(restored.prepared.taskResumeSessionId).toBe(change === "unchanged" ? sessionId : null);
      const params = attachPaperclipSessionMetadataToSessionParams(previous!.sessionParamsJson,
        restored.prepared.configuredModel, restored.prepared.sessionConfigMetadata)!;
      if (change === "unchanged") {
        expect(params.__paperclipConnectionSources).toEqual(previous!.sessionParamsJson!.__paperclipConnectionSources);
        expect(params.__paperclipConnectionSourceRunId).toBe(previous!.sessionParamsJson!.__paperclipConnectionSourceRunId);
      } else {
        expect(params.__paperclipConnectionSources).not.toEqual(previous!.sessionParamsJson!.__paperclipConnectionSources);
        expect(params).not.toHaveProperty("__paperclipConnectionSourceRunId");
      }
    });
  });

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
      expect(current.warm()).toBe(true);
      if (saved) expect(renderPaperclipWakePrompt(current.context.paperclipWake)).toMatch(/unavailable/i);
      else expect(renderPaperclipWakePrompt(current.context.paperclipWake)).not.toMatch(/unavailable/i);
    });
  }
  // Someone connects another app while the task's conversation waits: an addition, never a reason to start over.
  for (const target of ["company", "agent"] as const) for (const skill of [false, true]) {
    it(`keeps the conversation when a new app is connected for the ${target}${skill ? " with an app skill" : ""}`, async () => {
      const f = await fixture("policy", true);
      const second = await f.connect("Check the second ledger.", target, skill);
      const current = await f.next();
      expect(current.standing?.text).toContain("Check the second ledger.");
      expect(current.standing?.text).toContain("internal returns ledger");
      expect(current.apps).toHaveLength(skill ? 1 : 0);
      expect(current.prepared.resetTaskSession).toBe(false);
      expect(current.prepared.taskResumeSessionId).toBe(current.sessionId);
      expect(current.rebind()?.sessionId).toBe("provider-thread");
      // The addition does not hide an edit of the app the conversation already knew.
      await f.edit("Use the replacement ledger.");
      expect((await f.next()).prepared.resetTaskSession).toBe(true);
      expect(second).toBeTruthy();
    });
  }
  it("keeps the conversation when the first app is connected", async () => {
    const f = await fixture("policy", true, { none: true });
    await f.connect("Check the second ledger.", "company", false);
    const current = await f.next();
    expect(current.standing?.text).toContain("Check the second ledger.");
    expect(current.prepared.resetTaskSession).toBe(false);
    expect(current.rebind()?.sessionId).toBe("provider-thread");
  });
  it("still resets when an app is added and the one the conversation knew is edited or replaced", async () => {
    for (const change of ["edit", "grant"] as const) {
      const f = await fixture("policy", true);
      await f.connect("Check the second ledger.", "company", false);
      if (change === "edit") await f.edit("Use the replacement ledger.");
      else await f.service.addConnectionInstallation(f.connection.id, { isDefault: true });
      expect((await f.next()).prepared.resetTaskSession).toBe(true);
    }
  });
  it("keeps the conversation across a policy change with guidance alone", async () => {
    const f = await fixture("policy", true);
    await f.visible(false);
    const current = await f.next();
    expect(current.prepared.resetTaskSession).toBe(false);
    expect(current.rebind()?.sessionId).toBe("provider-thread");
  });
  it("keeps the same delegated agent grant on a policy flip but not after the share is withdrawn", async () => {
    const f = await fixture("policy", true, { delegated: true });
    await f.visible(false);
    expect((await f.next()).rebind()?.sessionId).toBe("provider-thread");
    await harness.db.delete(connectionGrantDelegations).where(eq(connectionGrantDelegations.agentId, f.agentId));
    expect((await f.next()).prepared.resetTaskSession).toBe(true);
  });
  it("does not authorize a different source run or any later change to the current app skill", async () => {
    const f = await fixture("policy", false, { skill: true });
    await f.visible(true);
    expect((await f.next(randomUUID())).rebind()).toBeNull();
    const next = await f.next();
    expect(next.rebind()?.sessionId).toBe("provider-thread");
    const ctx = next.execution.runtimeContext;
    ctx.skills.find(s => s.key.startsWith("mcp-skill/"))!.bundle.digest = hash("edited");
    ctx.aggregateDigest = canonicalNativeRuntimeContextDigest(ctx);
    expect(next.rebind()).toBeNull();
    expect(next.warm()).toBe(false);
  });
  it("does not treat a new grant or an edit since a pre-update hidden save as an old source", async () => {
    const f = await fixture("policy", false, { legacy: true });
    await f.visible(true);
    await harness.db.insert(activityLog).values({ companyId: f.companyId, actorType: "user", actorId: "owner", action: "tool_connection.updated",
      entityType: "tool_connection", entityId: f.connection.id, details: {} });
    expect((await f.next()).prepared.resetTaskSession).toBe(true);
    const other = await fixture("policy", false, { legacy: true });
    await harness.db.update(connectionGrants).set({ status: "revoked", isDefault: false }).where(eq(connectionGrants.connectionId, other.connection.id));
    await harness.db.insert(connectionGrants).values({ companyId: other.companyId, connectionId: other.connection.id, kind: "organization", status: "active", isDefault: true });
    await other.visible(true);
    expect((await other.next()).prepared.resetTaskSession).toBe(true);
  });
  for (const change of ["edit", "hidden edit", "different grant", "reassignment"] as const) it(`resets for ${change}`, async () => {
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
