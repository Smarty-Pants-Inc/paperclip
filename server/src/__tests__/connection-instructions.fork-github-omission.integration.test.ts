import { createHash, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { activityLog, authUsers, companyMemberships, connectionGrants, createDb, heartbeatRuns, issues, toolApplications, toolConnections } from "@paperclipai/db";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentIdentityService } from "../services/agent-identity.js";
import { heartbeatService } from "../services/heartbeat.js";
import { PREWARM_SYNTHETIC_ISSUE_ID, runAgentPrewarmWork } from "../services/heartbeat/agent-prewarm.js";
import { defaultWarmTurnPrepareCache as cache } from "../services/heartbeat/warm-turn-prepare-cache.js";
import { CALL_TOOL, registerAssignedMcpGateway, SEARCH_TOOL } from "../services/native-runtime/assigned-mcp-tools.js";
import { createLiveAssignedMcpTools } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { logger } from "../middleware/logger.js";
import { composeConnectionInstructions, prepareConnectionInstructionDelivery, verifiedLegacyNoticeOmissions } from "../services/connection-instructions.js";
import { priorConnectionInstructionComposition } from "../services/heartbeat/session-preparation.js";
import { connectionInventory, connectionAvailabilityReplay, previousConnectionSelection } from "../services/heartbeat/connection-availability.fork.js";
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

const OMISSION_LOG = "Connection instructions omitted for unavailable GitHub identity";
const OMISSION_REASON = "Instructions were omitted because this connection is not available to this run's managed GitHub identity.";
type Omission = { id: string; name: string; reason: string };

describeToolGatewayEmbeddedPostgres("omitted GitHub connection instructions (fork)", () => {
  const harness = createToolGatewayDbHarness();

  /** An agent's own GitHub account takes precedence over the shared App. Only its guidance belongs in the run. */
  async function twoGitHubConnections(db = harness.db) {
    const run = await createRunFixture(db);
    const service = toolAccessService(db);
    const texts = ["Use the alpha release checklist.", "Use the beta release checklist."];
    const names = ["GitHub alpha", "GitHub beta"];
    const connections = [], catalogEntries = [];
    for (const [index, text] of texts.entries()) {
      const { application, connection, catalogEntry } = await createRemoteMcpToolFixture(db, run.company.id);
      await db.update(toolApplications).set({ name: names[index]! }).where(eq(toolApplications.id, application.id));
      await db.update(toolConnections).set({
        name: names[index]!, authKind: "api_key", credentialSource: "paperclip_vault",
        config: { url: "https://8.8.8.8/mcp", sourceTemplateKey: "github", connectionMethodKey: index === 0 ? "mcp-key" : "app-installation",
          ...(index === 0 ? {} : { methodConfig: { appId: "1234", installationId: "5678", repositories: "test/core" } }) },
      }).where(eq(toolConnections.id, connection.id));
      await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text } });
      await service.finishGalleryAppConnection(run.company.id, connection.id, {
        enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [run.agent.id] },
      });
      if (index === 0) {
        await db.update(toolConnections).set({ credentialPolicy: "per_agent" })
          .where(and(eq(toolConnections.companyId, run.company.id), eq(toolConnections.id, connection.id)));
        await db.update(connectionGrants).set({ kind: "agent", subjectAgentId: run.agent.id, isDefault: false })
          .where(and(eq(connectionGrants.companyId, run.company.id), eq(connectionGrants.connectionId, connection.id)));
      }
      connections.push(connection);
      catalogEntries.push(catalogEntry);
    }
    // A connection the agent cannot use must stay out of the prompt, even by name.
    const hidden = await createRemoteMcpToolFixture(db, run.company.id);
    await db.update(toolApplications).set({ name: "GitHub hidden" }).where(eq(toolApplications.id, hidden.application.id));
    await db.update(toolConnections).set({ name: "GitHub hidden" }).where(eq(toolConnections.id, hidden.connection.id));
    await service.updateConnection(hidden.connection.id, { agentInstructions: { enabled: true, text: "This guidance must not be disclosed." } });
    // A profile that leaves this agent off governs it. An ungoverned connection is usable by any standard agent.
    await service.finishGalleryAppConnection(run.company.id, hidden.connection.id, {
      enabledCatalogEntryIds: [hidden.catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [] },
    });
    await db.insert(companyMemberships).values({ companyId: run.company.id, principalType: "user", principalId: "instruction-owner", membershipRole: "member", status: "active" });
    await initializeRunIdentity(db, { companyId: run.company.id, runId: run.run.id, issueId: run.issue.id, responsibleUserId: "instruction-owner", cause: "instruction" });
    return { db, run, service, texts, names, connections, catalogEntries, gateway: createTestToolGatewayService(db),
      binding: { companyId: run.company.id, agentId: run.agent.id, runId: run.run.id } };
  }

  async function prewarm({ db, binding, gateway }: Awaited<ReturnType<typeof twoGitHubConnections>>) {
    const { companyId, agentId } = binding;
    registerAssignedMcpGateway(db, gateway);
    await db.insert(authUsers).values({
      id: "instruction-owner", name: "Test member", email: "member@example.test",
      emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await agentIdentityService(db).ensureAgentIdentity(companyId, agentId);
    await runAgentPrewarmWork(db, {}, {
      companyId, agentId, userId: "instruction-owner", projectId: null, mode: "memory_only",
      source: "composer", mentionedSkillKeys: [], signal: new AbortController().signal,
    });
  }

  it("drops the agent preparation on a call missing its guide", async ({ onTestFinished }) => {
    // A database of its own: the call reads tables beyond the listing harness's fixture.
    const temporary = await startEmbeddedPostgresTestDatabase("missing-guide-");
    const db = createDb(temporary.connectionString);
    const heartbeat = heartbeatService(db);
    onTestFinished(async () => {
      await heartbeat.drainActiveRunExecutions();
      await db.$client.end({ timeout: 1 });
      await temporary.cleanup();
    });
    const f = await twoGitHubConnections(db);
    const { gateway, run } = f;
    const binding = { ...f.binding, issueId: run.issue.id };
    await db.update(issues).set({ executionRunId: binding.runId, responsibleUserId: "instruction-owner" }).where(eq(issues.id, binding.issueId));
    await db.update(heartbeatRuns).set({ runtimeMode: "native", issueId: binding.issueId, nativeIssueId: binding.issueId, responsibleUserId: "instruction-owner" }).where(eq(heartbeatRuns.id, binding.runId));
    const own = f.connections[0]!.id;
    for (const connection of f.connections) {
      await f.service.updateConnection(connection.id, { agentInstructions: { enabled: false, text: "" } });
    }
    await prewarm(f);
    expect(cache.hasAgent(binding.companyId, binding.agentId)).toBe(true);
    await f.service.updateConnection(own, { agentInstructions: { enabled: true, text: f.texts[0]! } });
    // The run did not receive the guide now required by its live tool.
    const assignedMcpTools = createLiveAssignedMcpTools({ db, binding, gateway, budget: { toolCatalog: undefined } });
    const authority = new PaperclipRunnerToolAuthority(db, {
      ...binding, assignedMcpTools, enqueueWakeup: heartbeat.wakeup,
    });
    const page = await assignedMcpTools.execute({ tool: SEARCH_TOOL, arguments: { query: "" } }) as { tools: { name: string; ref: string }[] };
    expect(page.tools).toHaveLength(1);
    const { name, ref } = page.tools[0]!;
    try {
      await expect(authority.execute({ tool: CALL_TOOL, callId: randomUUID(), arguments: { name, ref, arguments: {} } }))
        .resolves.toMatchObject({ outcome: "refused", code: "connection_instructions_changed", instructions: expect.stringContaining(f.texts[0]!) });
      expect(cache.hasAgent(binding.companyId, binding.agentId)).toBe(false);
    } finally {
      authority.close();
    }
  }, 60_000);

  it("does not prewarm either store when the synthetic run cannot check an installation guide", async () => {
    const f = await twoGitHubConnections();
    await prewarm(f);
    expect(cache.has({ ...f.binding, issueId: PREWARM_SYNTHETIC_ISSUE_ID })).toBe(false);
    expect(cache.hasAgent(f.binding.companyId, f.binding.agentId)).toBe(false);
  }, 60_000);

  it("tells the agent and logs when a second GitHub connection's guidance is dropped for the run's identity", async () => {
    const warn = vi.spyOn(logger, "warn");
    try {
      const { texts, names, connections, gateway, binding } = await twoGitHubConnections();
      const unavailable: Omission[] = [];
      const snapshot = await gateway.resolveConnectionInstructionsForRun(binding, unavailable);
      const kept = texts.findIndex((text) => snapshot?.text.includes(text));
      expect(kept).toBeGreaterThanOrEqual(0);
      const dropped = 1 - kept;
      // The agent keeps the selected guidance, is told which connection was left out and why,
      // and never receives the withheld text or any unassigned connection.
      expect(snapshot?.text).not.toContain(texts[dropped]!);
      expect(unavailable).toEqual([{ id: connections[dropped]!.id, name: names[dropped], reason: OMISSION_REASON }]);
      expect(snapshot?.text).not.toContain("GitHub hidden");
      expect(snapshot?.text).not.toContain("must not be disclosed");
      const logged = warn.mock.calls.filter(([, message]) => message === OMISSION_LOG);
      expect(logged).toHaveLength(1);
      expect(logged[0]![0]).toMatchObject({ ...binding, connectionId: connections[dropped]!.id, reasonCode: "github_identity_unavailable" });
      expect(JSON.stringify(logged)).not.toContain(texts[dropped]!);
    } finally {
      warn.mockRestore();
    }
  });

  // A Pi runner task session's fingerprint inputs; only the connection instructions differ between cells.
  const input = (instructions: unknown) => ({
    adapterType: "paperclip_runner",
    effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", paperclipConnectionInstructions: instructions } as Record<string, unknown>,
    agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: null,
    environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
  });

  // As session preparation decides: the current inputs, the previous composition with this run's notice, and the
  // current connections composed as if the omitted ones were usable.
  const freshness = async (
    ctx: { db: typeof harness.db; companyId: string; agentId: string; issueId: string },
    saved: unknown,
    current: unknown,
    omissions: Omission[],
  ) => {
    const currentInput = input(current);
    const prior = priorConnectionInstructionComposition(currentInput, omissions);
    const { db, companyId, agentId, issueId } = ctx;
    const sessionId = randomUUID(), savedRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: savedRunId, companyId, agentId, nativeSessionId: sessionId, nativeIssueId: issueId,
      invocationSource: "on_demand", status: "succeeded", runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" },
        runtimeContext: { connectionInstructions: saved, skills: [] } } } });
    const binding = { companyId, agentId, responsibleUserId: "instruction-owner" };
    const replay = await connectionAvailabilityReplay(db, { ...binding, sessionId, issueId, savedRunId, candidate: currentInput,
      inventory: await connectionInventory(db, binding), savedDigests: undefined });
    const candidates = [...(prior ? [prior] : []), ...(replay ? [previousConnectionSelection(currentInput, replay.saved)] : [])];
    return resolveTaskSessionConfigFreshness({
      hasTaskSession: true, configuredModel: null,
      taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session" }, null, await buildEffectiveRunSessionConfigMetadata(input(saved))),
      configMetadata: await buildEffectiveRunSessionConfigMetadata(currentInput),
      compatibleConfigMetadata: await Promise.all(candidates.map(candidate => buildEffectiveRunSessionConfigMetadata(candidate))),
    });
  };

  // The standing snapshot is the session's configuration (adapterConfig.paperclipConnectionInstructions),
  // so a notice in it reset every holder's session when a connection became visible but unavailable to its identity.
  it("keeps the standing snapshot, and so the session, when a connection is unavailable to the run's identity; the turn's wake tells the agent", async () => {
    const { run, service, texts, names, connections, catalogEntries, gateway, binding } = await twoGitHubConnections();
    const unavailable: Omission[] = [];
    const standing = await gateway.resolveConnectionInstructionsForRun(binding, unavailable);
    const kept = texts.findIndex((text) => standing?.text.includes(text));
    expect(kept).toBeGreaterThanOrEqual(0);
    const dropped = 1 - kept;
    const notice = `## Unavailable connection instructions\n\n- ${JSON.stringify(names[dropped])}: ${OMISSION_REASON}`;
    // The standing snapshot holds the guidance the run can use and nothing about the connection it cannot.
    expect(standing?.text).not.toContain("## Unavailable connection instructions");
    expect(standing?.text).not.toContain(names[dropped]!);
    expect(unavailable).toEqual([{ id: connections[dropped]!.id, name: names[dropped], reason: OMISSION_REASON }]);
    // The same snapshot as when that connection is not the agent's at all: the session's fingerprint input does not move.
    await service.finishGalleryAppConnection(run.company.id, connections[dropped]!.id, {
      enabledCatalogEntryIds: [catalogEntries[dropped]!.id], askFirstCatalogEntryIds: [], access: { agentIds: [] },
    });
    const none: Omission[] = [];
    expect(await gateway.resolveConnectionInstructionsForRun(binding, none)).toEqual(standing);
    expect(none).toEqual([]);
    // Native delivery: the session's config and context carry the standing snapshot; this turn's wake carries the notice.
    const context: Record<string, unknown> = {};
    const config = await prepareConnectionInstructionDelivery({ resolve: async () => standing, unavailable, context, config: {}, native: true });
    expect(config.paperclipConnectionInstructions).toEqual(standing);
    expect(context.connectionInstructions).toEqual(standing);
    expect(renderPaperclipWakePrompt(context.paperclipWake)).toContain(notice);
    // Other adapters read one combined text for the turn; their config still holds only the standing snapshot.
    const legacyContext: Record<string, unknown> = {};
    const legacy = await prepareConnectionInstructionDelivery({ resolve: async () => standing, unavailable, context: legacyContext, config: {}, native: false });
    expect(legacy.paperclipConnectionInstructions).toEqual(standing);
    expect((legacyContext.connectionInstructions as { text: string }).text).toBe(`${standing!.text}\n\n${notice}`);
    // A real change to the usable connection's guidance still changes the standing snapshot.
    await service.updateConnection(connections[kept]!.id, { agentInstructions: { enabled: true, text: "Use the gamma release checklist." } });
    expect((await gateway.resolveConnectionInstructionsForRun(binding))?.digest).not.toBe(standing?.digest);
  });

  // At deploy, the fix must not restart the sessions saved under the previous composition.
  it("keeps a session saved with the notice in its standing snapshot and one saved before it; a real guidance change still resets", async () => {
    const { db, run, service, texts, names, connections, gateway, binding } = await twoGitHubConnections();
    const unavailable: Omission[] = [];
    const standing = await gateway.resolveConnectionInstructionsForRun(binding, unavailable);
    const kept = texts.findIndex((text) => standing?.text.includes(text));
    expect(kept).toBeGreaterThanOrEqual(0);
    const dropped = 1 - kept;
    expect(unavailable.map(({ name }) => name)).toEqual([names[dropped]]);
    // What the previous composition saved: the notice inside the standing snapshot.
    const previousText = `${standing!.text}\n\n## Unavailable connection instructions\n\n- ${JSON.stringify(names[dropped])}: ${OMISSION_REASON}`;
    const previous = { text: previousText, digest: createHash("sha256").update(previousText).digest("hex") };
    // (i) Saved under the previous composition, with the notice: the same session.
    const bindingIds = { db, companyId: run.company.id, agentId: run.agent.id, issueId: run.issue.id };
    expect(await freshness(bindingIds, previous, standing, unavailable)).toMatchObject({ reset: false });
    // (ii) Saved before the connection was the agent's (no notice), and this run's identity cannot use it: the same session.
    expect(await freshness(bindingIds, standing, standing, unavailable)).toMatchObject({ reset: false });
    // (iii) A real change to the usable connection's guidance: a new session, whichever way the saved one was composed.
    await service.updateConnection(connections[kept]!.id, { agentInstructions: { enabled: true, text: "Use the gamma release checklist." } });
    const changedUnavailable: Omission[] = [];
    const changed = await gateway.resolveConnectionInstructionsForRun(binding, changedUnavailable);
    expect(changedUnavailable).toEqual(unavailable);
    expect(await freshness(bindingIds, previous, changed, changedUnavailable)).toMatchObject({ reset: true, changedCategories: ["adapterConfig"] });
    expect(await freshness(bindingIds, standing, changed, changedUnavailable)).toMatchObject({ reset: true, changedCategories: ["adapterConfig"] });
  });


  // A session saved while both connections' guidance was usable must survive one becoming unavailable to the run's identity.
  it("keeps a session saved with both connections' guidance when one becomes unavailable, and tells the notice in the turn's wake", async () => {
    const { db, run, service, texts, names, connections, gateway, binding } = await twoGitHubConnections();
    const [rows, grants] = await Promise.all([
      db.select().from(toolConnections).where(eq(toolConnections.companyId, run.company.id)),
      db.select().from(connectionGrants).where(eq(connectionGrants.companyId, run.company.id)),
    ]);
    const saved = composeConnectionInstructions(connections.map((connection) => ({
      connection: rows.find((row) => row.id === connection.id)!,
      grantId: grants.find((grant) => grant.connectionId === connection.id)!.id,
    })));
    if (!saved) throw new Error("both usable connections must compose guidance");
    expect(texts.every((text) => saved.text.includes(text))).toBe(true);
    const unavailable: Omission[] = [];
    const standing = await gateway.resolveConnectionInstructionsForRun(binding, unavailable);
    expect(unavailable).toHaveLength(1);
    const dropped = unavailable[0]!;
    const keptIndex = connections.findIndex((connection) => connection.id !== dropped.id);
    expect(names.filter((name) => standing?.text.includes(name))).toEqual([names[keptIndex]]);
    expect(standing?.text).not.toContain(texts[1 - keptIndex]!);
    expect(standing?.text).not.toContain("## Unavailable connection instructions");
    // WANTED: the session saved while both were usable stays, and this turn's wake tells the omission.
    expect(await freshness({ db, companyId: run.company.id, agentId: run.agent.id, issueId: run.issue.id }, saved, standing, unavailable)).toMatchObject({ reset: false });
    const context: Record<string, unknown> = {};
    await prepareConnectionInstructionDelivery({ resolve: async () => standing, unavailable, context, config: {}, native: true });
    expect(renderPaperclipWakePrompt(context.paperclipWake)).toContain(
      `## Unavailable connection instructions\n\n- ${JSON.stringify(dropped.name)}: ${OMISSION_REASON}`);
    // Control: if the usable connection's guidance also changed, the session resets.
    await service.updateConnection(connections[keptIndex]!.id, { agentInstructions: { enabled: true, text: "Use the gamma release checklist." } });
    const changedUnavailable: Omission[] = [];
    const changed = await gateway.resolveConnectionInstructionsForRun(binding, changedUnavailable);
    expect(changedUnavailable).toEqual(unavailable);
    expect(await freshness({ db, companyId: run.company.id, agentId: run.agent.id, issueId: run.issue.id }, saved, changed, changedUnavailable))
      .toMatchObject({ reset: true, changedCategories: ["adapterConfig"] });
  });

  // A legacy saved notice names connections by name only; Paperclip keeps no per-run record of the omitted ids. A saved session is
  // kept only when the name verifiably means the same connection: the only connection of the company with that name (any status;
  // an archived one keeps its name), created before the saved run, and no logged write since that can rename it (an edit, a
  // reconnect). Otherwise it is not kept, as before this change. A silent health write, or another connection's edit, keeps it.
  it("keeps a legacy session only when its notice's name is verified to mean the same connection, by id", async () => {
    const cell = async (kind: "verified" | "same label, different id" | "updated since the save" | "reconnected since the save"
      | "another connector updated" | "silent health write") => {
      const { db, run, texts, names, connections, gateway, binding } = await twoGitHubConnections();
      const unavailable: Omission[] = [];
      const standing = await gateway.resolveConnectionInstructionsForRun(binding, unavailable);
      const dropped = 1 - texts.findIndex((text) => standing?.text.includes(text));
      const previousText = `${standing!.text}\n\n## Unavailable connection instructions\n\n- ${JSON.stringify(names[dropped])}: ${OMISSION_REASON}`;
      const previous = { text: previousText, digest: createHash("sha256").update(previousText).digest("hex") };
      const [saved] = await db.insert(heartbeatRuns).values({ companyId: run.company.id, agentId: run.agent.id, invocationSource: "on_demand",
        status: "succeeded" }).returning();
      if (kind === "same label, different id") {
        const other = await createRemoteMcpToolFixture(db, run.company.id);
        await db.update(toolConnections).set({ name: names[dropped]!, status: "archived" }).where(eq(toolConnections.id, other.connection.id));
      }
      if (kind === "updated since the save") await db.insert(activityLog).values({ companyId: run.company.id, actorType: "user",
        actorId: "instruction-owner", action: "tool_connection.updated", entityType: "tool_connection", entityId: connections[dropped]!.id, details: {} });
      if (kind === "reconnected since the save") await db.insert(activityLog).values({ companyId: run.company.id, actorType: "user",
        actorId: "instruction-owner", action: "tool_app.reconnected", entityType: "tool_connection", entityId: connections[dropped]!.id, details: {} });
      if (kind === "silent health write") await db.update(toolConnections).set({ healthStatus: "ok", updatedAt: new Date() })
        .where(eq(toolConnections.id, connections[dropped]!.id));
      if (kind === "another connector updated") {
        const unrelated = await createRemoteMcpToolFixture(db, run.company.id);
        await db.insert(activityLog).values({ companyId: run.company.id, actorType: "user", actorId: "instruction-owner",
          action: "tool_connection.updated", entityType: "tool_connection", entityId: unrelated.connection.id, details: {} });
      }
      const verified = await verifiedLegacyNoticeOmissions(db, { companyId: run.company.id, omissions: unavailable, savedRunId: saved!.id });
      const input = (instructions: unknown) => ({
        adapterType: "paperclip_runner",
        effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", paperclipConnectionInstructions: instructions } as Record<string, unknown>,
        agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: null,
        environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
      });
      const prior = priorConnectionInstructionComposition(input(standing), verified);
      return { verified: verified.map(({ id }) => id), kept: !resolveTaskSessionConfigFreshness({
        hasTaskSession: true, configuredModel: null,
        taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session" }, null, await buildEffectiveRunSessionConfigMetadata(input(previous))),
        configMetadata: await buildEffectiveRunSessionConfigMetadata(input(standing)),
        compatibleConfigMetadata: prior ? [await buildEffectiveRunSessionConfigMetadata(prior)] : [],
      }).reset, dropped: connections[dropped]!.id };
    };
    const verified = await cell("verified"), sameLabel = await cell("same label, different id"), updated = await cell("updated since the save");
    const reconnected = await cell("reconnected since the save"), unrelated = await cell("another connector updated");
    const silent = await cell("silent health write");
    expect({ verified: verified.verified, sameLabel: sameLabel.verified, updated: updated.verified, reconnected: reconnected.verified,
      unrelated: unrelated.verified, silent: silent.verified }).toEqual({ verified: [verified.dropped], sameLabel: [], updated: [],
      reconnected: [], unrelated: [unrelated.dropped], silent: [silent.dropped] });
    expect({ verified: verified.kept, sameLabel: sameLabel.kept, updated: updated.kept, reconnected: reconnected.kept,
      unrelated: unrelated.kept, silent: silent.kept }).toEqual({ verified: true, sameLabel: false, updated: false, reconnected: false,
      unrelated: true, silent: true });
  });
});
