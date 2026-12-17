import { createHash } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { companyMemberships, toolApplications, toolConnections } from "@paperclipai/db";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { logger } from "../middleware/logger.js";
import { prepareConnectionInstructionDelivery } from "../services/connection-instructions.js";
import { priorConnectionInstructionComposition } from "../services/heartbeat/session-preparation.js";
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

  /** Two GitHub connections with guidance, both the agent's; the run's managed identity can use only one of them. */
  async function twoGitHubConnections() {
    const db = harness.db;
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
        config: { url: "https://8.8.8.8/mcp", sourceTemplateKey: "github", connectionMethodKey: "app-installation", methodConfig: { appId: "1234", installationId: "5678", repositories: `test/${index}` } },
      }).where(eq(toolConnections.id, connection.id));
      await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text } });
      await service.finishGalleryAppConnection(run.company.id, connection.id, {
        enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [run.agent.id] },
      });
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
    const { service, texts, names, connections, gateway, binding } = await twoGitHubConnections();
    const unavailable: Omission[] = [];
    const standing = await gateway.resolveConnectionInstructionsForRun(binding, unavailable);
    const kept = texts.findIndex((text) => standing?.text.includes(text));
    expect(kept).toBeGreaterThanOrEqual(0);
    const dropped = 1 - kept;
    expect(unavailable.map(({ name }) => name)).toEqual([names[dropped]]);
    // What the previous composition saved: the notice inside the standing snapshot.
    const previousText = `${standing!.text}\n\n## Unavailable connection instructions\n\n- ${JSON.stringify(names[dropped])}: ${OMISSION_REASON}`;
    const previous = { text: previousText, digest: createHash("sha256").update(previousText).digest("hex") };
    // A Pi runner task session's fingerprint inputs; only the connection instructions differ between cells.
    const input = (instructions: unknown) => ({
      adapterType: "paperclip_runner",
      effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", paperclipConnectionInstructions: instructions } as Record<string, unknown>,
      agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: null,
      environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
    });
    // As session preparation decides: the current inputs, plus the previous composition with this run's notice.
    const freshness = async (saved: unknown, current: unknown, omissions: Omission[]) => {
      const currentInput = input(current);
      const prior = priorConnectionInstructionComposition(currentInput, omissions);
      return resolveTaskSessionConfigFreshness({
        hasTaskSession: true, configuredModel: null,
        taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session" }, null, await buildEffectiveRunSessionConfigMetadata(input(saved))),
        configMetadata: await buildEffectiveRunSessionConfigMetadata(currentInput),
        compatibleConfigMetadata: prior ? [await buildEffectiveRunSessionConfigMetadata(prior)] : [],
      });
    };
    // (i) Saved under the previous composition, with the notice: the same session.
    expect(await freshness(previous, standing, unavailable)).toMatchObject({ reset: false });
    // (ii) Saved before the connection was the agent's (no notice), and this run's identity cannot use it: the same session.
    expect(await freshness(standing, standing, unavailable)).toMatchObject({ reset: false });
    // (iii) A real change to the usable connection's guidance: a new session, whichever way the saved one was composed.
    await service.updateConnection(connections[kept]!.id, { agentInstructions: { enabled: true, text: "Use the gamma release checklist." } });
    const changedUnavailable: Omission[] = [];
    const changed = await gateway.resolveConnectionInstructionsForRun(binding, changedUnavailable);
    expect(changedUnavailable).toEqual(unavailable);
    expect(await freshness(previous, changed, changedUnavailable)).toMatchObject({ reset: true, changedCategories: ["adapterConfig"] });
    expect(await freshness(standing, changed, changedUnavailable)).toMatchObject({ reset: true, changedCategories: ["adapterConfig"] });
  });
});
