import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { companyMemberships, toolApplications, toolConnections } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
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

describeToolGatewayEmbeddedPostgres("omitted GitHub connection instructions (fork)", () => {
  const harness = createToolGatewayDbHarness();

  it("tells the agent and logs when a second GitHub connection's guidance is dropped for the run's identity", async () => {
    const db = harness.db;
    const run = await createRunFixture(db);
    const service = toolAccessService(db);
    const texts = ["Use the alpha release checklist.", "Use the beta release checklist."];
    const names = ["GitHub alpha", "GitHub beta"];
    const connections = [];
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
    const warn = vi.spyOn(logger, "warn");
    try {
      const gateway = createTestToolGatewayService(db);
      const binding = { companyId: run.company.id, agentId: run.agent.id, runId: run.run.id };
      const snapshot = await gateway.resolveConnectionInstructionsForRun(binding);
      const kept = texts.findIndex((text) => snapshot?.text.includes(text));
      expect(kept).toBeGreaterThanOrEqual(0);
      const dropped = 1 - kept;
      // The agent keeps the selected guidance, is told which connection was left out and why,
      // and never receives the withheld text or any unassigned connection.
      expect(snapshot?.text).not.toContain(texts[dropped]!);
      expect(snapshot?.text).toContain(`## Unavailable connection instructions\n\n- ${JSON.stringify(names[dropped])}: Instructions were omitted because this connection is not available to this run's managed GitHub identity.`);
      expect(snapshot?.text.split("## Unavailable connection instructions")[1]).not.toContain(names[kept]!);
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
});
