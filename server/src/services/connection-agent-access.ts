import { and, eq } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agents, toolCatalogEntries, toolConnections, toolConnectionInstalls, toolProfiles, toolProfileEntries, toolPolicies, toolProfileBindings } from "@paperclipai/db";
import type { ConnectionIntentInteraction } from "@paperclipai/shared";
import { conflict } from "../errors.js";
import { agentPermissionsAreLowTrust } from "./trust-preset-resolver.js";
import { toolAccessPolicyService } from "./tool-access-policy.js";
import { logActivity } from "./activity-log.js";
import { asServerUpkeep } from "./owner-only-shared-content.js";

type AccessTools = NonNullable<ConnectionIntentInteraction["payload"]["accessRequest"]>["tools"];

/**
 * Called inside the caller's transaction after identity and installation checks. The profile and the rules that it writes are
 * the server's own, for this agent only, and never outrank a rule that holds or stops an action.
 */
export const grantConnectionAgentTools = (db: Db, input: Parameters<typeof grantAgentTools>[1]) =>
  asServerUpkeep("access that a card grants", () => grantAgentTools(db, input));

async function grantAgentTools(db: Db, input: {
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "applicationId">;
  agentId: string;
  userId: string;
  tools: AccessTools;
  interactionId?: string;
  context?: { issueId: string; projectId: string | null };
}) {
  const { connection, agentId, userId, tools, interactionId, context } = input;
  const catalog = await db.select().from(toolCatalogEntries).where(and(
    eq(toolCatalogEntries.companyId, connection.companyId), eq(toolCatalogEntries.connectionId, connection.id),
  )).for("update");
  const [agent] = await db
    .select({ permissions: agents.permissions })
    .from(agents)
    .where(and(eq(agents.id, agentId), eq(agents.companyId, connection.companyId)))
    .limit(1);
  const lowTrustAgent = Boolean(agent && agentPermissionsAreLowTrust(connection.companyId, agent.permissions));
  const installs = lowTrustAgent
    ? await db
        .select({ targetType: toolConnectionInstalls.targetType, targetId: toolConnectionInstalls.targetId })
        .from(toolConnectionInstalls)
        .where(and(
          eq(toolConnectionInstalls.companyId, connection.companyId),
          eq(toolConnectionInstalls.connectionId, connection.id),
        ))
    : [];
  const lowTrustOnCompanyWideInstall = lowTrustAgent
    && installs.some((install) => install.targetType === "company" && install.targetId === connection.companyId)
    && !installs.some((install) => install.targetType === "agent" && install.targetId === agentId);
  for (const requested of tools) {
    const tool = catalog.find(entry => entry.id === requested.catalogEntryId);
    if (!tool || tool.status !== "active" || tool.entryKind !== "tool" || tool.toolName !== requested.toolName
      || tool.versionHash !== requested.versionHash || (requested.permission === "allowed" && tool.riskLevel !== "read")) {
      throw conflict("The requested tools changed. Ask the agent for a new access request.");
    }
    const decision = await toolAccessPolicyService(db).decide({
      companyId: connection.companyId,
      actor: { actorType: "agent", actorId: agentId, agentId: agentId },
      runContext: context ?? {},
      request: { connectionId: connection.id, catalogEntryId: tool.id, toolName: tool.toolName, arguments: {} },
    });
    // A default deny only says no policy grants this tool yet; the grant below supplies the scoped profile and
    // approval. Explicit blocks and other policy denials still reject the grant. A low-trust agent gets
    // low_trust_default_deny instead of deny_default for an ungranted company-wide tool.
    const defaultDeny = decision.reasonCode === "deny_default" || decision.reasonCode === "low_trust_default_deny";
    if (decision.decision === "deny" && !defaultDeny) {
      throw conflict("An existing policy blocks this tool. Review the connection's permissions before granting access.");
    }
  }
  // An additive, agent-scoped profile leaves other connection permissions
  // and company-wide assignments intact. The caller supplies the exact reviewed tool set.
  const profileKey = `connection-intent:${connection.id}:${agentId}`;
  const [profile] = await db.insert(toolProfiles).values({
    companyId: connection.companyId, profileKey, name: profileKey, defaultAction: "deny",
    metadata: { source: "connection_intent", connectionId: connection.id, agentId: agentId },
  }).onConflictDoUpdate({ target: [toolProfiles.companyId, toolProfiles.profileKey], set: { status: "active", updatedAt: new Date() } }).returning();
  const entries = await db.select().from(toolProfileEntries).where(and(
    eq(toolProfileEntries.companyId, connection.companyId), eq(toolProfileEntries.profileId, profile.id),
  ));
  for (const tool of tools) {
    if (!entries.some(entry => entry.catalogEntryId === tool.catalogEntryId && entry.effect === "include")) {
      await db.insert(toolProfileEntries).values({ companyId: connection.companyId, profileId: profile.id,
        selectorType: "catalog_entry", effect: "include", catalogEntryId: tool.catalogEntryId,
        connectionId: connection.id, applicationId: connection.applicationId });
    }
    if (tool.permission === "ask_first") {
      const name = `connection-intent:${agentId}:${tool.catalogEntryId}`;
      await db.insert(toolPolicies).values({ companyId: connection.companyId, name, policyType: "require_approval", priority: 0,
        selectors: { agentId, connectionId: connection.id, catalogEntryId: tool.catalogEntryId },
        conditions: { actor: { agentId: agentId } },
        config: { source: "connection_intent", connectionId: connection.id, agentId: agentId },
        createdByUserId: userId,
      }).onConflictDoUpdate({ target: [toolPolicies.companyId, toolPolicies.name], set: { enabled: true, updatedAt: new Date() } });
    } else if (lowTrustOnCompanyWideInstall) {
      // A low-trust agent on a company-wide install needs a named allow for
      // each granted non-ask-first tool, or its grant still hits the default deny.
      const name = `connection-intent-allow:${agentId}:${tool.catalogEntryId}`;
      await db.insert(toolPolicies).values({ companyId: connection.companyId, name, policyType: "allow", priority: 100,
        selectors: { connectionId: connection.id, catalogEntryId: tool.catalogEntryId },
        conditions: { actor: { agentId: agentId } },
        config: { source: "connection_intent", connectionId: connection.id, agentId: agentId },
        createdByUserId: userId,
      }).onConflictDoUpdate({ target: [toolPolicies.companyId, toolPolicies.name], set: { enabled: true, updatedAt: new Date() } });
    }
  }
  await db.insert(toolProfileBindings).values({ companyId: connection.companyId, profileId: profile.id,
    targetType: "agent", targetId: agentId, priority: 100, createdByUserId: userId,
    metadata: { source: "connection_intent", connectionId: connection.id },
  }).onConflictDoNothing();
  await logActivity(db, { companyId: connection.companyId, actorType: "user", actorId: userId,
    action: "tool_connection.agent_access_granted", entityType: "tool_connection", entityId: connection.id,
    details: { ...(interactionId ? { interactionId } : {}), agentId, profileId: profile.id, tools: tools } });
}
