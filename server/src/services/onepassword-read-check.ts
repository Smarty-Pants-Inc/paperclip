import { and, eq, sql } from "drizzle-orm";
import {
  companyMemberships,
  companySecretBindings,
  companySecretPolicyBindings,
  companySecrets,
  connectionGrantMembers,
  connectionGrants,
  heartbeatRuns,
  runIdentityContexts,
  toolApplications,
  toolCatalogEntries,
  toolConnections,
  type Db,
} from "@paperclipai/db";
import type { ToolAccessDecisionInput, ToolPolicyDecision } from "@paperclipai/shared";
import { HttpError, unprocessable } from "../errors.js";
import { ONEPASSWORD_PROVIDER_ID } from "../secrets/onepassword-provider.js";
import { isOnePasswordProviderToken, onePasswordProviderTokenSha256 } from "../secrets/onepassword-token.js";
import { formatOnePasswordReference, parseOnePasswordReference, type OnePasswordFieldIds } from "../secrets/onepassword/reference.js";
import { connectionGrantCredentialRef, resolveConnectionGrantSecret } from "./connection-credentials.js";
import { isCurrentOnePasswordEntry, isOnePasswordConnection } from "./connectors/onepassword/catalog.js";
import { boundedMcpToolName } from "./mcp-tool-names.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { toolAccessPolicyService } from "./tool-access-policy.js";

/**
 * Checks a policy binding against the shared grant audience and tool policy
 * for a field or item read. This is not a call to the connector: it does not
 * check health or predict the result size. Only "allow" passes. Delivery
 * consumes the action's rate limit; a binding preview does not.
 */

/** The code of a value the read check withholds. */
export const CONNECTION_WITHHOLDS = "connection_withholds" as const;

const VALUE_READ_TOOLS = ["onepassword_resolve_secret", "onepassword_get_item"] as const;

export type ReadCheckMode = "preview" | "delivery";

export type ReadCheckDecision = {
  connectionId: string;
  tool: (typeof VALUE_READ_TOOLS)[number];
  decision: ToolPolicyDecision;
  reasonCode: string;
};

export type ReadCheckOutcome =
  | { allowed: true; connectionId: string; tool: (typeof VALUE_READ_TOOLS)[number] }
  | {
      allowed: false;
      code: typeof CONNECTION_WITHHOLDS;
      /** Plain words for the record and for the agent; never a value. */
      reason: string;
      /** Matching connections whose shared grant admits this run (or no run). */
      connectionsCounted: number;
      decisions: ReadCheckDecision[];
    };

/** The person the shared account's audience counts, an active member, or nobody. */
type GrantActor = { userId: string | null };

/** A connection that may serve a call, with the active application the gateway offers its actions under. */
type ReadCheckConnection = {
  connection: typeof toolConnections.$inferSelect;
  application: Pick<typeof toolApplications.$inferSelect, "id" | "applicationKey" | "name">;
};

type SecretShape = Pick<typeof companySecrets.$inferSelect, "provider" | "externalRef">;

export function isOnePasswordPointer(secret: Pick<SecretShape, "provider">) {
  return secret.provider === ONEPASSWORD_PROVIDER_ID;
}

export function onePasswordReadCheckService(db: Db) {
  const policy = toolAccessPolicyService(db);

  // Whom a call to the connection in this run would count, from the persisted run only: the person of its active
  // identity, by the gateway's own rule. A run that nobody asked for carries the company's default person, and counts
  // nobody. Null when no call could be made: the run is not this agent's, or the person it carries, the default one
  // included, is not an active member who may write (Paperclip refuses that run's own requests for a connection), or
  // the gateway serves the run no such connection.
  async function grantActor(companyId: string, agentId: string, runId: string | null): Promise<GrantActor | null> {
    if (!runId) return { userId: null };
    const [run] = await db.select({
      userId: heartbeatRuns.responsibleUserId,
      identityContextId: heartbeatRuns.activeIdentityContextId,
      issueId: boundRunIssueIdSql(),
      identity: { cause: runIdentityContexts.cause, responsibleUserId: runIdentityContexts.responsibleUserId },
    }).from(heartbeatRuns).leftJoin(runIdentityContexts, and(
      eq(runIdentityContexts.id, heartbeatRuns.activeIdentityContextId),
      eq(runIdentityContexts.runId, heartbeatRuns.id),
      eq(runIdentityContexts.companyId, heartbeatRuns.companyId),
    )).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.id, runId),
    )).limit(1);
    if (!run || (run.identityContextId && !run.identity)) return null;
    // A run from before run identities has only its own column.
    const carriedUserId = run.identity ? run.identity.responsibleUserId : run.userId;
    if (carriedUserId !== null) {
      const [membership] = await db.select({ role: companyMemberships.membershipRole }).from(companyMemberships).where(and(
        eq(companyMemberships.companyId, companyId),
        eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, carriedUserId),
        eq(companyMemberships.status, "active"),
      )).limit(1);
      if (!membership || membership.role === "viewer") return null;
    }
    const { githubGuestBotConnectionForSession } = await import("./chat-github-tools.js");
    try {
      if (await githubGuestBotConnectionForSession(db, { companyId, agentId, runId, issueId: run.issueId })) return null;
    } catch (error) {
      // The gateway answers a call with this refusal too. Any other error is not an answer.
      if (error instanceof HttpError && error.status === 403) return null;
      throw error;
    }
    const { runIdentityActingUserId } = await import("./tool-gateway.js");
    return { userId: run.identity ? runIdentityActingUserId(run.identity) : carriedUserId };
  }

  /**
   * Whether the connection's own credential is the provider's token. Only a
   * shared connection counts: every agent's call then uses its default
   * organization grant. A person's own grant, an agent's dedicated grant and a
   * credential from outside Paperclip's vault prove nothing here. The two
   * values are compared inside the server by SHA-256 and neither is kept.
   */
  async function sharedGrantMatches(connection: typeof toolConnections.$inferSelect, actor: GrantActor) {
    if (connection.credentialSource !== "paperclip_vault" || connection.credentialPolicy !== "shared") return false;
    const headerRefs = (connection.credentialRefs ?? []).filter((ref) =>
      ref.placement === "header" && ref.key.toLowerCase() === "authorization");
    if (headerRefs.length !== 1) return false;
    const headerRef = headerRefs[0]!;
    const [grant] = await db.select().from(connectionGrants).where(and(
      eq(connectionGrants.companyId, connection.companyId),
      eq(connectionGrants.connectionId, connection.id),
      eq(connectionGrants.kind, "organization"),
      eq(connectionGrants.isDefault, true),
      eq(connectionGrants.status, "active"),
    )).limit(1);
    if (!grant || grant.externalCredential) return false;
    const members = await db.select({ id: connectionGrantMembers.subjectId }).from(connectionGrantMembers).where(and(
      eq(connectionGrantMembers.companyId, connection.companyId),
      eq(connectionGrantMembers.grantId, grant.id),
      eq(connectionGrantMembers.subjectType, "user"),
    ));
    const { isConnectionGrantAudienceAllowed } = await import("./tool-gateway.js");
    if (!isConnectionGrantAudienceAllowed(members.map((member) => member.id), actor.userId, actor.userId !== null)) return false;
    const grantRef = connectionGrantCredentialRef(grant, headerRef);
    if (!grantRef) return false;
    let header: string;
    try {
      const { value } = await resolveConnectionGrantSecret(db, connection, grant, grantRef, {
        consumerType: "tool_connection",
        consumerId: connection.id,
        actorType: "system",
        actorId: null,
      }, "provider");
      header = `${headerRef.prefix ?? ""}${value}`;
    } catch {
      return false;
    }
    // The connector reads its token from "Bearer <token>" (connectors/onepassword/client.ts).
    return header.startsWith("Bearer ") && isOnePasswordProviderToken(header.slice("Bearer ".length));
  }

  /** Only matching shared grants usable by this run, before consuming any action limits. */
  async function connectionsThatCount(companyId: string, actor: GrantActor): Promise<ReadCheckConnection[]> {
    if (!onePasswordProviderTokenSha256()) return [];
    const candidates = await db.select({
      connection: toolConnections,
      application: { id: toolApplications.id, applicationKey: toolApplications.applicationKey, name: toolApplications.name },
    }).from(toolConnections).innerJoin(toolApplications, and(
      eq(toolApplications.id, toolConnections.applicationId),
      eq(toolApplications.companyId, toolConnections.companyId),
      eq(toolApplications.status, "active"),
      eq(toolApplications.type, "rest_api"),
    )).where(and(
      eq(toolConnections.companyId, companyId),
      eq(toolConnections.enabled, true),
      eq(toolConnections.status, "active"),
      eq(toolConnections.transport, "rest_api"),
    )).orderBy(toolConnections.createdAt, toolConnections.id);
    const counted: ReadCheckConnection[] = [];
    for (const candidate of candidates) {
      if (!isOnePasswordConnection(candidate.connection)) continue;
      if (await sharedGrantMatches(candidate.connection, actor)) counted.push(candidate);
    }
    return counted;
  }

  async function decideValueRead(input: {
    companyId: string;
    agentId: string;
    runId: string | null;
    connection: ReadCheckConnection["connection"];
    application: ReadCheckConnection["application"];
    tool: (typeof VALUE_READ_TOOLS)[number];
    reference: OnePasswordFieldIds;
    mode: ReadCheckMode;
  }) {
    const { application } = input;
    const [entry] = await db.select({
      id: toolCatalogEntries.id,
      toolName: toolCatalogEntries.toolName,
      riskLevel: toolCatalogEntries.riskLevel,
      versionHash: toolCatalogEntries.versionHash,
      schemaHash: toolCatalogEntries.schemaHash,
    }).from(toolCatalogEntries).where(and(
      eq(toolCatalogEntries.companyId, input.companyId),
      eq(toolCatalogEntries.connectionId, input.connection.id),
      eq(toolCatalogEntries.toolName, input.tool),
      eq(toolCatalogEntries.status, "active"),
    )).limit(1);
    // A connection whose catalog has no such action, or an outdated one that a call would be refused for, gives
    // nothing by it.
    if (!entry || !isCurrentOnePasswordEntry(entry)) return null;
    // The request as the gateway makes it for this action (its descriptor: name, provider type, application key).
    const { connectionToolNamespace, slugSegment } = await import("./tool-gateway.js");
    const gatewayToolName = boundedMcpToolName(`${connectionToolNamespace({
      connectionId: input.connection.id,
      transport: input.connection.transport,
      connectionName: input.connection.name,
      config: input.connection.config,
      applicationKey: application.applicationKey,
      applicationName: application.name,
    })}:${slugSegment(entry.toolName, "tool")}`, [input.connection.id, application.id, entry.toolName]);
    const decisionInput: ToolAccessDecisionInput = {
      companyId: input.companyId,
      actor: { actorType: "agent", actorId: input.agentId, agentId: input.agentId },
      runContext: input.runId ? { heartbeatRunId: input.runId } : null,
      request: {
        connectionId: input.connection.id,
        applicationId: application.id,
        applicationKey: application.applicationKey,
        catalogEntryId: entry.id,
        providerType: "provider_rest",
        toolName: gatewayToolName,
        upstreamToolName: entry.toolName,
        riskLevel: entry.riskLevel,
        arguments: input.tool === "onepassword_resolve_secret"
          ? { reference: formatOnePasswordReference(input.reference) }
          : { vaultId: input.reference.vaultId, itemId: input.reference.itemId },
        sideEffecting: false,
      },
      consumeRateLimit: input.mode === "delivery",
    };
    return policy.decide(decisionInput);
  }

  /**
   * The check itself. `runId` null decides with no task, project or routine,
   * as for an agent that is not running. Callers do not yet supply the
   * optional item-size hint that would exclude an oversized item read.
   */
  async function check(input: {
    companyId: string;
    agentId: string;
    runId: string | null;
    reference: OnePasswordFieldIds;
    mode: ReadCheckMode;
    itemOverResultLimit?: boolean;
  }): Promise<ReadCheckOutcome> {
    const actor = await grantActor(input.companyId, input.agentId, input.runId);
    const connections = actor ? await connectionsThatCount(input.companyId, actor) : [];
    const decisions: ReadCheckDecision[] = [];
    for (const { connection, application } of connections) {
      for (const tool of VALUE_READ_TOOLS) {
        if (tool === "onepassword_get_item" && input.itemOverResultLimit) continue;
        const decision = await decideValueRead({ ...input, connection, application, tool });
        if (!decision) continue;
        decisions.push({ connectionId: connection.id, tool, decision: decision.decision, reasonCode: decision.reasonCode });
        if (decision.decision === "allow") return { allowed: true, connectionId: connection.id, tool };
      }
    }
    return {
      allowed: false,
      code: CONNECTION_WITHHOLDS,
      reason: connections.length === 0
        ? "No matching 1Password connection is available to this agent here, so the value is withheld."
        : "The 1Password connection does not give this field to this agent here, so the value is withheld.",
      connectionsCounted: connections.length,
      decisions,
    };
  }

  /**
   * The check for one secret. A secret that is not a 1Password pointer is not
   * this check's: it passes. A pointer whose stored reference is not made of
   * ids is withheld.
   */
  async function checkSecretForAgent(input: {
    companyId: string;
    agentId: string;
    runId: string | null;
    secret: SecretShape;
    mode: ReadCheckMode;
    itemOverResultLimit?: boolean;
  }): Promise<ReadCheckOutcome | { allowed: true; notApplicable: true }> {
    if (!isOnePasswordPointer(input.secret)) return { allowed: true, notApplicable: true };
    const reference = parseOnePasswordReference(input.secret.externalRef);
    if (!reference) {
      return {
        allowed: false,
        code: CONNECTION_WITHHOLDS,
        reason: "The pointer's stored reference is not a 1Password reference by ids, so the value is withheld.",
        connectionsCounted: 0,
        decisions: [],
      };
    }
    return check({ ...input, reference });
  }

  /**
   * For the cut-over's refusal: the policy-made bindings of the secret whose
   * receiving agent fails the read check (with no run, as a preview). With
   * `externalRef`, the field it names is checked and the stored reference is
   * ignored; without it, the secret must already be a pointer and its own
   * reference is used.
   */
  async function policyMadeBindingsFailingReadCheck(input: {
    companyId: string;
    secretId: string;
    externalRef?: string;
  }): Promise<Array<{ agentId: string; configPath: string }>> {
    let reference: OnePasswordFieldIds | null;
    if (input.externalRef !== undefined) {
      reference = parseOnePasswordReference(input.externalRef);
      if (!reference) throw unprocessable("The 1Password reference must be made of ids", { code: "invalid_request" });
    } else {
      const [secret] = await db.select({ provider: companySecrets.provider, externalRef: companySecrets.externalRef })
        .from(companySecrets)
        .where(and(eq(companySecrets.id, input.secretId), eq(companySecrets.companyId, input.companyId)))
        .limit(1);
      reference = secret && isOnePasswordPointer(secret) ? parseOnePasswordReference(secret.externalRef) : null;
      if (!reference) {
        throw unprocessable("Name the 1Password reference the secret will point at", { code: "invalid_request" });
      }
    }
    const records = await db.select({
      agentId: companySecretPolicyBindings.agentId,
      configPath: companySecretPolicyBindings.configPath,
    }).from(companySecretPolicyBindings)
      .innerJoin(companySecretBindings, and(
        eq(companySecretBindings.companyId, companySecretPolicyBindings.companyId),
        eq(companySecretBindings.targetType, "agent"),
        eq(companySecretBindings.targetId, sql`${companySecretPolicyBindings.agentId}::text`),
        eq(companySecretBindings.configPath, companySecretPolicyBindings.configPath),
        eq(companySecretBindings.secretId, companySecretPolicyBindings.secretId),
      ))
      .where(and(
        eq(companySecretPolicyBindings.companyId, input.companyId),
        eq(companySecretPolicyBindings.secretId, input.secretId),
      ))
      .orderBy(companySecretPolicyBindings.agentId, companySecretPolicyBindings.configPath);
    const failing: Array<{ agentId: string; configPath: string }> = [];
    const seen = new Set<string>();
    for (const record of records) {
      const key = `${record.agentId}\0${record.configPath}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const outcome = await check({ companyId: input.companyId, agentId: record.agentId, runId: null, reference, mode: "preview" });
      if (!outcome.allowed) failing.push({ agentId: record.agentId, configPath: record.configPath });
    }
    return failing;
  }

  return { check, checkSecretForAgent, policyMadeBindingsFailingReadCheck };
}
