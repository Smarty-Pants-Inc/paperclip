import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import {
  agentApiKeys, agents, cliAuthChallenges, companies, dotAgentBindings as dot,
  museAgentBindings as muse, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { OWN_COMPUTER_PROVIDER, type OwnComputerTarget, type ResolveCliAuthChallenge } from "@paperclipai/shared";
import { conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { withExternalAdmissionGuard, type ExternalAdmissionTransaction } from "../modules/external-agents/admission.js";
import { requestIsPerson } from "../lib/request-attribution.js";
import { authorizationService, type AuthorizationActor } from "./authorization.js";
import { initializePrimaryAgent, LOCAL_BOARD_USER_ID } from "./primary-agent.js";
import { requestAgentHireInTransaction } from "./agent-lifecycle.js";
import { updateAgentConfigurationInTransaction } from "./agent-configuration-transaction.js";
import { grantHiredAgentMembership } from "./agent-hiring.js";
import { agentInstructionsService } from "./agent-instructions.js";
import { loadDefaultAgentInstructionsBundle } from "./default-agent-instructions.js";
import { accessService } from "./access.js";
import { museIdentity } from "./muse-identity.js";
import { museRunnerBroker } from "./muse-runner-broker.js";
import type { ActivityPublication } from "./activity-log.js";

const RUNNER_CONFIG = { provider: OWN_COMPUTER_PROVIDER, lifecycleMode: "per_turn", allowUnmeteredProvider: true,
  dotWorkspaceAccess: false, dotAttachmentAccess: false } as const;

/** What the agent is told stays; the model, sign-in and workspace of its former runtime do not apply to a person's computer. */
function keptInstructions(config: unknown): Record<string, unknown> {
  return Object.fromEntries(Object.entries((config ?? {}) as Record<string, unknown>).filter(([key]) => key.startsWith("instructions")));
}

/** An agent that never had instructions starts with the default ones, as every new agent does. */
async function withDefaultInstructions(txDb: Db, agent: Pick<typeof agents.$inferSelect, "id" | "companyId" | "name" | "adapterConfig">) {
  const bundle = await agentInstructionsService(txDb).materializeManagedBundle(agent,
    await loadDefaultAgentInstructionsBundle("default"), { entryFile: "AGENTS.md", replaceExisting: false });
  await updateAgentConfigurationInTransaction(txDb, agent.id, { adapterConfig: { ...bundle.adapterConfig, ...RUNNER_CONFIG } });
}

/** Offer only the signed-in person's active memberships. A challenge token alone never lists targets. */
export async function listOwnComputerTargets(db: Db, userId: string, requested: string | null, companyIds: string[]): Promise<OwnComputerTarget[]> {
  if (!companyIds.length || userId === LOCAL_BOARD_USER_ID || !await museIdentity(db).enabled(db, "own_computer")) return [];
  const rows = await db.select({
    companyId: companies.id, companyName: companies.name, approvalRequired: companies.requireBoardApprovalForNewAgents,
    agentId: userCompanyPreferences.primaryAgentId, agentName: agents.name, status: agents.status,
    bindingId: muse.id, kind: muse.kind, operatorId: muse.operatorId, revision: muse.revision,
    keyName: agentApiKeys.name, computerName: cliAuthChallenges.clientName, other: dot.providerKind,
  }).from(companies)
    .leftJoin(userCompanyPreferences, and(eq(userCompanyPreferences.companyId, companies.id), eq(userCompanyPreferences.userId, userId)))
    .leftJoin(agents, and(eq(agents.companyId, companies.id), eq(agents.id, userCompanyPreferences.primaryAgentId)))
    .leftJoin(muse, and(eq(muse.companyId, companies.id), eq(muse.agentId, agents.id), isNull(muse.revokedAt)))
    .leftJoin(dot, and(eq(dot.companyId, companies.id), eq(dot.agentId, agents.id), isNull(dot.revokedAt)))
    .leftJoin(agentApiKeys, and(eq(agentApiKeys.companyId, companies.id), eq(agentApiKeys.agentId, agents.id),
      eq(agentApiKeys.id, muse.apiKeyId), eq(agentApiKeys.responsibleUserId, userId)))
    .leftJoin(cliAuthChallenges, and(eq(cliAuthChallenges.requestedCompanyId, companies.id),
      eq(cliAuthChallenges.approvedAgentId, agents.id), eq(cliAuthChallenges.approvedByUserId, userId),
      eq(cliAuthChallenges.pendingKeyHash, agentApiKeys.keyHash)))
    .where(and(inArray(companies.id, companyIds), eq(companies.status, "active"), requested ? eq(companies.id, requested) : undefined))
    .orderBy(companies.name, companies.id);
  return rows.map(row => {
    const other = row.other === "grok_bot" ? "Grok Bot" : row.other ? "Dot" : row.kind === "muse" ? "Muse" : null;
    const connected = row.bindingId && row.kind === "own_computer" && row.operatorId === userId && row.keyName
      ? { bindingId: row.bindingId, name: row.computerName ?? row.keyName, revision: row.revision! } : null;
    let unavailable: string | null = null;
    if (other) unavailable = `This agent is connected to ${other}. End that connection first.`;
    else if (row.bindingId && !connected) unavailable = "This agent already has another connection.";
    else if (row.agentId && (!row.status || ["terminated", "pending_approval"].includes(row.status))) unavailable = "This agent is unavailable.";
    else if (!row.agentId && row.approvalRequired) unavailable = "Ask an owner to approve an agent for you first.";
    return { companyId: row.companyId, companyName: row.companyName, agentId: row.agentId, agentName: row.agentName, connected, unavailable };
  });
}

/** The person's own agent in this company, found by the person and never by a name. */
export async function personsOwnAgentId(db: Pick<Db, "select">, companyId: string, userId: string): Promise<string | null> {
  const [row] = await db.select({ agentId: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId)));
  return row?.agentId ?? null;
}

/**
 * Runs inside the approval's transaction, after the caller checked that this
 * person may create agents here. The person's own agent moves to the computer;
 * a person without one gets one. Either both the agent and its key exist
 * afterwards, or neither does.
 */
export async function connectOwnComputerInTransaction(tx: ExternalAdmissionTransaction, publications: ActivityPublication[], input: {
  companyId: string; userId: string; name: string; role: string; keyName: string; keyHash: string;
  actor: AuthorizationActor; choice: NonNullable<ResolveCliAuthChallenge["ownComputer"]>;
}) {
  const txDb = tx as unknown as Db;
  if (input.userId === LOCAL_BOARD_USER_ID || !requestIsPerson(input.userId)) {
    throw forbidden("Sign in to connect your own computer.", { code: "own_computer_needs_person" });
  }
  if (!await museIdentity(txDb).enabled(txDb, "own_computer")) {
    throw unprocessable("Connecting a person's own computer is switched off on this server.", { code: "paperclip_runner_own_computer_disabled" });
  }
  // Two approvals by the same person must not make two agents.
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:own-computer:${input.companyId}:${input.userId}`}, 0))`);
  const [company] = await tx.select().from(companies).where(eq(companies.id, input.companyId)).for("share");
  if (!company) throw notFound("Company not found");
  if (company.status !== "active") throw conflict("This organization is closed.", { code: "organization_closed" });

  const changed = () => conflict("Your agent or its connection changed. Review it again.", { code: "own_computer_target_changed" });
  const expected = input.choice.agentId;
  let agentId: string;
  if (expected) {
    agentId = expected;
    await withExternalAdmissionGuard(tx, input.companyId, expected, async () => {
      // Match the order used by pairing and primary selection: admission, agent, preference.
      const [agent] = await tx.select().from(agents).where(and(eq(agents.id, expected), eq(agents.companyId, input.companyId))).for("update");
      const [owner] = await tx.select({ id: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
        .where(and(eq(userCompanyPreferences.companyId, input.companyId), eq(userCompanyPreferences.userId, input.userId))).for("update");
      if (!agent || owner?.id !== expected || ["terminated", "pending_approval"].includes(agent.status)) throw changed();
      const decision = await authorizationService(txDb).decide({
        actor: input.actor, action: "agent_config:update",
        resource: { type: "agent", companyId: input.companyId, agentId: agent.id },
      });
      if (!decision.allowed) throw forbidden(decision.explanation ?? "Missing permission to change this agent's settings.",
        { code: "forbidden", reason: decision.reason });

      const [other] = await tx.select({ id: dot.id }).from(dot).where(and(
        eq(dot.companyId, input.companyId), eq(dot.agentId, expected), isNull(dot.revokedAt))).for("update");
      if (other) throw changed();
      const instructions = keptInstructions(agent.adapterConfig);
      await updateAgentConfigurationInTransaction(txDb, agent.id, {
        adapterType: "paperclip_runner", adapterConfig: { ...instructions, ...RUNNER_CONFIG }, defaultEnvironmentId: null,
      }, { recordRevision: { createdByUserId: input.userId, source: "own-computer" } });
      if (!Object.keys(instructions).length) {
        const [moved] = await tx.select().from(agents).where(and(eq(agents.id, agent.id), eq(agents.companyId, input.companyId)));
        await withDefaultInstructions(txDb, moved!);
      }
    });
  } else {
    if (input.choice.replacesBindingId || await personsOwnAgentId(txDb, input.companyId, input.userId)) throw changed();
    if (company.requireBoardApprovalForNewAgents) {
      throw conflict("This organization approves new agents first. Ask an owner to create your agent, then connect again.", { code: "board_approval_required" });
    }
    const hired = await requestAgentHireInTransaction(txDb, publications, input.companyId, {
      name: input.name, role: input.role, adapterType: "paperclip_runner", adapterConfig: { ...RUNNER_CONFIG },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, status: "idle",
    }, { createdByUserId: input.userId });
    await grantHiredAgentMembership(accessService(txDb), input.companyId, hired.id, input.userId);
    await withDefaultInstructions(txDb, hired);
    agentId = hired.id;
    // Termination clears the primary but deliberately leaves automatic initialization off.
    // This approval explicitly selected a new primary; never overwrite a concurrent choice.
    await initializePrimaryAgent(txDb, input.companyId, input.userId, agentId, { explicitIfEmpty: true });
  }
  // The rule "only its owner starts it" rests on this link, so an agent that is not the person's own gets no key.
  if (await personsOwnAgentId(txDb, input.companyId, input.userId) !== agentId) {
    throw changed();
  }
  const [key] = await tx.insert(agentApiKeys).values({ agentId, companyId: input.companyId, name: input.keyName,
    keyHash: input.keyHash, responsibleUserId: input.userId }).returning();
  const binding = await museRunnerBroker(txDb).bindOwnComputerInTransaction(tx, { companyId: input.companyId, agentId,
    ownerId: input.userId, apiKeyId: key!.id, replacesBindingId: input.choice.replacesBindingId, replacesRevision: input.choice.replacesRevision });
  const [agent] = await tx.select().from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, input.companyId)));
  return { agent: agent!, key: key!, created: expected === null, ...binding };
}
