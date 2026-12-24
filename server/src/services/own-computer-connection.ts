import { and, eq, sql } from "drizzle-orm";
import { agentApiKeys, agents, companies, userCompanyPreferences, type Db } from "@paperclipai/db";
import { OWN_COMPUTER_PROVIDER } from "@paperclipai/shared";
import { conflict, forbidden, notFound, unprocessable } from "../errors.js";
import type { ExternalAdmissionTransaction } from "../modules/external-agents/index.js";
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
}) {
  const txDb = tx as unknown as Db;
  if (!await museIdentity(txDb).enabled(txDb, "own_computer")) {
    throw unprocessable("Connecting a person's own computer is switched off on this server.", { code: "paperclip_runner_own_computer_disabled" });
  }
  // Two approvals by the same person must not make two agents.
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:own-computer:${input.companyId}:${input.userId}`}, 0))`);
  const [company] = await tx.select().from(companies).where(eq(companies.id, input.companyId));
  if (!company) throw notFound("Company not found");

  let agentId = await personsOwnAgentId(txDb, input.companyId, input.userId);
  const created = agentId === null;
  if (agentId) {
    const [agent] = await tx.select().from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, input.companyId))).for("update");
    if (!agent || ["terminated", "pending_approval"].includes(agent.status)) throw conflict("Your agent in this organization cannot be connected now.");
    const instructions = keptInstructions(agent.adapterConfig);
    await updateAgentConfigurationInTransaction(txDb, agent.id, {
      adapterType: "paperclip_runner", adapterConfig: { ...instructions, ...RUNNER_CONFIG }, defaultEnvironmentId: null,
    }, { recordRevision: { createdByUserId: input.userId, source: "own-computer" } });
    if (!Object.keys(instructions).length) {
      const [moved] = await tx.select().from(agents).where(eq(agents.id, agent.id));
      await withDefaultInstructions(txDb, moved!);
    }
  } else {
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
  }
  // The rule "only its owner starts it" rests on this link, so an agent that is not the person's own gets no key.
  if (await personsOwnAgentId(txDb, input.companyId, input.userId) !== agentId) {
    throw forbidden("Approve this in the browser where you are signed in, so that the agent becomes your own.", { code: "own_computer_needs_person" });
  }
  const [key] = await tx.insert(agentApiKeys).values({ agentId, companyId: input.companyId, name: input.keyName,
    keyHash: input.keyHash, responsibleUserId: input.userId }).returning();
  const binding = await museRunnerBroker(txDb).bindOwnComputerInTransaction(tx, { companyId: input.companyId, agentId,
    ownerId: input.userId, apiKeyId: key!.id });
  const [agent] = await tx.select().from(agents).where(eq(agents.id, agentId));
  return { agent: agent!, key: key!, created, ...binding };
}
