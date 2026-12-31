import { and, eq } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agents, companySecretBindings } from "@paperclipai/db";
import { forbidden } from "../errors.js";
import { collectSecretRefs } from "./agent-secret-bindings.js";

// Fork: an agent may bind into a project's or a routine's env only a company secret its own agent already holds
// (bound in its own config or its own binding rows), or one the target already had. This is the same rule the agent
// routes apply to an agent's config. Knowing a secret's id (the secrets catalog shows every id) is not access to its
// value: the next run in that project, or of that routine, would receive it. People are unchanged.

type Actor = Express.Request["actor"];

const secretKey = (id: string) => id.trim().toLowerCase();

/** The config paths (`env.KEY`) of secret refs in `nextEnv` that `previousEnv` did not have and the agent does not hold. */
export async function unheldAddedEnvSecretRefPaths(
  db: Db,
  input: { agentId: string | null | undefined; companyId: string; nextEnv: unknown; previousEnv: unknown },
): Promise<string[]> {
  const before = new Set(collectSecretRefs({ env: input.previousEnv }).map((ref) => secretKey(ref.secretId)));
  const added = collectSecretRefs({ env: input.nextEnv }).filter((ref) => !before.has(secretKey(ref.secretId)));
  if (added.length === 0) return [];
  // The agent is read within the target's company only.
  const [agent] = input.agentId
    ? await db.select({ id: agents.id, adapterConfig: agents.adapterConfig }).from(agents)
      .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)))
    : [];
  const held = new Set<string>();
  if (agent) {
    for (const ref of collectSecretRefs(agent.adapterConfig)) held.add(secretKey(ref.secretId));
    if (added.some((ref) => !held.has(secretKey(ref.secretId)))) {
      const rows = await db.select({ secretId: companySecretBindings.secretId }).from(companySecretBindings).where(and(
        eq(companySecretBindings.companyId, input.companyId),
        eq(companySecretBindings.targetType, "agent"),
        eq(companySecretBindings.targetId, agent.id),
      ));
      for (const row of rows) if (typeof row.secretId === "string") held.add(secretKey(row.secretId));
    }
  }
  return [...new Set(added.filter((ref) => !held.has(secretKey(ref.secretId))).map((ref) => ref.configPath))].sort();
}

/**
 * Refuses (403) adding to a project's or routine's env a secret ref the given agent does not hold. Call it only for an
 * agent's change; a null agent id holds nothing.
 */
export async function assertAgentHoldsAddedEnvSecretRefs(
  db: Db,
  agentId: string | null,
  input: { companyId: string; nextEnv: unknown; previousEnv: unknown; target: "project" | "routine" },
): Promise<void> {
  const refused = await unheldAddedEnvSecretRefPaths(db, {
    agentId,
    companyId: input.companyId,
    nextEnv: input.nextEnv,
    previousEnv: input.previousEnv,
  });
  if (refused.length === 0) return;
  throw forbidden(
    `An agent can put into a ${input.target}'s env only a secret that it already holds itself (${refused.join(", ")}). Nothing was changed. `
      + `What helps: ask a person to set it on the ${input.target}, or fetch the value where it is kept `
      + "(for example 1Password), inside the script that uses it. "
      + "Inside a heartbeat run, the run's own agent token can also ask for the secret on its own agent with "
      + "POST /api/agents/me/secret-proposals (kind \"binding\"); the answer says whether it is attached, waits, or needs a person.",
  );
}

/** The same refusal for a request's actor: an agent actor is checked; people are unchanged. */
export async function assertAgentActorHoldsAddedEnvSecretRefs(
  db: Db,
  actor: Actor,
  input: { companyId: string; nextEnv: unknown; previousEnv: unknown; target: "project" | "routine" },
): Promise<void> {
  if (actor.type !== "agent") return;
  await assertAgentHoldsAddedEnvSecretRefs(db, actor.agentId ?? null, input);
}
