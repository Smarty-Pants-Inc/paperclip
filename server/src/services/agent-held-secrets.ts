import { and, eq } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agents, companySecretBindings, companySecretPolicyBindings, companySecrets } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { inUuidArray } from "../database-id-filter.js";
import { forbidden } from "../errors.js";
import { collectSecretRefs } from "./agent-secret-bindings.js";
import { policyMadeBindingRefusal } from "./policy-made-bindings.js";

// Fork: an agent may put a company secret somewhere else (an agent's config, a project's or a routine's env, a tool
// connection) only if its own agent holds it, or if the target already had it. Knowing a secret's id (the secrets
// catalog shows every id) is not access to its value: the next run there would receive it. People are unchanged.

type Actor = Express.Request["actor"];

const secretKey = (id: string) => id.trim().toLowerCase();
const bindingKey = (binding: { secretId: string; configPath: string }) => `${secretKey(binding.secretId)}\0${binding.configPath}`;

/**
 * Which of `secretIds` the agent holds. This is the one place that answers it: every way in which an agent can put a
 * secret somewhere else asks here.
 *
 * A binding counts when a person set or approved it. A binding that the company's policy made with no person counts
 * while the agent gets its value: not when a company admin has marked the secret as needing a person, and not when the
 * 1Password connection does not give the field to this agent (`policyMadeBindingRefusal`, as at a delivery, but as a
 * preview, which uses up no rate limit). An agent that has the secret in both ways holds it.
 *
 * What the connection gives can depend on the run: on its project, its task or its person. So the agent has to get the
 * value in the run that asks (`runId`), and also with no run, since other runs get it where the secret is put.
 *
 * `adapterConfig` is the agent's own config; its secret refs count beside the binding rows. Without it only rows count.
 * An error is not an answer: it goes to the caller, and the change fails.
 */
export async function companySecretIdsHeldByAgent(
  db: Pick<Db, "select">,
  input: { companyId: string; agentId: string; runId: string | null | undefined; secretIds: readonly string[]; adapterConfig?: unknown },
): Promise<Set<string>> {
  const { companyId, agentId } = input;
  const asked = [...new Set(input.secretIds.map(secretKey))];
  if (asked.length === 0) return new Set();
  const rows = await db.select({ secretId: companySecretBindings.secretId, configPath: companySecretBindings.configPath })
    .from(companySecretBindings).where(and(
      eq(companySecretBindings.companyId, companyId),
      eq(companySecretBindings.targetType, "agent"),
      eq(companySecretBindings.targetId, agentId),
      inUuidArray(companySecretBindings.secretId, asked),
    ));
  const made = isUuidLike(agentId)
    ? await db.select({ secretId: companySecretPolicyBindings.secretId, configPath: companySecretPolicyBindings.configPath })
      .from(companySecretPolicyBindings).where(and(
        eq(companySecretPolicyBindings.companyId, companyId),
        eq(companySecretPolicyBindings.agentId, agentId),
        inUuidArray(companySecretPolicyBindings.secretId, asked),
      ))
    : [];
  const policyMade = new Set(made.map(bindingKey));
  const held = new Set<string>();
  const onlyByPolicy = new Set<string>();
  for (const binding of [...rows, ...collectSecretRefs(input.adapterConfig)]) {
    const id = secretKey(binding.secretId);
    if (asked.includes(id)) (policyMade.has(bindingKey(binding)) ? onlyByPolicy : held).add(id);
  }
  const open = [...onlyByPolicy].filter((id) => !held.has(id));
  if (open.length === 0) return held;
  const secrets = await db.select({ id: companySecrets.id, provider: companySecrets.provider, externalRef: companySecrets.externalRef })
    .from(companySecrets).where(and(eq(companySecrets.companyId, companyId), inUuidArray(companySecrets.id, open)));
  // A key that belongs to no run can name anything as its run; only a run's id counts here.
  const runs = input.runId && isUuidLike(input.runId) ? [input.runId, null] : [null];
  for (const secret of secrets) {
    let refused = false;
    for (const runId of runs) refused ||= await policyMadeBindingRefusal(db, { companyId, agentId, runId, secret, mode: "preview" }) !== null;
    if (!refused) held.add(secretKey(secret.id));
  }
  return held;
}

/** The config paths (`env.KEY`) of secret refs in the config `next` that `previous` did not have and the agent does not hold. */
export async function unheldAddedSecretRefPaths(
  db: Db,
  input: { agentId: string | null | undefined; runId: string | null | undefined; companyId: string; next: unknown; previous: unknown },
): Promise<string[]> {
  const before = new Set(collectSecretRefs(input.previous).map((ref) => secretKey(ref.secretId)));
  const added = collectSecretRefs(input.next).filter((ref) => !before.has(secretKey(ref.secretId)));
  if (added.length === 0) return [];
  // The agent is read within the target's company only.
  const [agent] = input.agentId
    ? await db.select({ id: agents.id, adapterConfig: agents.adapterConfig }).from(agents)
      .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)))
    : [];
  const held = agent
    ? await companySecretIdsHeldByAgent(db, {
      companyId: input.companyId, agentId: agent.id, runId: input.runId, adapterConfig: agent.adapterConfig,
      secretIds: added.map((ref) => ref.secretId),
    })
    : new Set<string>();
  return [...new Set(added.filter((ref) => !held.has(secretKey(ref.secretId))).map((ref) => ref.configPath))].sort();
}

/**
 * Refuses (403) adding to a project's or routine's env a secret ref the given agent does not hold. Call it only for an
 * agent's change; a null agent id holds nothing.
 */
export async function assertAgentHoldsAddedEnvSecretRefs(
  db: Db,
  agent: { agentId?: string | null; runId?: string | null },
  input: { companyId: string; nextEnv: unknown; previousEnv: unknown; target: "project" | "routine" },
): Promise<void> {
  const refused = await unheldAddedSecretRefPaths(db, {
    agentId: agent.agentId, runId: agent.runId, companyId: input.companyId,
    next: { env: input.nextEnv }, previous: { env: input.previousEnv },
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
  await assertAgentHoldsAddedEnvSecretRefs(db, actor, input);
}
