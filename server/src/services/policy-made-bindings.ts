import { and, eq, sql } from "drizzle-orm";
import {
  companySecretBindingApprovalRequirements,
  companySecretBindings,
  companySecretPolicyBindings,
  type Db,
} from "@paperclipai/db";

type Executor = Pick<Db, "insert" | "delete">;

/**
 * The record of the agent bindings the company's agent secret binding policy
 * applied with no person (`company_secret_policy_bindings`). A delivery
 * through a binding that a row matches is a no-card route and is checked again
 * at each delivery; a binding a person approved is not.
 */

/** Records a binding the policy applied, in the transaction that applies it. */
export async function recordPolicyMadeBinding(executor: Executor, input: {
  companyId: string;
  agentId: string;
  configPath: string;
  secretId: string;
  proposalId: string | null;
}) {
  await executor.insert(companySecretPolicyBindings).values({
    companyId: input.companyId,
    agentId: input.agentId,
    configPath: input.configPath,
    secretId: input.secretId,
    proposalId: input.proposalId,
  }).onConflictDoUpdate({
    target: [companySecretPolicyBindings.companyId, companySecretPolicyBindings.agentId, companySecretPolicyBindings.configPath],
    set: { secretId: input.secretId, proposalId: input.proposalId, createdAt: new Date() },
  });
}

/** A person approved a binding for this agent and path: it is no longer the policy's. */
export async function forgetPolicyMadeBinding(executor: Executor, input: {
  companyId: string;
  agentId: string;
  configPath: string;
}) {
  await executor.delete(companySecretPolicyBindings).where(and(
    eq(companySecretPolicyBindings.companyId, input.companyId),
    eq(companySecretPolicyBindings.agentId, input.agentId),
    eq(companySecretPolicyBindings.configPath, input.configPath),
  ));
}

/**
 * Drops the records of the company's agent whose binding at the path was removed or now
 * points at another secret. Call it after a write that rewrites the target's
 * bindings, in the same transaction. A record whose binding still holds the
 * same secret at the same path stays. A target that is not an agent has no
 * records.
 */
export async function prunePolicyMadeBindings(
  executor: Pick<Db, "delete">,
  companyId: string,
  target: { targetType: string; targetId: string },
) {
  if (target.targetType !== "agent" || !/^[0-9a-f-]{36}$/i.test(target.targetId)) return;
  await executor.delete(companySecretPolicyBindings).where(and(
    eq(companySecretPolicyBindings.companyId, companyId),
    eq(companySecretPolicyBindings.agentId, target.targetId),
    sql`not exists (
      select 1 from ${companySecretBindings} as binding
       where binding.company_id = ${companySecretPolicyBindings.companyId}
         and binding.target_type = 'agent'
         and binding.target_id = ${companySecretPolicyBindings.agentId}::text
         and binding.config_path = ${companySecretPolicyBindings.configPath}
         and binding.secret_id = ${companySecretPolicyBindings.secretId})`,
  ));
}

/** Whether the binding of this secret at this agent's path is one the policy applied. */
export async function isPolicyMadeBinding(executor: Pick<Db, "select">, input: {
  companyId: string;
  agentId: string;
  configPath: string;
  secretId: string;
}) {
  const rows = await executor.select({ id: companySecretPolicyBindings.id }).from(companySecretPolicyBindings).where(and(
    eq(companySecretPolicyBindings.companyId, input.companyId),
    eq(companySecretPolicyBindings.agentId, input.agentId),
    eq(companySecretPolicyBindings.configPath, input.configPath),
    eq(companySecretPolicyBindings.secretId, input.secretId),
  )).limit(1);
  return rows.length > 0;
}

/** Whether a company admin marked the secret as needing a person. */
export async function isSecretMarkedForPerson(executor: Pick<Db, "select">, input: { companyId: string; secretId: string }) {
  const rows = await executor.select({ secretId: companySecretBindingApprovalRequirements.secretId })
    .from(companySecretBindingApprovalRequirements)
    .where(and(
      eq(companySecretBindingApprovalRequirements.companyId, input.companyId),
      eq(companySecretBindingApprovalRequirements.secretId, input.secretId),
    ))
    .limit(1);
  return rows.length > 0;
}
