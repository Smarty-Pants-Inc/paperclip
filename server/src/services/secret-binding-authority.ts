import { and, eq, or, sql } from "drizzle-orm";
import {
  agents, authUsers, companies, companyMemberships, heartbeatRuns, issues, projects, type Db,
} from "@paperclipai/db";
import { isAgentStatusInvokable } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { authorizationService } from "./authorization.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

export const CLOSED_BINDING_REASON = "Issue closed before the secret proposal was resolved";

type BindingRequest = {
  companyId: string;
  proposerAgentId: string;
  targetAgentId: string;
  /** The task the request was made on: one its run held then, or else the run's own. */
  issueId: string | null;
  /** The person the run worked for when it made the request; null for a run without one. */
  userId: string | null;
  originRunId: string;
};

/**
 * Every task a run holds now. A run may finish or release the task it was
 * started for and check out another one, or hold both. It holds its own task
 * from the start, so another one was checked out later and comes first. The
 * order never depends on how the database returns the rows.
 */
export async function tasksHeldByRun(db: Db, companyId: string, runId: string) {
  const rows = await db.select({ id: issues.id }).from(issues)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)))
    .where(and(eq(issues.companyId, companyId), or(eq(issues.executionRunId, runId), eq(issues.checkoutRunId, runId))))
    .orderBy(
      sql`coalesce(${issues.id}::text = lower(${boundRunIssueIdSql()}), false)`,
      sql`${issues.startedAt} desc nulls last`,
      issues.id,
    );
  return rows.map((row) => row.id);
}

/**
 * Called inside the binding transaction, both for a new request and after a
 * wait. A finished run is normal after a wait, and so is a run that works for
 * somebody else by then. The task and the person saved with the request
 * identify whose authority we need; today's policy, not the old decision,
 * determines whether the request can proceed.
 */
export async function bindingAuthority(tx: Db, request: BindingRequest, waiting: boolean) {
  const { companyId, proposerAgentId, targetAgentId, issueId, userId, originRunId } = request;
  const [run] = await tx.select({ issueId: boundRunIssueIdSql() }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, proposerAgentId), eq(heartbeatRuns.id, originRunId),
  )).for("share");
  const notItsOwn = "The binding no longer belongs to its proposing run and task";
  if (!run) throw forbidden(notItsOwn);

  // A card updates its task. Serialize that write with closure, even if the
  // company has switched to approval or the run has released checkout.
  const taskIds = issueId ? [issueId] : [];
  let ownTaskGone = false;
  if (issueId) {
    const [issue] = await tx.select({ status: issues.status, projectId: issues.projectId })
      .from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).for("update");
    if (!issue || issue.status === "done" || issue.status === "cancelled") return "closed";
    if (!waiting) {
      // Read again under the task's lock: a release or another run's checkout may have come first.
      const held = await tasksHeldByRun(tx, companyId, originRunId);
      if (!held.includes(issueId) && run.issueId?.toLowerCase() !== issueId.toLowerCase()) throw forbidden(notItsOwn);
      taskIds.push(...held.filter((id) => id !== issueId));
    }
    if (run.issueId && run.issueId.toLowerCase() !== issueId.toLowerCase()) {
      // A deleted task takes its trust setting with it. What the run was
      // allowed can no longer be read, so a person decides.
      const [ownTask] = await tx.select({ id: issues.id }).from(issues)
        .where(and(eq(issues.companyId, companyId), sql`${issues.id}::text = lower(${run.issueId})`));
      ownTaskGone = !ownTask;
    }
    if (issue.projectId) {
      const [project] = await tx.select({ id: projects.id }).from(projects)
        .where(and(eq(projects.companyId, companyId), eq(projects.id, issue.projectId))).for("share");
      if (!project) throw forbidden("The binding task's project is unavailable");
    }
  }

  const [company] = await tx.select({ mode: companies.agentSecretBindingPolicy, status: companies.status })
    .from(companies).where(eq(companies.id, companyId)).for("share");
  if (!company || company.status !== "active") throw forbidden("The binding requires an active company");
  if (!waiting && company.mode !== "automatic") return "approval";

  // Same lock order as a person's approval: company agents before any
  // binding rows. Keep these locks through the primary-agent and version
  // checks, the conversation check and the configuration write.
  const rows = await tx.select({
    id: agents.id, companyId: agents.companyId, reportsTo: agents.reportsTo, status: agents.status,
    permissions: agents.permissions, lifecycleHolds: agents.lifecycleHolds,
  }).from(agents).where(eq(agents.companyId, companyId)).orderBy(agents.id).for("update");
  const byId = new Map(rows.map((row) => [row.id, row]));
  const seen = new Set<string>();
  let agent = byId.get(targetAgentId);
  while (agent && !seen.has(agent.id)) {
    if (!isAgentStatusInvokable(agent.status) || agent.lifecycleHolds?.includes("setup")) {
      throw forbidden("The proposing agent, target and intervening managers must be active");
    }
    if (agent.id === proposerAgentId) break;
    if (resolveCoreTrustPreset({ companyId, agent }).kind !== "standard") {
      throw forbidden("The binding target and intervening managers must have standard trust");
    }
    seen.add(agent.id);
    agent = agent.reportsTo ? byId.get(agent.reportsTo) : undefined;
  }
  if (agent?.id !== proposerAgentId) throw forbidden("The target is no longer the proposer or one of its reports");

  // Membership can change while a run is idle. Read and lock it directly;
  // neither a request memo nor a previously authorized role is sufficient.
  if (userId) {
    const [member] = await tx.select({ role: companyMemberships.membershipRole }).from(companyMemberships)
      .innerJoin(authUsers, eq(authUsers.id, companyMemberships.principalId))
      .where(and(
        eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, userId), eq(companyMemberships.status, "active"),
      )).for("share");
    if (!member || member.role === "viewer") throw forbidden("The responsible person must be an active non-viewer member");
  }
  // Each task the run holds has to allow the request, not only the one it is made on.
  for (const taskId of taskIds.length > 0 ? taskIds : [null]) {
    const decision = await authorizationService(tx).decide({
      actor: {
        type: "agent", companyId, agentId: proposerAgentId, runId: originRunId,
        onBehalfOfUserId: userId, source: "agent_jwt", keyScope: { kind: "standard" },
      },
      action: "secrets:propose",
      resource: taskId ? { type: "issue", companyId, issueId: taskId } : { type: "company", companyId },
    });
    if (!decision.allowed) throw forbidden(decision.explanation);
  }
  return company.mode === "automatic" && !ownTaskGone ? "automatic" : "approval";
}
