import { environmentLeases as leases, sandboxPrograms as programs, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { programLimits } from "./sandbox-program.fork.js";

export function noProgramHold() {
  if (!programLimits()) return undefined;
  return sql`not exists (select 1 from sandbox_programs p where p.company_id = ${leases.companyId}
    and p.issue_id = ${leases.issueId} and p.environment_id = ${leases.environmentId}
    and p.workspace_id = ${leases.executionWorkspaceId} and p.provider = ${leases.provider}
    and p.provider_lease_id = ${leases.providerLeaseId} and p.plugin_id = ${leases.metadata}->>'pluginId'
    and p.agent_id::text = ${leases.metadata}->>'agentId' and p.outcome is distinct from 'cancelled'
    and p.deadline + interval '10 minutes' > now())`;
}

export async function nextProgramAt(db: Db) {
  if (!programLimits()) return null;
  const [row] = await db.select({ at: sql<string | null>`extract(epoch from min(${programs.checkAt})) * 1000` }).from(programs);
  return row?.at == null ? null : Number(row.at);
}

/** Fence publication and a claimed monitor immediately, including a pause
 * followed by resume before the cleanup worker has had a chance to run. */
export async function cancelPrograms(tx: Db, companyId: string, scope: {
  issueId?: string; issueIds?: string[]; agentId?: string; environmentId?: string; projectId?: string; runId?: string;
} = {}) {
  if (!programLimits()) return 0;
  const scopeCondition = and(eq(programs.companyId, companyId), scope.issueId ? eq(programs.issueId, scope.issueId) : undefined,
      scope.issueIds ? inArray(programs.issueId, scope.issueIds) : undefined,
      scope.agentId ? eq(programs.agentId, scope.agentId) : undefined,
      scope.environmentId ? eq(programs.environmentId, scope.environmentId) : undefined,
      // A message may have handed this box to a newer turn. Its Stop also
      // covers the earlier turn's programs, but not an unrelated old run.
      scope.runId ? sql`(${programs.runId} = ${scope.runId} or exists (
        select 1 from environment_leases l where l.company_id = ${programs.companyId} and l.issue_id = ${programs.issueId}
          and l.heartbeat_run_id = ${scope.runId} and l.status in ('active','retained')
          and l.environment_id = ${programs.environmentId} and l.execution_workspace_id = ${programs.workspaceId}
          and l.provider = ${programs.provider} and l.provider_lease_id = ${programs.providerLeaseId}))` : undefined,
      scope.projectId ? sql`exists (select 1 from issues i where i.id = ${programs.issueId} and i.project_id = ${scope.projectId})` : undefined);
  const [held] = await tx.select({ id: programs.id }).from(programs).where(scopeCondition).limit(1);
  if (!held) return 0;
  await notifyEnvironmentCleanup(tx);
  const rows = await tx.update(programs).set({ outcome: "cancelled", claim: null, checkAt: new Date() })
    .where(scopeCondition).returning({ id: programs.id });
  return rows.length;
}

// If Stop caught a still-active turn, the release is the first safe instant
// for stop-only cleanup. The caller already signalled the cleanup queue.
export async function releasedProgramLease(tx: Db, lease: typeof leases.$inferSelect) {
  if (!programLimits() || lease.status !== "retained" || !lease.issueId || !lease.providerLeaseId) return;
  await tx.update(programs).set({ checkAt: new Date() }).where(and(eq(programs.companyId, lease.companyId),
    eq(programs.issueId, lease.issueId), eq(programs.providerLeaseId, lease.providerLeaseId), eq(programs.outcome, "cancelled")));
}

// Environments are instance-wide; a single archive affects every company
// with a program on this exact environment, not other environments.
export async function cancelEnvironmentPrograms(tx: Db, environmentId: string) {
  if (!programLimits()) return;
  const owners = await tx.selectDistinct({ companyId: programs.companyId }).from(programs).where(eq(programs.environmentId, environmentId));
  for (const owner of owners) await cancelPrograms(tx, owner.companyId, { environmentId });
}
