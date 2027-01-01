import type { Db } from "@paperclipai/db";
import type { issueService } from "../issues.js";
import { listUnresolvedBlockerSummaries } from "../waiting-answer-on-blocked-task.fork.js";

export async function withCurrentDependencyBlockers(
  db: Db,
  issuesSvc: Pick<ReturnType<typeof issueService>, "listDependencyReadiness">,
  input: { companyId: string; issueId: string | null; context: Record<string, unknown> },
): Promise<Record<string, unknown>> {
  if (!input.issueId || input.context.dependencyBlockedInteraction !== true) return input.context;
  const readiness = (await issuesSvc.listDependencyReadiness(input.companyId, [input.issueId])).get(input.issueId);
  const {
    dependencyBlockedInteraction: _blocked,
    unresolvedBlockerIssueIds: _ids,
    unresolvedBlockerCount: _count,
    unresolvedBlockerSummaries: _summaries,
    ...rest
  } = input.context;
  // An unmet record requirement holds a task and names no blocker, so ask whether it is ready, not whether ids remain.
  if (!readiness || readiness.isDependencyReady) return rest;
  // A notice about a stalled blocker names only blockers that its run was saved with.
  const unresolvedBlockerIssueIds = input.context.blockerStall
    ? readiness.unresolvedBlockerIssueIds.filter((id) => Array.isArray(_ids) && _ids.includes(id))
    : readiness.unresolvedBlockerIssueIds;
  return {
    ...rest,
    dependencyBlockedInteraction: true,
    unresolvedBlockerIssueIds,
    unresolvedBlockerCount: readiness.unresolvedBlockerCount,
    unresolvedBlockerSummaries: await listUnresolvedBlockerSummaries(
      db, input.companyId, input.issueId, unresolvedBlockerIssueIds),
  };
}
