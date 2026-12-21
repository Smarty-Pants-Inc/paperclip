import { and, eq } from "drizzle-orm";
import { agents, heartbeatRuns, issues, projects, type Db } from "@paperclipai/db";
import type { IssueChanges } from "@paperclipai/shared";
import { logActivityAfterCommit } from "./activity-log.js";
import { issueService } from "./issues.js";
import { canActorReadIssuePrivacy, type IssuePrivacyRow } from "./authorization.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

type ChildStopIssue = Pick<
  typeof issues.$inferSelect,
  | "id"
  | "companyId"
  | "parentId"
  | "status"
  | "statusVersion"
  | "identifier"
  | "projectId"
  | "executionPolicy"
  | "assigneeAgentId"
  | "checkoutRunId"
  | "executionRunId"
> & IssuePrivacyRow & { changes?: IssueChanges };

/**
 * Non-standard (contained/low-trust) assignees do not report directly to their
 * parent, so a stop must be relayed by the server. Mirrors the issue route's
 * child->parent reporting predicate.
 */
async function directParentReportDisabledForIssue(db: Db, issue: ChildStopIssue): Promise<boolean> {
  const agent = issue.assigneeAgentId
    ? await db
        .select()
        .from(agents)
        .where(and(eq(agents.companyId, issue.companyId), eq(agents.id, issue.assigneeAgentId)))
        .limit(1)
        .then((rows) => rows[0] ?? null)
    : null;

  if (agent?.companyId === issue.companyId) {
    // The stop itself clears both locks. Use the locked transition's prior
    // writer to preserve any run-only restriction for the same assignee.
    const prior = issue.changes?.checkoutRunId?.from ?? issue.changes?.executionRunId?.from;
    const runId = issue.checkoutRunId ?? issue.executionRunId ?? (typeof prior === "string" ? prior : null);
    const run = runId
      ? await db
          .select({
            companyId: heartbeatRuns.companyId,
            agentId: heartbeatRuns.agentId,
            contextSnapshot: heartbeatRuns.contextSnapshot,
          })
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.id, runId),
              eq(heartbeatRuns.companyId, issue.companyId),
            ),
          )
          .then((rows) => rows[0] ?? null)
      : null;
    const runContext =
      run?.agentId === agent.id &&
      run.contextSnapshot &&
      typeof run.contextSnapshot === "object"
        ? (run.contextSnapshot as Record<string, unknown>)
        : null;
    const runExecutionPolicy =
      runContext?.executionPolicy &&
      typeof runContext.executionPolicy === "object"
        ? (runContext.executionPolicy as Record<string, unknown>)
        : null;
    const project = issue.projectId
      ? await db
          .select()
          .from(projects)
          .where(and(eq(projects.companyId, issue.companyId), eq(projects.id, issue.projectId)))
          .limit(1)
          .then((rows) => rows[0] ?? null)
      : null;
    return (
      resolveCoreTrustPreset({
        companyId: issue.companyId,
        agent,
        project: project?.companyId === issue.companyId ? project : null,
        issue: {
          companyId: issue.companyId,
          executionPolicy: issue.executionPolicy,
        },
        run: runExecutionPolicy
          ? { companyId: issue.companyId, executionPolicy: runExecutionPolicy }
          : null,
      }).kind !== "standard"
    );
  }

  const project = issue.projectId
    ? await db
        .select()
        .from(projects)
        .where(and(eq(projects.companyId, issue.companyId), eq(projects.id, issue.projectId)))
        .limit(1)
        .then((rows) => rows[0] ?? null)
    : null;
  return (
    resolveCoreTrustPreset({
      companyId: issue.companyId,
      project: project?.companyId === issue.companyId ? project : null,
      issue: {
        companyId: issue.companyId,
        executionPolicy: issue.executionPolicy,
      },
    }).kind !== "standard"
  );
}

/**
 * The one writer for a child's stop relay to its parent. It runs inside the
 * transaction that wrote the child's blocked/cancelled status, so the parent
 * comment, activity and durable parent-assignee wake commit (or roll back) with
 * that status write. The wake key includes the recipient: a completed notice
 * for a former parent cannot suppress the new parent's wake. No child text is copied into the parent comment
 * or wake: the child may be a low-trust worker.
 */
export async function relayChildStop(tx: Db, child: ChildStopIssue) {
  if (
    !child.parentId ||
    (child.status !== "blocked" && child.status !== "cancelled")
  ) {
    return null;
  }
  if (!(await directParentReportDisabledForIssue(tx, child))) return null;

  // Native and recovery writers do not run PATCH's dependency loop. If this
  // parent is also waiting on the edge, only send the existence-only notice.
  const { lockStopDependents, relayDependentStops } = await import("./recovery/continuation-refusal-relay.js");
  const dependent = await lockStopDependents(tx, child, child.parentId);
  if (dependent.length) {
    if (child.changes?.status) await relayDependentStops(tx, child, dependent);
    return null;
  }
  // A stored link is visible to every parent reader, not just its current
  // assignee. Only identify children readable without a personal grant.
  if (!await canActorReadIssuePrivacy(tx, { type: "none" }, child)) {
    const parents = await tx.select().from(issues).where(and(
      eq(issues.companyId, child.companyId), eq(issues.id, child.parentId),
    )).for("update", { noWait: true });
    return relayDependentStops(tx, child, parents, undefined, "child");
  }
  const relay = await issueService(tx).addStopRelayCommentIfNeeded(child, tx);
  if (!relay) return null;
  const { parent, comment, relayKey } = relay;
  await logActivityAfterCommit(tx, {
    companyId: child.companyId,
    actorType: "system",
    actorId: "issue_stop_relay",
    action: "issue.comment_added",
    entityType: "issue",
    entityId: parent.id,
    issueId: parent.id,
    details: {
      commentId: comment.id,
      source: "child_stop_relay",
      childIssueId: child.id,
      childIdentifier: child.identifier,
      childStatus: child.status,
    },
  });
  if (
    parent.assigneeAgentId &&
    parent.status !== "done" &&
    parent.status !== "cancelled"
  ) {
    const { enqueueWake } = await import("./native-runtime/status-decision-committer.js");
    await enqueueWake({
      tx,
      companyId: child.companyId,
      issueId: parent.id,
      agentId: parent.assigneeAgentId,
      reason: "issue_commented",
      idempotencyKey: `${relayKey}:parent:${parent.id}`,
      requestedByActorId: "issue_stop_relay",
      payload: {
        commentId: comment.id,
        mutation: "comment",
      },
      contextSnapshot: {
        commentId: comment.id,
        wakeCommentId: comment.id,
        source: "issue.stop_relay",
        stopRelay: true,
        childIssueId: child.id,
        childStatus: child.status,
      },
    });
  }
  return relay;
}
