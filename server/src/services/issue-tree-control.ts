import { notifyStrandedAgentStatus } from "./live-run-recovery-notifications.js";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { promoteDeferredWorkIntents } from "./work-intent-outbox.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { notifyIssueRecovery } from "./issue-recovery-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyNativeStatusReassessment } from "./native-status-reassessment-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "./unsafe-workspace-export-notifications.js";
import { notifyChatResponseAvailability } from "./chat-response-availability.js";
import { notifyChatInboundWakeNotices } from "./chat-inbound-wake-notice-notifications.js";
import { and, asc, eq, inArray, isNull, notInArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  heartbeatRuns,
  issueComments,
  issueTreeHoldMembers,
  issueTreeHolds,
  issues,
} from "@paperclipai/db";
import {
  ISSUE_STATUSES,
  type IssueStatus,
  type IssueTreeControlMode,
  type IssueTreeControlPreview,
  type IssueTreeHold,
  type IssueTreeHoldMember,
  type IssueTreeHoldReleasePolicy,
  type IssueTreePreviewAgent,
  type IssueTreePreviewIssue,
  type IssueTreePreviewRun,
  type IssueTreePreviewWarning,
} from "@paperclipai/shared";
import { conflict, notFound, unprocessable } from "../errors.js";
import type { IssuePostCommitAction } from "./issues.js";
import { notifyTerminalWorkspaceWork } from "./terminal-workspace-work.js";
import { readRunCancellation } from "./run-cancellation.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { EXTERNAL_CHAT_MESSAGE_WAKE_REASON } from "./queued-comment-delivery.js";

type IssueRow = typeof issues.$inferSelect;
type HoldRow = typeof issueTreeHolds.$inferSelect;
type HoldMemberRow = typeof issueTreeHoldMembers.$inferSelect;
export type ActiveIssueTreePauseHoldGate = {
  holdId: string;
  rootIssueId: string;
  issueId: string;
  isRoot: boolean;
  mode: "pause";
  reason: string | null;
  releasePolicy: IssueTreeHoldReleasePolicy | null;
};
type ActorInput = {
  actorType: "user" | "agent" | "system";
  actorId: string;
  agentId?: string | null;
  userId?: string | null;
  runId?: string | null;
};
type TreeIssue = IssueRow & { depth: number };
type ActiveRunRow = {
  id: string;
  issueId: string;
  agentId: string;
  status: "queued" | "running";
  startedAt: Date | null;
  createdAt: Date;
};
type ActiveCancelSnapshot = {
  holdIds: string[];
  member: IssueTreeHoldMember | null;
};
type TreeStatusUpdateResult = {
  updatedIssueIds: string[];
  updatedIssues: Array<{
    id: string;
    status: IssueStatus;
    assigneeAgentId: string | null;
  }>;
};
type RestoreTreeStatusResult = TreeStatusUpdateResult & {
  releasedCancelHoldIds: string[];
  restoreHold: IssueTreeHold | null;
};

const TERMINAL_ISSUE_STATUSES = new Set<IssueStatus>(["done", "cancelled"]);
export const ISSUE_TREE_RESUME_EXECUTABLE_STATUSES = ["todo", "in_progress", "in_review"];

/** The error code a dispatch gate records when an active pause hold refuses a run. */
export const ISSUE_PAUSED_ERROR_CODE = "issue_paused";
/** The route's reason for the wakes a pause's start cancels (routes/issue-tree-control.ts). */
const PAUSE_HOLD_WAKE_CANCEL_REASON = "Cancelled because an active subtree pause hold was created";

/**
 * Recorded on a run a dispatch gate refused because a pause hold covered its
 * task, so that hold's release can re-dispatch the refused work once.
 */
export function pauseSuppressionResult(hold: { holdId: string; rootIssueId?: string | null }) {
  return { treeHoldSuppression: { holdId: hold.holdId, rootIssueId: hold.rootIssueId ?? null } };
}

function readPauseSuppressionHoldId(resultJson: Record<string, unknown> | null) {
  const marker = resultJson?.treeHoldSuppression;
  if (!marker || typeof marker !== "object" || Array.isArray(marker)) return null;
  const holdId = (marker as Record<string, unknown>).holdId;
  return typeof holdId === "string" && holdId.length > 0 ? holdId : null;
}
const ACTIVE_RUN_STATUSES = ["queued", "running"] as const;
const DEFAULT_RELEASE_POLICY: IssueTreeHoldReleasePolicy = { strategy: "manual" };
const MAX_PAUSE_HOLD_ANCESTOR_DEPTH = 100;
export const ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS: ReadonlySet<string> = new Set([
  "issue_commented",
  "issue_reopened_via_comment",
  "issue_comment_mentioned",
] as const);
const ISSUE_TREE_CONTROL_INTERACTION_WAKE_SOURCES: Readonly<Record<string, ReadonlySet<string>>> = {
  issue_commented: new Set(["issue.comment"]),
  issue_reopened_via_comment: new Set(["issue.comment.reopen"]),
  issue_comment_mentioned: new Set(["comment.mention"]),
};

type VerifiedInteractionActor = {
  requestedByActorType?: string | null;
  requestedByActorId?: string | null;
};

function readNonEmptyStringFromRecord(record: unknown, key: string) {
  if (!record || typeof record !== "object") return null;
  const value = (record as Record<string, unknown>)[key];
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function readInteractionWakeCommentId(record: unknown) {
  if (!record || typeof record !== "object") return null;
  const value = (record as Record<string, unknown>).wakeCommentIds;
  if (Array.isArray(value)) {
    const latest = value
      .filter((entry): entry is string => typeof entry === "string" && entry.trim().length > 0)
      .at(-1);
    if (latest) return latest.trim();
  }
  return readNonEmptyStringFromRecord(record, "wakeCommentId") ?? readNonEmptyStringFromRecord(record, "commentId");
}

function hasVerifiedInteractionSource(wakeReason: string, contextSnapshot: Record<string, unknown>) {
  const source = readNonEmptyStringFromRecord(contextSnapshot, "source");
  if (!source) return false;
  return ISSUE_TREE_CONTROL_INTERACTION_WAKE_SOURCES[wakeReason]?.has(source) ?? false;
}

function actorMatchesComment(
  actor: VerifiedInteractionActor,
  comment: { authorAgentId: string | null; authorUserId: string | null },
) {
  if (!actor.requestedByActorType) return false;
  if (actor.requestedByActorType === "system") return true;
  if (!actor.requestedByActorId) return false;
  if (actor.requestedByActorType === "agent") return comment.authorAgentId === actor.requestedByActorId;
  if (actor.requestedByActorType === "user") return comment.authorUserId === actor.requestedByActorId;
  return false;
}

async function hasVerifiedInteractionWakeRequest(
  dbOrTx: Pick<Db, "select">,
  input: {
    companyId: string;
    agentId?: string | null;
    runId?: string | null;
    wakeupRequestId?: string | null;
    issueId: string;
    commentId: string;
    comment: { authorAgentId: string | null; authorUserId: string | null };
  },
) {
  if (!input.runId && !input.wakeupRequestId) return false;
  const predicates = [
    eq(agentWakeupRequests.companyId, input.companyId),
    sql`${agentWakeupRequests.payload} ->> 'issueId' = ${input.issueId}`,
    sql`${agentWakeupRequests.payload} ->> 'commentId' = ${input.commentId}`,
  ];
  if (input.agentId) predicates.push(eq(agentWakeupRequests.agentId, input.agentId));
  if (input.runId && input.wakeupRequestId) {
    const requestScope = or(
      eq(agentWakeupRequests.runId, input.runId),
      eq(agentWakeupRequests.id, input.wakeupRequestId),
    );
    if (requestScope) predicates.push(requestScope);
  } else if (input.runId) {
    predicates.push(eq(agentWakeupRequests.runId, input.runId));
  } else if (input.wakeupRequestId) {
    predicates.push(eq(agentWakeupRequests.id, input.wakeupRequestId));
  }

  const requests = await dbOrTx
    .select({
      requestedByActorType: agentWakeupRequests.requestedByActorType,
      requestedByActorId: agentWakeupRequests.requestedByActorId,
    })
    .from(agentWakeupRequests)
    .where(and(...predicates));

  return requests.some((request) => actorMatchesComment(request, input.comment));
}

export async function isVerifiedIssueTreeControlInteractionWake(
  dbOrTx: Pick<Db, "select">,
  input: {
    companyId: string;
    issueId: string;
    agentId?: string | null;
    contextSnapshot: Record<string, unknown> | null | undefined;
    requestedByActorType?: "user" | "agent" | "system" | string | null;
    requestedByActorId?: string | null;
    runId?: string | null;
    wakeupRequestId?: string | null;
  },
) {
  const contextSnapshot = input.contextSnapshot ?? null;
  const wakeReason =
    readNonEmptyStringFromRecord(contextSnapshot, "wakeReason") ??
    readNonEmptyStringFromRecord(contextSnapshot, "reason");
  if (!wakeReason || !ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS.has(wakeReason)) return false;
  if (!contextSnapshot || !hasVerifiedInteractionSource(wakeReason, contextSnapshot)) return false;

  const commentId = readInteractionWakeCommentId(contextSnapshot);
  if (!commentId) return false;

  const comment = await dbOrTx
    .select({
      id: issueComments.id,
      authorAgentId: issueComments.authorAgentId,
      authorUserId: issueComments.authorUserId,
    })
    .from(issueComments)
    .where(
      and(
        eq(issueComments.companyId, input.companyId),
        eq(issueComments.issueId, input.issueId),
        eq(issueComments.id, commentId),
      ),
    )
    .then((rows) => rows[0] ?? null);
  if (!comment) return false;

  const directActor = {
    requestedByActorType: input.requestedByActorType,
    requestedByActorId: input.requestedByActorId,
  };
  if (actorMatchesComment(directActor, comment)) return true;

  return hasVerifiedInteractionWakeRequest(dbOrTx, {
    companyId: input.companyId,
    agentId: input.agentId,
    runId: input.runId,
    wakeupRequestId: input.wakeupRequestId,
    issueId: input.issueId,
    commentId,
    comment,
  });
}

function normalizeReleasePolicy(
  releasePolicy: IssueTreeHoldReleasePolicy | null | undefined,
): IssueTreeHoldReleasePolicy {
  return releasePolicy ?? DEFAULT_RELEASE_POLICY;
}

function coerceIssueStatus(status: string): IssueStatus {
  return ISSUE_STATUSES.includes(status as IssueStatus) ? (status as IssueStatus) : "backlog";
}

function isTerminalIssue(status: string): status is IssueStatus {
  return TERMINAL_ISSUE_STATUSES.has(coerceIssueStatus(status));
}

function toPreviewRun(row: ActiveRunRow): IssueTreePreviewRun {
  return {
    id: row.id,
    issueId: row.issueId,
    agentId: row.agentId,
    status: row.status,
    startedAt: row.startedAt,
    createdAt: row.createdAt,
  };
}

function toHold(row: HoldRow, members?: HoldMemberRow[]): IssueTreeHold {
  return {
    id: row.id,
    companyId: row.companyId,
    rootIssueId: row.rootIssueId,
    mode: row.mode as IssueTreeControlMode,
    status: row.status as IssueTreeHold["status"],
    reason: row.reason,
    releasePolicy: (row.releasePolicy as IssueTreeHoldReleasePolicy | null) ?? null,
    createdByActorType: row.createdByActorType as IssueTreeHold["createdByActorType"],
    createdByAgentId: row.createdByAgentId,
    createdByUserId: row.createdByUserId,
    createdByRunId: row.createdByRunId,
    releasedAt: row.releasedAt,
    releasedByActorType: row.releasedByActorType as IssueTreeHold["releasedByActorType"],
    releasedByAgentId: row.releasedByAgentId,
    releasedByUserId: row.releasedByUserId,
    releasedByRunId: row.releasedByRunId,
    releaseReason: row.releaseReason,
    releaseMetadata: row.releaseMetadata ?? null,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
    ...(members ? { members: members.map(toHoldMember) } : {}),
  };
}

function toHoldMember(row: HoldMemberRow): IssueTreeHoldMember {
  return {
    id: row.id,
    companyId: row.companyId,
    holdId: row.holdId,
    issueId: row.issueId,
    parentIssueId: row.parentIssueId,
    depth: row.depth,
    issueIdentifier: row.issueIdentifier,
    issueTitle: row.issueTitle,
    issueStatus: coerceIssueStatus(row.issueStatus),
    assigneeAgentId: row.assigneeAgentId,
    assigneeUserId: row.assigneeUserId,
    activeRunId: row.activeRunId,
    activeRunStatus: row.activeRunStatus,
    skipped: row.skipped,
    skipReason: row.skipReason,
    createdAt: row.createdAt,
  };
}

function issueSkipReason(input: {
  mode: IssueTreeControlMode;
  issue: TreeIssue;
  activePauseHoldIds: string[];
  activeCancelSnapshot?: ActiveCancelSnapshot | null;
}): string | null {
  const status = coerceIssueStatus(input.issue.status);
  if (input.mode === "restore") {
    if (input.activeCancelSnapshot?.member && status !== "cancelled") {
      return "changed_after_cancel";
    }
    if (status !== "cancelled") return "not_cancelled";
    if (!input.activeCancelSnapshot?.member) return "not_cancelled_by_tree_control";
    const snapshotStatus = coerceIssueStatus(input.activeCancelSnapshot.member.issueStatus);
    return isTerminalIssue(snapshotStatus) ? "terminal_status" : null;
  }
  if (isTerminalIssue(status)) {
    return "terminal_status";
  }
  if (input.mode === "pause" && input.activePauseHoldIds.length > 0) {
    return "already_held";
  }
  if (input.mode === "resume" && input.activePauseHoldIds.length === 0) {
    return "not_held";
  }
  return null;
}

function canWakeOnResume(issue: IssueTreePreviewIssue): boolean {
  return !!issue.assigneeAgentId && ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status);
}

function buildAffectedAgents(
  issuesToPreview: IssueTreePreviewIssue[],
  mode: IssueTreeControlMode,
): IssueTreePreviewAgent[] {
  const byAgentId = new Map<string, IssueTreePreviewAgent>();
  for (const issue of issuesToPreview) {
    if (issue.skipped) continue;
    if (mode === "resume" && !canWakeOnResume(issue)) continue;
    const agentIds = new Set<string>();
    if (issue.assigneeAgentId) agentIds.add(issue.assigneeAgentId);
    if (mode !== "resume" && issue.activeRun) agentIds.add(issue.activeRun.agentId);
    for (const agentId of agentIds) {
      const current = byAgentId.get(agentId) ?? { agentId, issueCount: 0, activeRunCount: 0 };
      current.issueCount += 1;
      if (issue.activeRun?.agentId === agentId) current.activeRunCount += 1;
      byAgentId.set(agentId, current);
    }
  }
  return [...byAgentId.values()].sort((a, b) => a.agentId.localeCompare(b.agentId));
}

function buildWarnings(input: {
  mode: IssueTreeControlMode;
  issuesToPreview: IssueTreePreviewIssue[];
  activeRuns: IssueTreePreviewRun[];
}): IssueTreePreviewWarning[] {
  const affectedIssues = input.issuesToPreview.filter((issue) => !issue.skipped);
  const affectedIssueIds = new Set(affectedIssues.map((issue) => issue.id));
  const affectedRuns = input.activeRuns.filter((run) => affectedIssueIds.has(run.issueId));
  const warnings: IssueTreePreviewWarning[] = [];

  if (affectedIssues.length === 0) {
    warnings.push({
      code: "no_affected_issues",
      message: "No issues in this subtree match the requested control action.",
    });
  }

  const runningRunIssueIds = affectedRuns
    .filter((run) => run.status === "running")
    .map((run) => run.issueId);
  if ((input.mode === "pause" || input.mode === "cancel") && runningRunIssueIds.length > 0) {
    warnings.push({
      code: "running_runs_present",
      message: "Some affected issues have running heartbeat runs.",
      issueIds: [...new Set(runningRunIssueIds)].sort(),
    });
  }

  const queuedRunIssueIds = affectedRuns
    .filter((run) => run.status === "queued")
    .map((run) => run.issueId);
  if ((input.mode === "pause" || input.mode === "cancel") && queuedRunIssueIds.length > 0) {
    warnings.push({
      code: "queued_runs_present",
      message: "Some affected issues have queued heartbeat runs.",
      issueIds: [...new Set(queuedRunIssueIds)].sort(),
    });
  }

  if (input.mode === "resume" && affectedIssues.length === 0) {
    warnings.push({
      code: "no_active_pause_holds",
      message: "No active pause holds were found in this subtree.",
    });
  }

  if (input.mode === "resume") {
    const idleIssueIds = affectedIssues.filter((issue) => !canWakeOnResume(issue)).map((issue) => issue.id);
    if (idleIssueIds.length > 0) {
      warnings.push({
        code: "resume_tasks_remain_idle",
        message: "Blocked, backlog, and unassigned tasks will be unpaused but will not start.",
        issueIds: idleIssueIds.sort(),
      });
    }
  }

  if (input.mode === "restore") {
    const changedIssueIds = input.issuesToPreview
      .filter((issue) => issue.skipReason === "changed_after_cancel")
      .map((issue) => issue.id);
    if (changedIssueIds.length > 0) {
      warnings.push({
        code: "restore_conflicts_present",
        message: "Some issues changed after subtree cancellation and will be skipped.",
        issueIds: changedIssueIds,
      });
    }
  }

  return warnings;
}

function restoreStatusFromCancelSnapshot(status: IssueStatus): IssueStatus | null {
  if (status === "in_progress") return "todo";
  if (isTerminalIssue(status)) return null;
  return status;
}

export function issueTreeControlService(db: Db) {
  async function listTreeIssues(companyId: string, rootIssueId: string): Promise<TreeIssue[]> {
    const root = await db
      .select()
      .from(issues)
      .where(and(eq(issues.id, rootIssueId), eq(issues.companyId, companyId)))
      .then((rows) => rows[0] ?? null);
    if (!root) {
      throw notFound("Root issue not found");
    }

    const result: TreeIssue[] = [{ ...root, depth: 0 }];
    const visited = new Set<string>([root.id]);
    let frontier = [{ id: root.id, depth: 0 }];

    while (frontier.length > 0) {
      const parentIds = frontier.map((item) => item.id);
      const depthByParentId = new Map(frontier.map((item) => [item.id, item.depth]));
      const children = await db
        .select()
        .from(issues)
        .where(and(eq(issues.companyId, companyId), inArray(issues.parentId, parentIds)))
        .orderBy(asc(issues.createdAt), asc(issues.id));

      const nextFrontier: typeof frontier = [];
      for (const child of children) {
        if (visited.has(child.id)) continue;
        const depth = (depthByParentId.get(child.parentId ?? "") ?? 0) + 1;
        visited.add(child.id);
        result.push({ ...child, depth });
        nextFrontier.push({ id: child.id, depth });
      }
      frontier = nextFrontier;
    }

    return result;
  }

  async function activeRunsForTree(companyId: string, treeIssues: TreeIssue[]) {
    const issueIds = treeIssues.map((issue) => issue.id);
    if (issueIds.length === 0) return [];
    const runIds = treeIssues
      .map((issue) => issue.executionRunId)
      .filter((id): id is string => typeof id === "string" && id.length > 0);
    const uniqueRunIds = [...new Set(runIds)];
    const issueIdFromContext = sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'issueId'`;
    const issueIdSet = new Set(issueIds);

    const rows = await db
      .select({
        id: heartbeatRuns.id,
        agentId: heartbeatRuns.agentId,
        status: heartbeatRuns.status,
        issueIdFromContext,
        startedAt: heartbeatRuns.startedAt,
        createdAt: heartbeatRuns.createdAt,
      })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, companyId),
          inArray(heartbeatRuns.status, [...ACTIVE_RUN_STATUSES]),
          uniqueRunIds.length > 0
            ? or(inArray(heartbeatRuns.id, uniqueRunIds), inArray(issueIdFromContext, issueIds))
            : inArray(issueIdFromContext, issueIds),
        ),
      );

    const issueIdByExecutionRunId = new Map(
      treeIssues
        .filter((issue) => issue.executionRunId)
        .map((issue) => [issue.executionRunId as string, issue.id]),
    );
    return rows
      .map((run) => {
        if (run.status !== "queued" && run.status !== "running") return null;
        const issueId = run.issueIdFromContext && issueIdSet.has(run.issueIdFromContext)
          ? run.issueIdFromContext
          : issueIdByExecutionRunId.get(run.id) ?? null;
        if (!issueId) return null;
        return {
          id: run.id,
          issueId,
          agentId: run.agentId,
          status: run.status,
          startedAt: run.startedAt,
          createdAt: run.createdAt,
        } satisfies ActiveRunRow;
      })
      .filter((run): run is ActiveRunRow => run !== null)
      .sort((a, b) => a.issueId.localeCompare(b.issueId) || a.createdAt.getTime() - b.createdAt.getTime());
  }

  async function activeHoldsByIssueId(companyId: string, issueIds: string[]) {
    const byIssueId = new Map<string, { all: string[]; pause: string[] }>();
    if (issueIds.length === 0) return byIssueId;
    const rows = await db
      .select({
        issueId: issueTreeHoldMembers.issueId,
        holdId: issueTreeHolds.id,
        mode: issueTreeHolds.mode,
      })
      .from(issueTreeHoldMembers)
      .innerJoin(issueTreeHolds, eq(issueTreeHoldMembers.holdId, issueTreeHolds.id))
      .where(
        and(
          eq(issueTreeHoldMembers.companyId, companyId),
          eq(issueTreeHolds.status, "active"),
          inArray(issueTreeHoldMembers.issueId, issueIds),
        ),
      )
      .orderBy(asc(issueTreeHolds.createdAt), asc(issueTreeHolds.id));

    for (const row of rows) {
      const current = byIssueId.get(row.issueId) ?? { all: [], pause: [] };
      current.all.push(row.holdId);
      if (row.mode === "pause") current.pause.push(row.holdId);
      byIssueId.set(row.issueId, current);
    }
    return byIssueId;
  }

  async function activeCancelSnapshotsByIssueId(companyId: string, rootIssueId: string) {
    const activeCancelHolds = await listHolds(companyId, rootIssueId, {
      status: "active",
      mode: "cancel",
      includeMembers: true,
    });
    const byIssueId = new Map<string, ActiveCancelSnapshot>();
    for (const hold of [...activeCancelHolds].reverse()) {
      for (const member of hold.members ?? []) {
        const current = byIssueId.get(member.issueId) ?? { holdIds: [], member: null };
        if (!current.holdIds.includes(hold.id)) current.holdIds.push(hold.id);
        if (!current.member && !member.skipped) current.member = member;
        byIssueId.set(member.issueId, current);
      }
    }
    return byIssueId;
  }

  async function activePauseHoldsForIssueIds(companyId: string, issueIds: string[]) {
    if (issueIds.length === 0) return [];
    return db
      .select()
      .from(issueTreeHolds)
      .where(
        and(
          eq(issueTreeHolds.companyId, companyId),
          eq(issueTreeHolds.status, "active"),
          eq(issueTreeHolds.mode, "pause"),
          inArray(issueTreeHolds.rootIssueId, issueIds),
        ),
      )
      .orderBy(asc(issueTreeHolds.createdAt), asc(issueTreeHolds.id));
  }

  async function getActivePauseHoldGate(
    companyId: string,
    issueId: string,
  ): Promise<ActiveIssueTreePauseHoldGate | null> {
    const activePauseHolds = await db
      .select({
        id: issueTreeHolds.id,
        rootIssueId: issueTreeHolds.rootIssueId,
        reason: issueTreeHolds.reason,
        releasePolicy: issueTreeHolds.releasePolicy,
      })
      .from(issueTreeHolds)
      .where(
        and(
          eq(issueTreeHolds.companyId, companyId),
          eq(issueTreeHolds.status, "active"),
          eq(issueTreeHolds.mode, "pause"),
        ),
      )
      .orderBy(asc(issueTreeHolds.createdAt), asc(issueTreeHolds.id));
    if (activePauseHolds.length === 0) return null;

    const holdByRootIssueId = new Map(activePauseHolds.map((hold) => [hold.rootIssueId, hold]));
    let currentIssueId: string | null = issueId;
    const visited = new Set<string>();

    while (
      currentIssueId
      && !visited.has(currentIssueId)
      && visited.size < MAX_PAUSE_HOLD_ANCESTOR_DEPTH
    ) {
      visited.add(currentIssueId);
      const hold = holdByRootIssueId.get(currentIssueId);
      if (hold) {
        return {
          holdId: hold.id,
          rootIssueId: hold.rootIssueId,
          issueId,
          isRoot: hold.rootIssueId === issueId,
          mode: "pause",
          reason: hold.reason,
          releasePolicy: (hold.releasePolicy as IssueTreeHoldReleasePolicy | null) ?? null,
        };
      }

      const parent: { parentId: string | null } | null = await db
        .select({ parentId: issues.parentId })
        .from(issues)
        .where(and(eq(issues.id, currentIssueId), eq(issues.companyId, companyId)))
        .then((rows) => rows[0] ?? null);
      currentIssueId = parent?.parentId ?? null;
    }

    return null;
  }

  async function listActivePauseHeldIssueIds(companyId: string, issueIds: string[]): Promise<Set<string>> {
    if (issueIds.length === 0) return new Set();
    const [anyHold] = await db.select({ id: issueTreeHolds.id }).from(issueTreeHolds).where(and(
      eq(issueTreeHolds.companyId, companyId), eq(issueTreeHolds.status, "active"), eq(issueTreeHolds.mode, "pause"))).limit(1);
    if (!anyHold) return new Set();
    const result = await db.execute<{ issueId: string }>(sql`
      with recursive chain(start_id, id, depth, path) as (
        select requested.id, requested.id, 1, array[requested.id]
        from unnest(${sql.param(issueIds)}::uuid[]) as requested(id)
        union all
        select chain.start_id, parent.parent_id, chain.depth + 1, chain.path || parent.parent_id
        from chain
        join issues parent on parent.id = chain.id and parent.company_id = ${companyId}
        where parent.parent_id is not null and chain.depth < ${MAX_PAUSE_HOLD_ANCESTOR_DEPTH}
          and not parent.parent_id = any(chain.path)
      )
      select distinct chain.start_id::text as "issueId" from chain
      where exists (select 1 from issue_tree_holds hold where hold.company_id = ${companyId}
        and hold.status = 'active' and hold.mode = 'pause' and hold.root_issue_id = chain.id)`);
    const rows = Array.isArray(result) ? result : (result as { rows?: Array<{ issueId: string }> }).rows ?? [];
    return new Set(rows.map(row => row.issueId));
  }

  /** The nearest active pause hold on each task or any ancestor (the same hold getActivePauseHoldGate finds), in one query. */
  async function listActivePauseHoldGates(companyId: string, issueIds: string[]): Promise<Map<string, {
    holdId: string; rootIssueId: string; reason: string | null }>> {
    if (issueIds.length === 0) return new Map();
    const [anyHold] = await db.select({ id: issueTreeHolds.id }).from(issueTreeHolds).where(and(
      eq(issueTreeHolds.companyId, companyId), eq(issueTreeHolds.status, "active"), eq(issueTreeHolds.mode, "pause"))).limit(1);
    if (!anyHold) return new Map();
    const result = await db.execute<{ issueId: string; holdId: string; rootIssueId: string; reason: string | null }>(sql`
      with recursive chain(start_id, id, depth, path) as (
        select requested.id, requested.id, 1, array[requested.id]
        from unnest(${sql.param(issueIds)}::uuid[]) as requested(id)
        union all
        select chain.start_id, parent.parent_id, chain.depth + 1, chain.path || parent.parent_id
        from chain
        join issues parent on parent.id = chain.id and parent.company_id = ${companyId}
        where parent.parent_id is not null and chain.depth < ${MAX_PAUSE_HOLD_ANCESTOR_DEPTH}
          and not parent.parent_id = any(chain.path)
      )
      select distinct on (chain.start_id) chain.start_id::text as "issueId", hold.id::text as "holdId",
        hold.root_issue_id::text as "rootIssueId", hold.reason as "reason"
      from chain join issue_tree_holds hold on hold.company_id = ${companyId}
        and hold.status = 'active' and hold.mode = 'pause' and hold.root_issue_id = chain.id
      order by chain.start_id, chain.depth, hold.created_at desc, hold.id desc`);
    const rows = Array.isArray(result) ? result
      : (result as { rows?: Array<{ issueId: string; holdId: string; rootIssueId: string; reason: string | null }> }).rows ?? [];
    return new Map(rows.map(row => [row.issueId, { holdId: row.holdId, rootIssueId: row.rootIssueId, reason: row.reason ?? null }]));
  }

  async function preview(
    companyId: string,
    rootIssueId: string,
    input: {
      mode: IssueTreeControlMode;
      releasePolicy?: IssueTreeHoldReleasePolicy | null;
    },
  ): Promise<IssueTreeControlPreview> {
    const treeIssues = await listTreeIssues(companyId, rootIssueId);
    const issueIds = treeIssues.map((issue) => issue.id);
    const [activeRunRows, holdsByIssueId, activeCancelSnapshots] = await Promise.all([
      activeRunsForTree(companyId, treeIssues),
      activeHoldsByIssueId(companyId, issueIds),
      input.mode === "restore"
        ? activeCancelSnapshotsByIssueId(companyId, rootIssueId)
        : Promise.resolve(new Map<string, ActiveCancelSnapshot>()),
    ]);
    const runsByIssueId = new Map<string, ActiveRunRow>();
    for (const run of activeRunRows) {
      if (!runsByIssueId.has(run.issueId)) runsByIssueId.set(run.issueId, run);
    }
    const countsByStatus: Partial<Record<IssueStatus, number>> = {};

    const issuesToPreview = treeIssues.map((issue) => {
      const status = coerceIssueStatus(issue.status);
      countsByStatus[status] = (countsByStatus[status] ?? 0) + 1;
      const holdState = holdsByIssueId.get(issue.id) ?? { all: [], pause: [] };
      const skipReason = issueSkipReason({
        mode: input.mode,
        issue,
        activePauseHoldIds: holdState.pause,
        activeCancelSnapshot: activeCancelSnapshots.get(issue.id) ?? null,
      });
      const run = runsByIssueId.get(issue.id);
      return {
        id: issue.id,
        identifier: issue.identifier,
        title: issue.title,
        status,
        parentId: issue.parentId,
        depth: issue.depth,
        assigneeAgentId: issue.assigneeAgentId,
        assigneeUserId: issue.assigneeUserId,
        activeRun: run ? toPreviewRun(run) : null,
        activeHoldIds: holdState.all,
        action: input.mode,
        skipped: skipReason !== null,
        skipReason,
      } satisfies IssueTreePreviewIssue;
    });
    const skippedIssues = issuesToPreview.filter((issue) => issue.skipped);
    const activeRuns = activeRunRows
      .map(toPreviewRun)
      .sort((a, b) => a.issueId.localeCompare(b.issueId) || a.id.localeCompare(b.id));
    const affectedAgents = buildAffectedAgents(issuesToPreview, input.mode);

    return {
      companyId,
      rootIssueId,
      mode: input.mode,
      generatedAt: new Date(),
      releasePolicy: normalizeReleasePolicy(input.releasePolicy),
      totals: {
        totalIssues: issuesToPreview.length,
        affectedIssues: issuesToPreview.length - skippedIssues.length,
        skippedIssues: skippedIssues.length,
        activeRuns: activeRuns.filter((run) => run.status === "running").length,
        queuedRuns: activeRuns.filter((run) => run.status === "queued").length,
        affectedAgents: affectedAgents.length,
      },
      countsByStatus,
      issues: issuesToPreview,
      skippedIssues,
      activeRuns,
      affectedAgents,
      warnings: buildWarnings({ mode: input.mode, issuesToPreview, activeRuns }),
    };
  }

  async function createHold(
    companyId: string,
    rootIssueId: string,
    input: {
      mode: IssueTreeControlMode;
      reason?: string | null;
      releasePolicy?: IssueTreeHoldReleasePolicy | null;
      expectedScope?: "leaf";
      actor: ActorInput;
    },
  ): Promise<{
    hold: IssueTreeHold;
    preview: IssueTreeControlPreview;
    resumedPauseHoldIds?: string[];
    /** A pause's start: the person's waiting wakes it cancelled and owes to its release (recordPauseCarry). */
    carriedWakeups?: Array<{ id: string; agentId: string; reason: string | null; payload: Record<string, unknown> | null }>;
  }> {
    if (input.mode === "cancel") {
      const [conversation] = await db.select({ id: issues.id }).from(issues).where(and(
        eq(issues.id, rootIssueId), eq(issues.companyId, companyId), sql`${issues.conversationAgentId} is not null`,
      ));
      if (conversation) throw unprocessable("Stop the active reply instead of cancelling the persistent conversation");
    }
    const holdReleasePolicy = normalizeReleasePolicy(input.releasePolicy);
    const holdPreview = await preview(companyId, rootIssueId, {
      mode: input.mode,
      releasePolicy: holdReleasePolicy,
    });
    if (input.expectedScope === "leaf" && holdPreview.issues.length > 1) {
      throw conflict("The task scope changed. No changes were made.", { code: "tree_hold_scope_changed" });
    }

    if (input.mode === "resume") {
      const issueIds = [...new Set(holdPreview.issues.map((issue) => issue.id))];
      const activePauseHolds = await activePauseHoldsForIssueIds(companyId, issueIds);
      const releaseReason = input.reason ?? "Subtree resume applied.";

      const { hold: resumeHold } = await db.transaction(async (tx) => {
        await notifyIssueRecovery(tx, { companyId, everyTask: true });
        await notifyDeferredExecutionEligibility(tx, { companyId });
        const [createdHold] = await tx
          .insert(issueTreeHolds)
          .values({
            companyId,
            rootIssueId,
            mode: input.mode,
            status: "active",
            reason: input.reason ?? null,
            releasePolicy: holdReleasePolicy as unknown as Record<string, unknown>,
            createdByActorType: input.actor.actorType,
            createdByAgentId: input.actor.agentId ?? null,
            createdByUserId: input.actor.userId ?? (input.actor.actorType === "user" ? input.actor.actorId : null),
            createdByRunId: input.actor.runId ?? null,
          })
          .returning();

        const memberRows = holdPreview.issues.map((issue) => ({
          companyId,
          holdId: createdHold.id,
          issueId: issue.id,
          parentIssueId: issue.parentId,
          depth: issue.depth,
          issueIdentifier: issue.identifier,
          issueTitle: issue.title,
          issueStatus: issue.status,
          assigneeAgentId: issue.assigneeAgentId,
          assigneeUserId: issue.assigneeUserId,
          activeRunId: issue.activeRun?.id ?? null,
          activeRunStatus: issue.activeRun?.status ?? null,
          skipped: issue.skipped,
          skipReason: issue.skipReason,
        }));

        const createdMembers = memberRows.length > 0
          ? await tx
            .insert(issueTreeHoldMembers)
            .values(memberRows)
            .returning()
          : [];

        return { hold: toHold(createdHold, createdMembers) };
      });

      const resumedPauseHoldIds = activePauseHolds.map((hold) => hold.id);
      if (resumedPauseHoldIds.length > 0) {
        await Promise.all(
          activePauseHolds.map((pauseHold) =>
            releaseHold(companyId, pauseHold.rootIssueId, pauseHold.id, {
              reason: releaseReason,
              metadata: {
                resumedByResumeHoldId: resumeHold.id,
                resumeHoldMode: "tree_resume",
                resumedPauseHoldId: pauseHold.id,
              },
              actor: input.actor,
            }),
          ),
        );
      }

      const releasedResumeHold = await releaseHold(companyId, rootIssueId, resumeHold.id, {
        reason: releaseReason,
        metadata: {
          resumedPauseHoldIds,
          resumeMode: "subtree",
          ...(input.releasePolicy ? { releasePolicy: holdReleasePolicy } : {}),
        },
        actor: input.actor,
      });

      return {
        hold: releasedResumeHold,
        preview: holdPreview,
        resumedPauseHoldIds,
      };
    }

    const { hold, members, carriedWakeups } = await db.transaction(async (tx) => {
      await notifyIssueRecovery(tx, { companyId, everyTask: true });
      await notifyDeferredExecutionEligibility(tx, { companyId });
      const [createdHold] = await tx
        .insert(issueTreeHolds)
        .values({
          companyId,
          rootIssueId,
          mode: input.mode,
          status: "active",
          reason: input.reason ?? null,
          releasePolicy: holdReleasePolicy as unknown as Record<string, unknown>,
          createdByActorType: input.actor.actorType,
          createdByAgentId: input.actor.agentId ?? null,
          createdByUserId: input.actor.userId ?? (input.actor.actorType === "user" ? input.actor.actorId : null),
          createdByRunId: input.actor.runId ?? null,
        })
        .returning();

      const memberRows = holdPreview.issues.map((issue) => ({
        companyId,
        holdId: createdHold.id,
        issueId: issue.id,
        parentIssueId: issue.parentId,
        depth: issue.depth,
        issueIdentifier: issue.identifier,
        issueTitle: issue.title,
        issueStatus: issue.status,
        assigneeAgentId: issue.assigneeAgentId,
        assigneeUserId: issue.assigneeUserId,
        activeRunId: issue.activeRun?.id ?? null,
        activeRunStatus: issue.activeRun?.status ?? null,
        skipped: issue.skipped,
        skipReason: issue.skipReason,
      }));

      const createdMembers = memberRows.length > 0
        ? await tx.insert(issueTreeHoldMembers).values(memberRows).returning()
        : [];
      const carried = input.mode === "pause"
        ? await recordPauseCarry(tx, companyId, createdHold.id, createdMembers, PAUSE_HOLD_WAKE_CANCEL_REASON) : [];
      // The carry is written on the member rows after they are returned; read them again so the hold shows it.
      const members = input.mode === "pause"
        ? await tx.select().from(issueTreeHoldMembers).where(eq(issueTreeHoldMembers.holdId, createdHold.id))
        : createdMembers;

      return { hold: createdHold, members, carriedWakeups: carried };
    });

    return {
      hold: toHold(hold, members),
      preview: holdPreview,
      ...(carriedWakeups.length ? { carriedWakeups } : {}),
    };
  }

  async function cancelIssueStatusesForHold(
    companyId: string,
    rootIssueId: string,
    holdId: string,
  ): Promise<TreeStatusUpdateResult> {
    const hold = await getHold(companyId, holdId);
    if (!hold) throw notFound("Issue tree hold not found");
    if (hold.rootIssueId !== rootIssueId) {
      throw unprocessable("Issue tree hold does not belong to the requested root issue");
    }
    if (hold.mode !== "cancel") {
      throw unprocessable("Issue tree hold is not a cancel operation");
    }

    const issueIds = [...new Set((hold.members ?? [])
      .filter((member) => !member.skipped)
      .map((member) => member.issueId))];
    if (issueIds.length === 0) return { updatedIssueIds: [], updatedIssues: [] };

    const now = new Date();
    const postCommitIssueActions: IssuePostCommitAction[] = [];
    const { executeIssuePostCommitActions, issueService } = await import("./issues.js");
    const svc = issueService(db);
    const updated = await db.transaction(async (tx) => {
      const eligibleIssues = await tx
        .select({ id: issues.id })
        .from(issues)
        .where(
          and(
            eq(issues.companyId, companyId),
            inArray(issues.id, issueIds),
            notInArray(issues.status, ["done", "cancelled"]),
          ),
        );

      const rows = [];
      for (const issue of eligibleIssues) {
        const updatedIssue = await svc.update(
          issue.id,
          {
            status: "cancelled",
            cancelledAt: now,
            actorAgentId: hold.createdByAgentId,
            actorUserId: hold.createdByUserId,
          },
          tx,
          undefined,
          postCommitIssueActions,
        );
        if (updatedIssue) rows.push(updatedIssue);
      }
      return rows;
    });
    await executeIssuePostCommitActions(db, postCommitIssueActions);

    return {
      updatedIssueIds: updated.map((issue) => issue.id),
      updatedIssues: updated.map((issue) => ({
        id: issue.id,
        status: coerceIssueStatus(issue.status),
        assigneeAgentId: issue.assigneeAgentId,
      })),
    };
  }

  async function restoreIssueStatusesForHold(
    companyId: string,
    rootIssueId: string,
    restoreHoldId: string,
    input: {
      reason?: string | null;
      actor: ActorInput;
    },
  ): Promise<RestoreTreeStatusResult> {
    const restoreHold = await getHold(companyId, restoreHoldId);
    if (!restoreHold) throw notFound("Issue tree hold not found");
    if (restoreHold.rootIssueId !== rootIssueId) {
      throw unprocessable("Issue tree hold does not belong to the requested root issue");
    }
    if (restoreHold.mode !== "restore") {
      throw unprocessable("Issue tree hold is not a restore operation");
    }

    const activeCancelHolds = await listHolds(companyId, rootIssueId, {
      status: "active",
      mode: "cancel",
      includeMembers: true,
    });
    const cancelSnapshotByIssueId = new Map<string, IssueTreeHoldMember>();
    for (const hold of [...activeCancelHolds].reverse()) {
      for (const member of hold.members ?? []) {
        if (!member.skipped && !cancelSnapshotByIssueId.has(member.issueId)) {
          cancelSnapshotByIssueId.set(member.issueId, member);
        }
      }
    }

    const restoreIssueIds = [...new Set((restoreHold.members ?? [])
      .filter((member) => !member.skipped)
      .map((member) => member.issueId))];
    const restoreStatusByIssueId = new Map<string, IssueStatus>();
    for (const issueId of restoreIssueIds) {
      const snapshot = cancelSnapshotByIssueId.get(issueId);
      if (!snapshot) continue;
      const restoredStatus = restoreStatusFromCancelSnapshot(coerceIssueStatus(snapshot.issueStatus));
      if (restoredStatus) restoreStatusByIssueId.set(issueId, restoredStatus);
    }

    const issueIdsByStatus = new Map<IssueStatus, string[]>();
    for (const [issueId, status] of restoreStatusByIssueId) {
      const current = issueIdsByStatus.get(status) ?? [];
      current.push(issueId);
      issueIdsByStatus.set(status, current);
    }

    const now = new Date();
    const releasedCancelHoldIds = activeCancelHolds.map((hold) => hold.id);
    const updatedIssues = await db.transaction(async (tx) => {
      await notifyDeferredExecutionEligibility(tx, { companyId });
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
      const restored: TreeStatusUpdateResult["updatedIssues"] = [];
      for (const [status, issueIdsForStatus] of issueIdsByStatus) {
        if (issueIdsForStatus.length === 0) continue;
        for (const issueId of issueIdsForStatus) {
          await notifyRoutineExecutionStatus(tx, issueId, companyId);
          await notifyNativeStatusReassessment(tx, { companyId, issueId });
          await notifyTerminalWorkspaceWork(tx, `issue:${issueId}`);
          await notifyChatResponseAvailability(tx, { companyId, issueId });
          if (status === "blocked" || status === "in_review") await notifyUnsafeWorkspaceExportRecovery(tx, { companyId, issueId });
        }
        await notifyStatusCardIssueChange(tx, companyId);
        const rows = await tx
          .update(issues)
          .set({
            status,
            cancelledAt: null,
            completedAt: null,
            checkoutRunId: null,
            executionRunId: null,
            executionAgentNameKey: null,
            executionLockedAt: null,
            updatedAt: now,
          })
          .where(
            and(
              eq(issues.companyId, companyId),
              inArray(issues.id, issueIdsForStatus),
              eq(issues.status, "cancelled"),
            ),
          )
          .returning({
            id: issues.id,
            status: issues.status,
            assigneeAgentId: issues.assigneeAgentId,
          });
        restored.push(...rows.map((issue) => ({
          id: issue.id,
          status: coerceIssueStatus(issue.status),
          assigneeAgentId: issue.assigneeAgentId,
        })));
      }

      if (releasedCancelHoldIds.length > 0) {
        await tx
          .update(issueTreeHolds)
          .set({
            status: "released",
            releasedAt: now,
            releasedByActorType: input.actor.actorType,
            releasedByAgentId: input.actor.agentId ?? null,
            releasedByUserId: input.actor.userId ?? (input.actor.actorType === "user" ? input.actor.actorId : null),
            releasedByRunId: input.actor.runId ?? null,
            releaseReason: input.reason ?? "Restored by subtree restore operation",
            releaseMetadata: {
              restoreHoldId,
              restoredIssueIds: restored.map((issue) => issue.id),
            },
            updatedAt: now,
          })
          .where(and(eq(issueTreeHolds.companyId, companyId), inArray(issueTreeHolds.id, releasedCancelHoldIds)));
      }

      await tx
        .update(issueTreeHolds)
        .set({
          status: "released",
          releasedAt: now,
          releasedByActorType: input.actor.actorType,
          releasedByAgentId: input.actor.agentId ?? null,
          releasedByUserId: input.actor.userId ?? (input.actor.actorType === "user" ? input.actor.actorId : null),
          releasedByRunId: input.actor.runId ?? null,
          releaseReason: input.reason ?? "Restore operation applied",
          releaseMetadata: {
            restoredIssueIds: restored.map((issue) => issue.id),
            releasedCancelHoldIds,
          },
          updatedAt: now,
        })
        .where(and(eq(issueTreeHolds.companyId, companyId), eq(issueTreeHolds.id, restoreHoldId)));

      return restored;
    });

    return {
      updatedIssueIds: updatedIssues.map((issue) => issue.id),
      updatedIssues,
      releasedCancelHoldIds,
      restoreHold: await getHold(companyId, restoreHoldId),
    };
  }

  async function getHold(companyId: string, holdId: string) {
    const hold = await db
      .select()
      .from(issueTreeHolds)
      .where(and(eq(issueTreeHolds.id, holdId), eq(issueTreeHolds.companyId, companyId)))
      .then((rows) => rows[0] ?? null);
    if (!hold) return null;
    const members = await db
      .select()
      .from(issueTreeHoldMembers)
      .where(and(eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.holdId, holdId)))
      .orderBy(asc(issueTreeHoldMembers.depth), asc(issueTreeHoldMembers.createdAt), asc(issueTreeHoldMembers.issueId));
    return toHold(hold, members);
  }

  async function listHolds(
    companyId: string,
    rootIssueId: string,
    input?: {
      status?: IssueTreeHold["status"];
      mode?: IssueTreeControlMode;
      includeMembers?: boolean;
    },
  ) {
    const whereClauses = [
      eq(issueTreeHolds.companyId, companyId),
      eq(issueTreeHolds.rootIssueId, rootIssueId),
    ];
    if (input?.status) whereClauses.push(eq(issueTreeHolds.status, input.status));
    if (input?.mode) whereClauses.push(eq(issueTreeHolds.mode, input.mode));

    const holds = await db
      .select()
      .from(issueTreeHolds)
      .where(and(...whereClauses))
      .orderBy(asc(issueTreeHolds.createdAt), asc(issueTreeHolds.id));
    if (!input?.includeMembers || holds.length === 0) {
      return holds.map((hold) => toHold(hold));
    }

    const holdIds = holds.map((hold) => hold.id);
    const members = await db
      .select()
      .from(issueTreeHoldMembers)
      .where(
        and(
          eq(issueTreeHoldMembers.companyId, companyId),
          inArray(issueTreeHoldMembers.holdId, holdIds),
        ),
      )
      .orderBy(asc(issueTreeHoldMembers.depth), asc(issueTreeHoldMembers.createdAt), asc(issueTreeHoldMembers.issueId));

    const membersByHoldId = new Map<string, HoldMemberRow[]>();
    for (const member of members) {
      const existing = membersByHoldId.get(member.holdId) ?? [];
      existing.push(member);
      membersByHoldId.set(member.holdId, existing);
    }

    return holds.map((hold) => toHold(hold, membersByHoldId.get(hold.id) ?? []));
  }

  async function releaseHold(
    companyId: string,
    rootIssueId: string,
    holdId: string,
    input: {
      reason?: string | null;
      releasePolicy?: IssueTreeHoldReleasePolicy | null;
      metadata?: Record<string, unknown> | null;
      actor: ActorInput;
    },
  ) {
    const existing = await db
      .select()
      .from(issueTreeHolds)
      .where(and(eq(issueTreeHolds.id, holdId), eq(issueTreeHolds.companyId, companyId)))
      .then((rows) => rows[0] ?? null);
    if (!existing) throw notFound("Issue tree hold not found");
    if (existing.rootIssueId !== rootIssueId) {
      throw unprocessable("Issue tree hold does not belong to the requested root issue");
    }
    if (existing.status === "released") {
      throw conflict("Issue tree hold is already released");
    }

    const [updated] = await db.transaction(async tx => {
      await promoteDeferredWorkIntents(tx, { companyId, trigger: "tree_hold_released" });
      // A person's messages this pause carries are sent by the resume pass, and retried by the continuation
      // worker while they stay pending (issue-tree-resume.ts): arm it in the release's own commit.
      const [carry] = await tx.select({ id: issueTreeHoldMembers.id }).from(issueTreeHoldMembers).where(and(
        eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.holdId, holdId),
        sql`${issueTreeHoldMembers.returnedCommentIds} is not null`,
        sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`)).limit(1);
      if (carry) await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
      return tx
      .update(issueTreeHolds)
      .set({
        status: "released",
        releasedAt: new Date(),
        releasedByActorType: input.actor.actorType,
        releasedByAgentId: input.actor.agentId ?? null,
        releasedByUserId: input.actor.userId ?? (input.actor.actorType === "user" ? input.actor.actorId : null),
        releasedByRunId: input.actor.runId ?? null,
        releaseReason: input.reason ?? null,
        releasePolicy: input.releasePolicy
          ? (normalizeReleasePolicy(input.releasePolicy) as unknown as Record<string, unknown>)
          : existing.releasePolicy,
        releaseMetadata: input.metadata ?? null,
        updatedAt: new Date(),
      })
      .where(and(eq(issueTreeHolds.id, holdId), eq(issueTreeHolds.companyId, companyId),
        eq(issueTreeHolds.status, "active")))
      .returning();
    });
    // A concurrent release won; it alone owns the resumed work.
    if (!updated) throw conflict("Issue tree hold is already released");

    const members = await db
      .select()
      .from(issueTreeHoldMembers)
      .where(and(eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.holdId, holdId)))
      .orderBy(asc(issueTreeHoldMembers.depth), asc(issueTreeHoldMembers.createdAt), asc(issueTreeHoldMembers.issueId));

    return toHold(updated, members);
  }

  /**
   * A pause interrupts runs as an operator hold, not as a failure. That pending
   * work is owed one re-dispatch once no pause covers the task. A run is owed
   * when a pause hold's member snapshot names it and an operator Stop ended it,
   * or when a dispatch gate refused it because a pause covered the task (a
   * scheduled retry that came due, or a queued run reaching its claim); the
   * gate records the covering hold on the run. The obligation belongs to the
   * run, so overlapping holds keep it until the last release. Current state
   * governs: the interrupted run must still be the task's latest run, the task
   * must be executable by the same agent, and the claim marker makes the
   * resume happen at most once. Execution blockers are the caller's.
   */
  async function findOwedInterruptedRun(companyId: string, issueId: string) {
    const [issue] = await db.select({
      status: issues.status, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
    }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (!issue?.assigneeAgentId || issue.assigneeUserId
      || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)) return null;
    const [run] = await db.select({
      id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
      finishedAt: heartbeatRuns.finishedAt, resultJson: heartbeatRuns.resultJson, errorCode: heartbeatRuns.errorCode,
    }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      sql`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`,
    )).orderBy(sql`${heartbeatRuns.createdAt} desc`).limit(1);
    // A pause that stopped only the live turn leaves a run that ended through its result.
    const turnStop = run?.resultJson?.treeHoldTurnStop as { holdId?: unknown; stoppedAt?: unknown } | undefined;
    const turnStopHoldId = turnStop?.holdId;
    // Such a run may still be finishing when its pause is released: it is owed, and claimed now.
    // Its pause is judged at the moment the turn stop was taken, not when the run later ends.
    const turnStopped = run?.status !== "cancelled" && typeof turnStopHoldId === "string";
    const stoppedAt = turnStopped && typeof turnStop?.stoppedAt === "string" ? new Date(turnStop.stoppedAt) : null;
    const endedAt = stoppedAt && !Number.isNaN(stoppedAt.getTime()) ? stoppedAt
      : run?.finishedAt ?? (turnStopped ? new Date() : null);
    if (!run || (run.status !== "cancelled" && !turnStopped) || !endedAt
      || run.agentId !== issue.assigneeAgentId || run.resultJson?.treeHoldResume !== undefined) return null;
    // Only a cancellation recorded while a covering pause was active is owed.
    const activeAtCancellation = and(
      eq(issueTreeHolds.companyId, companyId), eq(issueTreeHolds.mode, "pause"),
      sql`${issueTreeHolds.createdAt} <= ${endedAt.toISOString()}::timestamptz`,
      or(isNull(issueTreeHolds.releasedAt),
        sql`${issueTreeHolds.releasedAt} >= ${endedAt.toISOString()}::timestamptz`),
    );
    const memberHold = (snapshotRunId?: string) => db.select({ id: issueTreeHolds.id }).from(issueTreeHoldMembers)
      .innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
      .where(and(
        eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.issueId, issueId),
        snapshotRunId ? eq(issueTreeHoldMembers.activeRunId, snapshotRunId) : undefined,
        eq(issueTreeHoldMembers.skipped, false), activeAtCancellation,
      )).orderBy(asc(issueTreeHolds.createdAt)).limit(1);
    let hold: { id: string } | undefined;
    if (run.errorCode === ISSUE_PAUSED_ERROR_CODE) {
      const suppressedBy = readPauseSuppressionHoldId(run.resultJson);
      // The gate recorded the pause it observed. A run refused before gates
      // recorded that hold falls back to a snapshot pause active at the time.
      [hold] = suppressedBy
        ? await db.select({ id: issueTreeHolds.id }).from(issueTreeHolds).where(and(eq(issueTreeHolds.id, suppressedBy),
          eq(issueTreeHolds.companyId, companyId), eq(issueTreeHolds.mode, "pause"))).limit(1)
        : await memberHold();
    } else if (run.status !== "cancelled" || readRunCancellation(run.resultJson)?.source === "operator") {
      // A Stop, or a pause's turn stop, is owed only when the pause snapshot named the stopped run.
      [hold] = await memberHold(run.id);
      if (run.status !== "cancelled" && hold?.id !== turnStopHoldId) hold = undefined;
    }
    if (!hold) return null;
    if (await getActivePauseHoldGate(companyId, issueId)) return null;
    return { issueId, agentId: run.agentId, interruptedRunId: run.id, holdId: hold.id, unfinished: !run.finishedAt, turnStopped };
  }

  /**
   * What a released pause still owes the task: the restart of a run it interrupted (`interruptedRunId`),
   * and whether a person's messages it carried are still to be sent (`messagesOwed`). With no run owed,
   * a pending carry alone is owed too (`interruptedRunId: null`): the resume pass sends it, so the
   * release's "Wake affected agents" leaves that task to the pass instead of sending a wake without it.
   */
  async function findOwedPauseResume(companyId: string, issueId: string): Promise<
    | (NonNullable<Awaited<ReturnType<typeof findOwedInterruptedRun>>> & { messagesOwed: boolean })
    | { issueId: string; agentId: null; interruptedRunId: null; holdId: null; unfinished: false; turnStopped: false; messagesOwed: true }
    | null> {
    const run = await findOwedInterruptedRun(companyId, issueId);
    if (run) return { ...run, messagesOwed: await hasPendingPauseCarry(companyId, issueId) };
    const [issue] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId })
      .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (!issue?.assigneeAgentId || issue.assigneeUserId || !ISSUE_TREE_RESUME_EXECUTABLE_STATUSES.includes(issue.status)
      || !await hasPendingPauseCarry(companyId, issueId) || await getActivePauseHoldGate(companyId, issueId)) return null;
    return { issueId, agentId: null, interruptedRunId: null, holdId: null, unfinished: false, turnStopped: false, messagesOwed: true };
  }

  /**
   * The pause that `createHold` just created owes its members a person's message it stops (the release
   * sends it once, issue-tree-resume.ts). Taken in the hold's own transaction, so the link to the pause
   * is the new hold's id itself: no other pause, and no cancel operation, ever records here.
   * - A person's waiting wake (user-requested, carrying queued comment ids, no run) for the member's
   *   assignee is cancelled now and its ids recorded, in dispatch order. Other wakes are left to the
   *   route's cancelUnclaimedWakeupsForTree, as before.
   * - A run the snapshot names that is still queued and never started is about to be stopped by the route;
   *   the person's messages it was to deliver are recorded too (a resume run a previous release queued).
   * Not carried: a skipped member or one without an agent assignee; a chat-inbound wake (it resumes through
   * its own live authorization, heartbeat queue); an Agent Chat conversation task or a
   * `conversation-comment:` wake (the conversation keeps its own delivery; see the PR notes); a person's
   * Retry (`task-retry:`), which is not a message and keeps its own handling under a hold.
   */
  async function recordPauseCarry(tx: Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string, holdId: string,
    members: Array<typeof issueTreeHoldMembers.$inferSelect>, reason: string) {
    const eligible = members.filter(member => !member.skipped && member.assigneeAgentId);
    if (!eligible.length) return [];
    const conversations = new Set((await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
      inArray(issues.id, eligible.map(member => member.issueId)), sql`${issues.conversationAgentId} is not null`))).map(row => row.id));
    const byIssue = new Map(eligible.filter(member => !conversations.has(member.issueId)).map(member => [member.issueId, member]));
    if (!byIssue.size) return [];
    // Locked in a routed Stop's order (by id), like the tree's wake cancellation.
    const wakes = await tx.select({ id: agentWakeupRequests.id, agentId: agentWakeupRequests.agentId,
      reason: agentWakeupRequests.reason, payload: agentWakeupRequests.payload, requestedAt: agentWakeupRequests.requestedAt,
      idempotencyKey: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
      isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.requestedByActorType, "user"),
      inArray(sql<string | null>`${agentWakeupRequests.payload} ->> 'issueId'`, [...byIssue.keys()]),
    )).orderBy(agentWakeupRequests.id).for("update");
    const carriedWakes = wakes.filter(wake => {
      const issueId = wake.payload?.issueId;
      const key = wake.idempotencyKey ?? "";
      return typeof issueId === "string" && byIssue.get(issueId)?.assigneeAgentId === wake.agentId
        && queuedCommentIdsFromWakePayload(wake.payload).length > 0
        && !key.startsWith("chat-inbound:") && !key.startsWith("conversation-comment:") && !key.startsWith("task-retry:")
        && wake.reason !== EXTERNAL_CHAT_MESSAGE_WAKE_REASON && wake.reason !== "task_retry";
    }).sort((a, b) => a.requestedAt.getTime() - b.requestedAt.getTime() || a.id.localeCompare(b.id));
    const ids = new Map<string, string[]>();
    const add = (issueId: string, commentIds: string[]) => ids.set(issueId, [...new Set([...(ids.get(issueId) ?? []), ...commentIds])]);
    // A queued run the snapshot names went first: its messages were dispatched before any still waiting.
    for (const member of byIssue.values()) {
      if (member.activeRunStatus !== "queued" || !member.activeRunId) continue;
      const [run] = await tx.select({ agentId: heartbeatRuns.agentId, startedAt: heartbeatRuns.startedAt,
        contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, member.activeRunId)));
      const runIds = run && !run.startedAt && run.agentId === member.assigneeAgentId
        ? queuedCommentIdsFromRunContext(run.contextSnapshot) : [];
      if (!runIds.length) continue;
      const people = new Set((await tx.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, companyId), eq(issueComments.issueId, member.issueId), inArray(issueComments.id, runIds),
        eq(issueComments.authorType, "user")))).map(row => row.id));
      add(member.issueId, runIds.filter(id => people.has(id)));
    }
    for (const wake of carriedWakes) add(wake.payload!.issueId as string, queuedCommentIdsFromWakePayload(wake.payload));
    let cancelled: Array<{ id: string; agentId: string; reason: string | null; payload: Record<string, unknown> | null }> = [];
    if (carriedWakes.length) {
      const now = new Date();
      for (const agentId of new Set(carriedWakes.map(wake => wake.agentId))) await notifyStrandedAgentStatus(tx, { companyId, agentId });
      cancelled = await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, error: reason, updatedAt: now })
        .where(and(inArray(agentWakeupRequests.id, carriedWakes.map(wake => wake.id)), isNull(agentWakeupRequests.runId),
          inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])))
        .returning({ id: agentWakeupRequests.id, agentId: agentWakeupRequests.agentId, reason: agentWakeupRequests.reason,
          payload: agentWakeupRequests.payload });
    }
    for (const [issueId, commentIds] of ids) {
      if (!commentIds.length) continue;
      await tx.update(issueTreeHoldMembers).set({ returnedCommentIds: { commentIds } })
        .where(and(eq(issueTreeHoldMembers.holdId, holdId), eq(issueTreeHoldMembers.id, byIssue.get(issueId)!.id)));
    }
    return cancelled;
  }

  /** A released pause whose member still owes a person's carried messages. */
  async function hasPendingPauseCarry(companyId: string, issueId: string) {
    const rows = await db.select({ id: issueTreeHoldMembers.id }).from(issueTreeHoldMembers)
      .innerJoin(issueTreeHolds, eq(issueTreeHolds.id, issueTreeHoldMembers.holdId))
      .where(and(eq(issueTreeHoldMembers.companyId, companyId), eq(issueTreeHoldMembers.issueId, issueId),
        eq(issueTreeHolds.mode, "pause"), eq(issueTreeHolds.status, "released"),
        sql`${issueTreeHoldMembers.returnedCommentIds} is not null`,
        sql`not (${issueTreeHoldMembers.returnedCommentIds} ? 'settled')`));
    return rows.length > 0;
  }

  async function cancelUnclaimedWakeupsForTree(companyId: string, rootIssueId: string, reason: string) {
    const treeIssues = await listTreeIssues(companyId, rootIssueId);
    const issueIds = treeIssues.map((issue) => issue.id);
    if (issueIds.length === 0) return [];
    const now = new Date();
    return db.transaction(async tx => {
      const unclaimed = and(
        eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
        isNull(agentWakeupRequests.runId), inArray(sql<string | null>`${agentWakeupRequests.payload} ->> 'issueId'`, issueIds),
      );
      // With routed Stops: one set, locked in a routed Stop's order (by id), written by id; a wake that
      // starts to match during the cancel is treated as one that arrived just after it.
      let lockedIds: string[] | null = null;
      let affected: { agentId: string }[];
      if (crossProcessWorkEnabled()) {
        const locked = await tx.select({ id: agentWakeupRequests.id, agentId: agentWakeupRequests.agentId }).from(agentWakeupRequests)
          .where(unclaimed).orderBy(agentWakeupRequests.id).for("update");
        lockedIds = locked.map(wake => wake.id);
        affected = locked;
      } else {
        affected = await tx.select({ agentId: agentWakeupRequests.agentId }).from(agentWakeupRequests).where(unclaimed).for("update");
      }
      for (const agentId of new Set(affected.map(wake => wake.agentId))) await notifyStrandedAgentStatus(tx, { companyId, agentId });
      await notifyChatInboundWakeNotices(tx, { companyId });
      return tx
        .update(agentWakeupRequests)
        .set({
          status: "cancelled",
          finishedAt: now,
          error: reason,
          updatedAt: now,
        })
        .where(lockedIds ? and(inArray(agentWakeupRequests.id, lockedIds), unclaimed) : unclaimed)
        .returning({
          id: agentWakeupRequests.id,
          agentId: agentWakeupRequests.agentId,
          reason: agentWakeupRequests.reason,
          payload: agentWakeupRequests.payload,
        });
    });
  }

  return {
    listTreeIssues,
    preview,
    createHold,
    cancelIssueStatusesForHold,
    restoreIssueStatusesForHold,
    getHold,
    listHolds,
    getActivePauseHoldGate,
    listActivePauseHeldIssueIds,
    listActivePauseHoldGates,
    releaseHold,
    findOwedPauseResume,
    cancelUnclaimedWakeupsForTree,
  };
}
