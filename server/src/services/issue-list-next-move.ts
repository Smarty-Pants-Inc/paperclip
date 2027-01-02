import { and, desc, eq, isNull, or, sql } from "drizzle-orm";
import {
  agents, authUsers, companyMemberships, heartbeatRuns, issueThreadInteractions as cards, type Db,
} from "@paperclipai/db";
import type { Issue, IssueNextMove } from "@paperclipai/shared";
import { inUuidArray } from "../database-id-filter.js";
import { activeIssueInteractionCondition } from "./issue-question-context.js";
import { userDisplayName } from "./user-display-name.js";

type MoveRow = Pick<Issue, "id" | "displayStatus" | "assigneeAgentId" | "assigneeUserId" |
  "executionRunId" | "monitorNextCheckAt" | "completedAt" | "unblockDescriptor" |
  "blockerAttention" | "reviewAttention" | "activeRun" | "externalConversationState"> & { status: string };

function ownerOf(row: MoveRow) {
  return row.status === "blocked" && typeof row.unblockDescriptor?.owner === "object"
    ? row.unblockDescriptor.owner : null;
}

const activeMember = (companyId: string) => and(
  eq(companyMemberships.companyId, companyId),
  eq(companyMemberships.principalType, "user"),
  eq(companyMemberships.status, "active"),
);

/** Load only names and queue facts, alongside the page's other reads. Never read a related task here. */
export async function prepareTaskNextMoves(db: Db, companyId: string, rows: MoveRow[], index: boolean) {
  const agentIds = new Set<string>();
  const userIds = new Set<string>();
  const cardIds: string[] = [];
  const runIds: string[] = [];
  for (const row of rows) {
    if (row.status === "done" || row.status === "cancelled") continue;
    const owner = ownerOf(row);
    if (owner && "userId" in owner) userIds.add(owner.userId);
    if (owner && "agentId" in owner) agentIds.add(owner.agentId);
    if (row.assigneeUserId) userIds.add(row.assigneeUserId);
    if (row.assigneeAgentId) agentIds.add(row.assigneeAgentId);
    if (index && row.executionRunId) runIds.push(row.executionRunId);
    if (row.status === "blocked" || row.status === "in_review" || row.displayStatus === "in_review") {
      cardIds.push(row.id);
    }
  }
  const [workers, people, requests, queued] = await Promise.all([
    agentIds.size ? db.select({ id: agents.id, name: agents.name }).from(agents)
      .where(and(eq(agents.companyId, companyId), inUuidArray(agents.id, [...agentIds]))) : [],
    userIds.size ? db.select({ id: authUsers.id, name: authUsers.name }).from(companyMemberships)
      .innerJoin(authUsers, eq(authUsers.id, companyMemberships.principalId))
      .where(and(activeMember(companyId), sql`${companyMemberships.principalId} = any(${sql.param([...userIds])}::text[])`)) : [],
    // The addressee can differ from both the assignee and the person reading the list.
    cardIds.length ? db.selectDistinctOn([cards.issueId], {
      id: cards.issueId, kind: cards.kind, userId: authUsers.id, name: authUsers.name,
    }).from(cards)
      .leftJoin(companyMemberships, and(activeMember(companyId), eq(companyMemberships.principalId, cards.addresseeUserId)))
      .leftJoin(authUsers, eq(authUsers.id, companyMemberships.principalId))
      .where(and(eq(cards.companyId, companyId), inUuidArray(cards.issueId, cardIds),
        eq(cards.status, "pending"), isNull(cards.addresseeAgentId),
        or(eq(cards.kind, "ask_user_questions"), eq(cards.effectiveResolverPolicy, "human_only")),
        activeIssueInteractionCondition()))
      .orderBy(cards.issueId, desc(cards.createdAt), desc(cards.id)) : [],
    // Index deliberately skips full run projections. Do not load execution diagnostics just for this bit.
    runIds.length ? db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inUuidArray(heartbeatRuns.id, runIds),
        eq(heartbeatRuns.status, "queued"))) : [],
  ]);
  const agentNames = new Map(workers.map(row => [row.id, row.name]));
  const userNames = new Map(people.map(row => [row.id, userDisplayName(row.id, row.name)]));
  const pending = new Map(requests.map(row => [row.id, row]));
  const inQueue = new Set(queued.map(row => row.id));

  return function nextMove(row: MoveRow, interruption?: Issue["interruption"]): IssueNextMove {
    if (row.status === "done") return { kind: "done", at: row.completedAt?.toISOString() ?? null };
    if (row.status === "cancelled") return { kind: "cancelled" };
    const request = pending.get(row.id);
    if (request) return {
      kind: request.kind === "ask_user_questions" ? "answer" : "action",
      name: request.userId ? userDisplayName(request.userId, request.name) : null,
    };
    const owner = ownerOf(row);
    if (owner && "userId" in owner) return { kind: "action", name: userNames.get(owner.userId) ?? null };
    if (row.externalConversationState === "waiting") return { kind: "waiting" };
    if (interruption?.state === "waiting_for_user" && interruption.responsibility === "user") {
      if (interruption.userAction === "resume") return { kind: "paused" };
      if (interruption.userAction === "question") return { kind: "answer", name: null };
      if (interruption.userAction === "approval") return { kind: "review", name: null };
    }
    const name = row.assigneeUserId ? userNames.get(row.assigneeUserId) ?? null
      : row.assigneeAgentId ? agentNames.get(row.assigneeAgentId) ?? null : null;
    const status = row.status === "in_progress" ? row.displayStatus ?? row.status : row.status;
    if (status === "blocked") {
      // Only the viewer's attention projection can fill in a dependency title.
      if (row.blockerAttention?.unresolvedBlockerCount) return { kind: "dependency", title: null };
      if (owner && "agentId" in owner) return { kind: "action", name: agentNames.get(owner.agentId) ?? null };
      return { kind: "waiting" };
    }
    if (status === "in_review") return { kind: "review", name: row.reviewAttention?.state === "stalled" ? null : name };
    if (row.activeRun?.status === "queued" || (row.executionRunId && inQueue.has(row.executionRunId))) {
      return { kind: "queued", name };
    }
    if (status === "monitoring" && row.monitorNextCheckAt) return { kind: "monitor", at: row.monitorNextCheckAt.toISOString() };
    if (row.activeRun?.status === "running" || (status === "in_progress" && row.assigneeAgentId)) {
      return { kind: "working", name };
    }
    return row.assigneeUserId || row.assigneeAgentId ? { kind: "assigned", name } : { kind: "unassigned" };
  };
}
