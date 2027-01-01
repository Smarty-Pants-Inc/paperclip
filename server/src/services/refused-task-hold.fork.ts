// Fork: a task whose last turn the AI provider refused waits for a person. Every road that could start it by itself
// asks here, under the task's lock, and keeps what it wanted to say until a person continues the task.
import { and, desc, eq, gt, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueThreadInteractions, type Db, type issues } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { ISSUE_BLOCKERS_RESOLVED_WAKE_REASON, ISSUE_CHILDREN_COMPLETED_WAKE_REASON } from "./issue-dependency-wakeups.js";
import { lastTurnRefused } from "./native-runtime/native-provider-failure-evidence.js";

type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "assigneeAgentId"> &
  Partial<Pick<typeof issues.$inferSelect, "status" | "conversationAgentId" | "assigneeAdapterOverrides">>;

/** The hold follows the task, not its current status or assignee. Losing a session does not release it. */
export async function refusedTaskAwaitsPerson(db: Pick<Db, "select">, task: Task, wake?: SavedStart): Promise<boolean> {
  const scope = { companyId: task.companyId, issueId: task.id };
  const last = await lastTurnRefused(db as Db, scope);
  if (!last) return false;
  if (wake && await personRequestedStart(db, task, wake, last)) return false;
  if (!task.assigneeAgentId) return true;
  const { freshSessionSince } = await import("./native-runtime/refused-conversation.fork.js");
  if (await freshSessionSince(db as Db, { ...scope, agentId: task.assigneeAgentId }, last.id)) return false;
  const { goesToAnotherModel } = await import("./native-runtime/model-after-refusal.fork.js");
  return !await goesToAnotherModel(db as Db, task);
}

/** Trust the sender of the wake, not a name supplied in its context. An action on a child and an earlier schedule
 * both carry a user's id without asking for another turn here. */
export async function isPersonsStart(db: Pick<Db, "select">, task: Pick<Task, "id" | "companyId">,
  actorType: string | null | undefined, actorId: string | null | undefined, payload: Record<string, unknown> | null | undefined, ...reasons: unknown[]): Promise<boolean> {
  const automatic: unknown[] = [ISSUE_CHILDREN_COMPLETED_WAKE_REASON, ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
    ISSUE_BLOCKER_STALLED_WAKE_REASON, "scheduled_monitor"];
  if (reasons.some(reason => automatic.includes(reason))) return false;
  if (reasons.includes("issue_monitor_due")) return actorType === "user" && payload?.source === "manual";
  if (actorType === "user") return true;
  if (actorType !== "system") return false;
  if (reasons.includes("decision_decided") || (actorId === "agentmail" && reasons.includes("email_received"))) return true;
  const id = payload?.interactionId;
  if (typeof id !== "string" || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id)) return false;
  const [answer] = await db.select({ kind: issueThreadInteractions.kind, user: issueThreadInteractions.resolvedByUserId,
    status: issueThreadInteractions.status }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, task.companyId),
      eq(issueThreadInteractions.issueId, task.id), eq(issueThreadInteractions.id, id)));
  return !!answer?.user || (actorId === "connection-reconciliation" && answer?.kind === "connection_intent" && answer.status !== "pending");
}

/** An answered card can remove the last review path. The saved wake itself isn't a reviewer.
 * Called under the task lock, both at admission and when the refused turn releases its queue. */
export async function holdAnsweredReview(db: Db, task: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "status" | "conversationAgentId" | "assigneeAgentId" | "blockedTransitionAt">, heldWakeId?: string) {
  if (task.status !== "in_review" || task.conversationAgentId) return;
  const { listIssueReviewAttentionMap } = await import("./issue-review-attention.js");
  // At admission the new answer isn't stored yet. At release it may already
  // have siblings in the queue. None can cover another while the same hold
  // applies, but a person's later request (even a merged one) still can.
  const heldWakeIds = new Set<string>(heldWakeId ? [heldWakeId] : []);
  if (task.assigneeAgentId) {
    const w = agentWakeupRequests;
    const waiting = await db.select({
      id: w.id, agentId: w.agentId, reason: w.reason, payload: w.payload,
      requestedByActorId: w.requestedByActorId, requestedByActorType: w.requestedByActorType,
    }).from(w).where(and(
      eq(w.companyId, task.companyId), eq(w.agentId, task.assigneeAgentId),
      sql`${w.payload}->>'issueId' = ${task.id}`,
      eq(w.status, "deferred_issue_execution"), isNull(w.runId),
      heldWakeId ? ne(w.id, heldWakeId) : undefined,
    ));
    if (waiting.length) {
      const last = await lastTurnRefused(db, { companyId: task.companyId, issueId: task.id });
      for (const wake of waiting) {
        const context = wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | undefined;
        if (last && !await personRequestedStart(db, task, { ...wake, wakeReason: context?.wakeReason }, last)) {
          heldWakeIds.add(wake.id);
        }
      }
    }
  }
  const review = await listIssueReviewAttentionMap(db, task.companyId, [task], { heldWakeIds });
  if (review.get(task.id)?.state !== "stalled") return;
  const { holdRefusedTaskAgain } = await import("./native-runtime/refused-conversation.fork.js");
  await holdRefusedTaskAgain(db, task, "A card of this task is answered");
}

/** Keeps a start for the person's turn. A sweep that asks again finds its first request. */
export async function saveStartForPerson(tx: Db, start: typeof agentWakeupRequests.$inferInsert): Promise<void> {
  if (start.idempotencyKey) {
    const [saved] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, start.companyId), eq(agentWakeupRequests.agentId, start.agentId),
      eq(agentWakeupRequests.idempotencyKey, start.idempotencyKey), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    )).limit(1);
    if (saved) return;
  }
  await notifyDeferredExecutionWork(tx, { companyId: start.companyId });
  await tx.insert(agentWakeupRequests).values({ ...start, status: "deferred_issue_execution" });
}

/** Whether a person's own message was merged into this saved start. */
export async function holdsPersonsMessage(tx: Pick<Db, "select">, companyId: string, wakeId: string): Promise<boolean> {
  // Any match suffices. Walk the company/agent/status index in agent order rather
  // than narrowing by agent or payload issueId, which old receipts need not share.
  const [merged] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "coalesced"),
    eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wakeId}`,
  )).orderBy(agentWakeupRequests.agentId).limit(1);
  return Boolean(merged);
}

type SavedStart = Pick<typeof agentWakeupRequests.$inferSelect,
  "id" | "agentId" | "requestedByActorType" | "requestedByActorId" | "reason" | "payload"> & { wakeReason?: unknown };

/** A queued message is not permission to retry a review that was refused later. Compare each original receipt,
 * not the last update time of the merged wake. Ordinary messages and chat continuations retain their own rules. */
export async function personRequestedStart(db: Pick<Db, "select">, task: Pick<Task, "id" | "companyId">, wake: SavedStart,
  last: Awaited<ReturnType<typeof lastTurnRefused>>): Promise<boolean> {
  const { refusalTime } = await import("./native-runtime/refused-conversation.fork.js");
  const after = last?.review ? refusalTime(task.companyId, last.id) : null;
  const direct = await isPersonsStart(db, task, wake.requestedByActorType, wake.requestedByActorId, wake.payload, wake.reason, wake.wakeReason);
  if (direct && !after) return true;
  if (!direct && !await holdsPersonsMessage(db, task.companyId, wake.id)) return false;
  const w = agentWakeupRequests;
  const candidates = await db.select({ id: w.id, reason: w.reason, payload: w.payload }).from(w).where(and(
    eq(w.companyId, task.companyId), eq(w.agentId, wake.agentId),
    after ? gt(w.requestedAt, after) : undefined,
    or(direct ? eq(w.id, wake.id) : undefined, and(eq(w.status, "coalesced"), eq(w.requestedByActorType, "user"),
      sql`${w.payload}->>'coalescedIntoWakeupRequestId' = ${wake.id}`)),
  ));
  for (const row of candidates) {
    if (row.id === wake.id) return true;
    const context = row.payload?.[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | undefined;
    if (await isPersonsStart(db, task, "user", null, row.payload, row.reason, context?.wakeReason)) return true;
  }
  return false;
}

/** What finished subtasks and other agents' answers had to say while the task waited goes into the turn a person started.
 * A turn of their own behind it would be dropped when that turn finishes the task. */
export async function carrySavedStarts(tx: Db, run: { id: string; companyId: string; agentId: string }, issueId: string): Promise<void> {
  const refused = await lastTurnRefused(tx, { companyId: run.companyId, issueId });
  if (!refused) return;
  const childResults = sql`${agentWakeupRequests.payload}->${DEFERRED_WAKE_CONTEXT_KEY}::text->'childIssueSummaries'`;
  const saved = (await tx.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      or(sql`jsonb_typeof(${childResults}) = 'array'`, sql`${agentWakeupRequests.payload}->>'mutation' = 'tool_task'`, and(sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
        sql`${agentWakeupRequests.payload}->>'interactionId' is not null`, ne(agentWakeupRequests.requestedByActorType, "user"))),
      or(and(eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)),
        // The turn has already taken this one for its comment.
        and(eq(agentWakeupRequests.status, "coalesced"), inArray(agentWakeupRequests.runId, [run.id, refused.id]))),
    )).orderBy(desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id)).for("update"))
    // One that also holds a message keeps its own turn.
    .filter(wake => wake.status === "coalesced" || !queuedCommentIdsFromWakePayload(wake.payload).length);
  if (!saved.length) return;
  // Each report lists every subtask, so the latest one says it all.
  const { childIssueIds, childIssueSummaries, childIssueSummaryTruncated } = saved
    .map(wake => wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | undefined)
    .find(context => Array.isArray(context?.childIssueSummaries)) ?? ({} as Record<string, unknown>);
  const savedInteractionIds = saved.flatMap(wake => typeof wake.payload?.interactionId === "string" ? [wake.payload.interactionId] : []);
  const toolTasks = saved.flatMap(wake => {
    const ctx = wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | undefined;
    return ctx?.toolTask ? [ctx.toolTask] : [];
  });
  const carried = { ...(toolTasks.length ? { toolTask: toolTasks[0], toolTasks } : {}), childIssueIds, childIssueSummaries, childIssueSummaryTruncated,
    ...(savedInteractionIds.length ? { savedInteractionIds } : {}) };
  await tx.update(heartbeatRuns).set({
    contextSnapshot: sql`${JSON.stringify(carried)}::jsonb || coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb)`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  const taken = saved.map(wake => wake.id), now = new Date();
  if (taken.length) await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: run.id, finishedAt: now, updatedAt: now })
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), inArray(agentWakeupRequests.id, taken)));
}
