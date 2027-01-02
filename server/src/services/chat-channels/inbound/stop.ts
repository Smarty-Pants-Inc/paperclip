import { and, eq, gt, inArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentWakeupRequests,
  chatActions,
  chatConversations,
  chatDeliveries,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { canActorReadIssuePrivacy } from "../../authorization.js";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";

/** Fork: who typed the stop, on a run's result and on a cancelled start's payload. A stop in a chat ends the messages of its own person only. */
export const STOPPED_IN_CHAT_BY = "stoppedInChatByUserId";
/** Fork: and when, by the database's clock, as messages have it. The server's own can be behind, and a Date is cut to the millisecond. */
export const STOPPED_IN_CHAT_AT = "stoppedInChatAt";
export async function stoppedInChat(db: DbOrTransaction, userId: string) {
  const [row] = await db.execute<{ at: string }>(sql`select to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as at`);
  return { [STOPPED_IN_CHAT_BY]: userId, [STOPPED_IN_CHAT_AT]: row!.at };
}

export type StopActiveConversationWorkHeartbeat = {
  cancelRun?: (
    runId: string,
    reason?: string,
    options?: {
      errorCode?: string;
      eventMessage?: string;
      eventPayload?: Record<string, unknown>;
      resultJson?: Record<string, unknown>;
    },
  ) => Promise<unknown>;
};

function payloadString(payload: unknown, key: string): string | null {
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) return null;
  const value = (payload as Record<string, unknown>)[key];
  return typeof value === "string" && value.length > 0 ? value : null;
}

function shouldCancelBySourceOrCutoff(
  commentId: string | null,
  createdAt: Date,
  earlierCommentIds: Set<string>,
  laterCommentIds: Set<string>,
  cutoff: Date,
): boolean {
  if (commentId && earlierCommentIds.has(commentId)) return true;
  if (commentId && laterCommentIds.has(commentId)) return false;
  return createdAt.getTime() <= cutoff.getTime();
}

export async function stopActiveConversationWork(
  db: Db,
  input: {
    endpoint: EndpointRow;
    conversationId: string;
    issueId: string;
    principalId: string;
    beforeTimestamp?: Date;
    reason?: string;
    lockCurrentPrincipalAuthorization: (
      tx: DbOrTransaction,
      endpoint: EndpointRow,
      principalId: string,
    ) => Promise<{ allowed: boolean; userId: string | null }>;
    heartbeat?: StopActiveConversationWorkHeartbeat;
  },
): Promise<
  | { authorized: false; stoppedRuns: 0; cancelledWakeups: 0; cancelledInboundActions: 0 }
  | { authorized: true; stoppedRuns: number; cancelledWakeups: number; cancelledInboundActions: number }
> {
  const reason = input.reason ?? "Stopped from chat";
  const cutoff = input.beforeTimestamp ?? new Date();
  const prepared = await db.transaction(async (tx) => {
    const [conversation] = await tx
      .select({ id: chatConversations.id, issueId: chatConversations.issueId })
      .from(chatConversations)
      .where(
        and(
          eq(chatConversations.companyId, input.endpoint.companyId),
          eq(chatConversations.endpointId, input.endpoint.id),
          eq(chatConversations.id, input.conversationId),
        ),
      )
      .for("update");
    if (!conversation || conversation.issueId !== input.issueId) {
      return { authorized: false as const };
    }

    const authorization = await input.lockCurrentPrincipalAuthorization(
      tx,
      input.endpoint,
      input.principalId,
    );
    if (!authorization.allowed || !authorization.userId) {
      return { authorized: false as const };
    }

    const [issue] = await tx
      .select()
      .from(issues)
      .where(
        and(
          eq(issues.companyId, input.endpoint.companyId),
          eq(issues.id, input.issueId),
        ),
      )
      .limit(1);
    if (
      !issue ||
      !(await canActorReadIssuePrivacy(
        tx,
        { type: "board", userId: authorization.userId },
        issue,
      ))
    ) {
      return { authorized: false as const };
    }

    const laterDeliveries = await tx
      .select({ id: chatDeliveries.id })
      .from(chatDeliveries)
      .where(
        and(
          eq(chatDeliveries.companyId, input.endpoint.companyId),
          eq(chatDeliveries.endpointId, input.endpoint.id),
          eq(chatDeliveries.conversationId, input.conversationId),
          gt(chatDeliveries.createdAt, cutoff),
        ),
      );
    const laterDeliveryIds = new Set(laterDeliveries.map((row) => row.id));

    const inboundActions = await tx
      .select({
        id: chatActions.id,
        status: chatActions.status,
        payload: chatActions.payload,
        createdAt: chatActions.createdAt,
      })
      .from(chatActions)
      .where(
        and(
          eq(chatActions.companyId, input.endpoint.companyId),
          eq(chatActions.endpointId, input.endpoint.id),
          eq(chatActions.conversationId, input.conversationId),
          eq(chatActions.kind, "inbound_wakeup"),
        ),
      );

    const earlierCommentIds = new Set<string>();
    const laterCommentIds = new Set<string>();
    const actionIdsToExpire: string[] = [];
    for (const action of inboundActions) {
      const deliveryId = payloadString(action.payload, "deliveryId");
      const commentId = payloadString(action.payload, "commentId");
      const isLater = deliveryId
        ? laterDeliveryIds.has(deliveryId)
        : action.createdAt.getTime() > cutoff.getTime();
      if (isLater) {
        if (commentId) laterCommentIds.add(commentId);
      } else {
        if (commentId) earlierCommentIds.add(commentId);
        if (["preparing", "issued", "processing"].includes(action.status)) {
          actionIdsToExpire.push(action.id);
        }
      }
    }

    const cancelledInbound =
      actionIdsToExpire.length > 0
        ? await tx
            .update(chatActions)
            .set({
              status: "expired",
              result: { code: "stopped_by_user", reason },
              updatedAt: new Date(),
            })
            .where(inArray(chatActions.id, actionIdsToExpire))
            .returning({ id: chatActions.id })
        : [];

    const candidateWakeups = await tx
      .select({
        id: agentWakeupRequests.id,
        payload: agentWakeupRequests.payload,
        createdAt: agentWakeupRequests.createdAt,
      })
      .from(agentWakeupRequests)
      .where(
        and(
          eq(agentWakeupRequests.companyId, input.endpoint.companyId),
          eq(agentWakeupRequests.agentId, input.endpoint.assignedAgentId),
          eq(
            sql<string>`${agentWakeupRequests.payload}->>'issueId'`,
            input.issueId,
          ),
          inArray(agentWakeupRequests.status, [
            "queued",
            "claimed",
            "deferred_issue_execution",
          ]),
        ),
      );
    const wakeupIdsToCancel = candidateWakeups
      .filter((row) =>
        shouldCancelBySourceOrCutoff(
          payloadString(row.payload, "commentId"),
          row.createdAt,
          earlierCommentIds,
          laterCommentIds,
          cutoff,
        ),
      )
      .map((row) => row.id);

    const stoppedBy = await stoppedInChat(tx, authorization.userId);
    // A turn is stopped for what was there when the /stop came in, not when it's carried out: what follows is a new message.
    const stoppedRunBy = input.beforeTimestamp ? { ...stoppedBy, [STOPPED_IN_CHAT_AT]: input.beforeTimestamp.toISOString().replace("Z", "999Z") } : stoppedBy;
    const cancelledWakeups =
      wakeupIdsToCancel.length > 0
        ? await tx
            .update(agentWakeupRequests)
            .set({
              status: "cancelled",
              error: reason,
              payload: sql`coalesce(${agentWakeupRequests.payload}, '{}'::jsonb) || ${JSON.stringify(stoppedBy)}::jsonb`,
              finishedAt: new Date(),
              updatedAt: new Date(),
            })
            .where(inArray(agentWakeupRequests.id, wakeupIdsToCancel))
            .returning({ id: agentWakeupRequests.id })
        : [];

    const candidateRuns = await tx
      .select({
        id: heartbeatRuns.id,
        contextSnapshot: heartbeatRuns.contextSnapshot,
        createdAt: heartbeatRuns.createdAt,
      })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, input.endpoint.companyId),
          eq(heartbeatRuns.agentId, input.endpoint.assignedAgentId),
          eq(
            sql<string>`${heartbeatRuns.contextSnapshot}->>'issueId'`,
            input.issueId,
          ),
          inArray(heartbeatRuns.status, ["queued", "running"]),
        ),
      );
    const activeRuns = candidateRuns.filter((row) =>
      shouldCancelBySourceOrCutoff(
        payloadString(row.contextSnapshot, "wakeCommentId"),
        row.createdAt,
        earlierCommentIds,
        laterCommentIds,
        cutoff,
      ),
    );

    return {
      authorized: true as const,
      stoppedRunBy,
      activeRuns,
      cancelledWakeups: cancelledWakeups.length,
      cancelledInboundActions: cancelledInbound.length,
    };
  });

  if (!prepared.authorized) {
    return {
      authorized: false,
      stoppedRuns: 0,
      cancelledWakeups: 0,
      cancelledInboundActions: 0,
    };
  }

  let stoppedRuns = 0;
  for (const run of prepared.activeRuns) {
    if (input.heartbeat?.cancelRun) {
      try {
        await input.heartbeat.cancelRun(run.id, reason, {
          errorCode: "cancelled",
          resultJson: prepared.stoppedRunBy,
        });
        stoppedRuns += 1;
      } catch (error) {
        const [stillActive] = await db
          .select({ id: heartbeatRuns.id })
          .from(heartbeatRuns)
          .where(
            and(
              eq(heartbeatRuns.id, run.id),
              inArray(heartbeatRuns.status, ["queued", "running"]),
            ),
          )
          .limit(1);
        if (stillActive) {
          throw error;
        }
        stoppedRuns += 1;
      }
    } else {
      const updated = await db
        .update(heartbeatRuns)
        .set({
          status: "cancelled",
          errorCode: "cancelled",
          error: reason,
          finishedAt: new Date(),
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(heartbeatRuns.id, run.id),
            inArray(heartbeatRuns.status, ["queued", "running"]),
          ),
        )
        .returning({ id: heartbeatRuns.id });
      stoppedRuns += updated.length;
    }
  }

  return {
    authorized: true,
    stoppedRuns,
    cancelledWakeups: prepared.cancelledWakeups,
    cancelledInboundActions: prepared.cancelledInboundActions,
  };
}
