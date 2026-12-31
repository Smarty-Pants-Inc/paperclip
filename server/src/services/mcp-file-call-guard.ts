import { and, eq, inArray, isNull, lte, ne, or, sql } from "drizzle-orm";
import { toolActionRequests, toolInvocations, type Db } from "@paperclipai/db";
import { toolRequestIdentityHash, TOOL_ACTION_REQUEST_SIGNING_GRACE_MS } from "./tool-content-guards.js";
import { STALE_EXECUTION_MS } from "./tool-review-interruption.js";
import { notifyToolReviewChange } from "./tool-review-work-notifications.js";

/** Release the key only on positive evidence. End-of-call bookkeeping never infers or rewrites the outcome. */
export function releaseUnsentFileKey() {
  const calls = toolInvocations;
  return { idempotencyKey: sql`case when ${calls.policyExplanation}->>'mcpFiles' is not null
    and ${calls.policyExplanation}->>'mcpFileAction' = 'not_run' then null else ${calls.idempotencyKey} end` };
}

/**
 * The invocation starts at not_run. Only the active dispatcher may cross the
 * send boundary, and only a valid input request from that send can reopen it.
 * Each change commits before the next protocol step, never during a remote call.
 */
export async function transitionMcpFileAction(db: Db, companyId: string, invocationId: string,
  fingerprint: string, next: "unknown" | "not_run") {
  const calls = toolInvocations;
  const previous = next === "unknown" ? "not_run" : "unknown";
  const [saved] = await db.update(calls).set({
    policyExplanation: sql`${calls.policyExplanation} || jsonb_build_object('mcpFileAction', ${next}::text)`,
    updatedAt: new Date(),
  }).where(and(eq(calls.companyId, companyId), eq(calls.id, invocationId), eq(calls.status, "executing"),
    sql`${calls.policyExplanation}->>'mcpFiles' = ${fingerprint}`,
    sql`${calls.policyExplanation}->>'mcpFileAction' = ${previous}`)).returning({ id: calls.id });
  return Boolean(saved);
}

/**
 * At admission the caller must insert the invocation (and any review) in this
 * transaction. The short lock closes the gap between looking and inserting;
 * after commit the invocation itself holds the place, including across a crash.
 * Never hold the lock while opening files, waiting for a person or doing I/O
 * with the app. A signed call checks again before dispatch or receipt replay.
 *
 * This is a veto, not a result cache. A different agent must not inherit the
 * first agent's review, answer, error text or authority.
 */
export async function mcpFileCallConflict(
  tx: Pick<Db, "select" | "execute" | "update">,
  scope: { companyId: string; issueId: string; connectionId: string; toolName: string;
    parameters: unknown; fingerprint: string; signingSecret?: string },
  currentInvocationId?: string,
) {
  const { companyId, issueId, connectionId, toolName, fingerprint } = scope;
  const argumentsHash = toolRequestIdentityHash(scope.parameters, scope.signingSecret);
  const key = JSON.stringify(["mcp-file", companyId, issueId, connectionId, toolName, argumentsHash, fingerprint]);
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);

  const calls = toolInvocations;
  const prior = await tx.select({ id: calls.id, status: calls.status, updatedAt: calls.updatedAt,
    approval: calls.approvalState, unsent: sql<boolean>`${calls.policyExplanation}->>'mcpFileAction' = 'not_run'`,
  }).from(calls).where(and(
    eq(calls.companyId, companyId), eq(calls.issueId, issueId), eq(calls.connectionId, connectionId),
    eq(calls.toolName, toolName), eq(calls.argumentsHash, argumentsHash),
    sql`${calls.policyExplanation}->>'mcpFiles' = ${fingerprint}`,
    currentInvocationId ? ne(calls.id, currentInvocationId) : undefined,
    or(
      inArray(calls.status, ["authorized", "executing"]),
      // An interrupted execution has no mark. Only positive evidence releases a failed attempt.
      and(inArray(calls.status, ["failed", "timed_out", "rate_limited", "cancelled"]),
        sql`${calls.policyExplanation}->>'mcpFileAction' is distinct from 'not_run'`),
      // Don't create a second card, including while the first is still being signed.
      // An app question is not itself a review. The existing answer claim governs its continuation.
      currentInvocationId ? undefined : and(eq(calls.status, "awaiting_approval"), sql`exists (
        select 1 from ${toolActionRequests} where ${toolActionRequests.companyId} = ${companyId}
          and ${toolActionRequests.invocationId} = ${calls.id}
          and ${toolActionRequests.status} in ('pending', 'approved', 'executing'))`),
    ),
  ));
  // Direct calls have no review sweep. Retire an abandoned, provably unsent
  // attempt on demand, after the same grace period. This update races the
  // dispatch update on the same row: only one can win. Never reuse its ID.
  const staleAt = new Date(Date.now() - STALE_EXECUTION_MS);
  for (const row of prior) {
    if (row.status === "awaiting_approval") continue;
    const active = row.status === "authorized" || row.status === "executing";
    if (active && row.approval === "not_required" && row.unsent && row.updatedAt <= staleAt) {
      const now = new Date();
      const [retired] = await tx.update(calls).set({ status: "failed", idempotencyKey: null,
        errorCode: "mcp_file_dispatch_interrupted", errorMessage: "Interrupted before dispatch. The action did not run.",
        completedAt: now, updatedAt: now }).where(and(eq(calls.companyId, companyId), eq(calls.id, row.id),
        eq(calls.status, row.status), lte(calls.updatedAt, staleAt),
        sql`${calls.policyExplanation}->>'mcpFileAction' = 'not_run'`)).returning({ id: calls.id });
      if (retired) continue;
    }
    return heldMcpFileCall(active);
  }

  // A successor cannot replay another agent's review. Retire a dead one under
  // the same claim, rechecking that signing or approval did not win the race.
  for (const row of prior) {
    if (row.status !== "awaiting_approval") continue;
    const now = new Date();
    const [expired] = await tx.update(toolActionRequests).set({ status: "expired", resolvedAt: now, updatedAt: now })
      .where(and(eq(toolActionRequests.companyId, companyId), eq(toolActionRequests.issueId, issueId),
        eq(toolActionRequests.invocationId, row.id), eq(toolActionRequests.status, "pending"),
        or(lte(toolActionRequests.expiresAt, now), and(isNull(toolActionRequests.signedArguments),
          lte(toolActionRequests.createdAt, new Date(now.getTime() - TOOL_ACTION_REQUEST_SIGNING_GRACE_MS))))))
      .returning({ id: toolActionRequests.id });
    if (!expired) return {
      code: "approval_required", message: "Tool action requires approval. This file call already has a review on this task. No second request was made.",
    };
    await tx.update(calls).set({ ...releaseUnsentFileKey(), status: "failed", approvalState: "expired",
      errorCode: "action_expired", errorMessage: "The approval request expired before a decision.", completedAt: now, updatedAt: now })
      .where(and(eq(calls.companyId, companyId), eq(calls.id, row.id), eq(calls.status, "awaiting_approval")));
    await notifyToolReviewChange(tx, companyId);
  }
  return null;
}

export function heldMcpFileCall(active: boolean) {
  return {
    code: "failed_call_not_repeated",
    message: "This exact call with this file was NOT sent again. It may have run on this task."
      + (active ? " A previous attempt is still running or was interrupted; it may go through." : "")
      + " Check in the app. Only if it did not run, copy the file to a new name or attach it again and send that.",
  };
}
