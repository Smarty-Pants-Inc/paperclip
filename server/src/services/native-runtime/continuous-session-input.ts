import { and, asc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, agents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { queuedInteractionId, unansweredResolvedInteractionIds } from "../queued-interaction-response.js";
 * nominate candidates only; provider-retained correlation IDs prove input.
 * Text equality is never input identity (including for legacy receipts). */
  const { readNativeSessionUserInputIds } = await import("./native-session-executor.js");
  const entries = await readNativeSessionUserInputIds(scope.runId, row.run.nativeSessionId);
  if (!entries) return null; // Missing/unreadable/legacy history: no retention proof.
  const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(
  const interactions = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId),
    inArray(issueThreadInteractions.id, candidates), inArray(issueThreadInteractions.status, ["accepted", "answered", "rejected"])));
  const retained = new Set(entries);
  return { sessionId: row.run.nativeSessionId, commentIds: [...comments, ...interactions]
    .filter(input => retained.has(input.id)).map(input => input.id) };
  const [issue] = await tx.select().from(issues).where(and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId))).for("no key update");
    const interactionId = queuedInteractionId(wake.payload);
    if (interactionId && consumed.has(interactionId)) {
      await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now, updatedAt: now })
        .where(eq(agentWakeupRequests.id, wake.id));
      continue;
    }
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, scope.companyId))).where(and(
      eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.nativeIssueId, scope.issueId),
      scope.agentId ? eq(heartbeatRuns.agentId, scope.agentId) : undefined));
  const result = parseObject(row.run.resultJson);
  if (!Object.keys(parseObject(result.continuousReplies)).length) return false;
  // An ordinary successor may have answered between recovery delivery and
  // admission. Inventory durable input, then subtract attributable answers or
  // explicit returns across this assignee's runs, never transport statuses.
  const runs = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.agentId, row.run.agentId),
    or(eq(heartbeatRuns.nativeIssueId, scope.issueId), eq(heartbeatRuns.issueId, scope.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${scope.issueId}`)));
  const answered = new Set<string>();
  for (const source of runs) {
    const saved = parseObject(source.result);
    for (const reply of Object.values(parseObject(saved.continuousReplies))) {
      const ids = parseObject(reply).questionCommentIds;
      if (Array.isArray(ids)) for (const id of ids) if (typeof id === "string") answered.add(id);
    }
    const returned = parseObject(saved.personStop).returned;
    if (Array.isArray(returned)) for (const id of returned) if (typeof id === "string") answered.add(id);
  }
  const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), isNull(issueComments.deletedAt),
    or(eq(issueComments.authorType, "user"), sql`${issueComments.authorUserId} IS NOT NULL`)));
  const interactions = await unansweredResolvedInteractionIds(db, {
    companyId: scope.companyId, issueId: scope.issueId, agentId: row.run.agentId,
  });
    ...comments.map(comment => comment.id), ...interactions,
    ...(Array.isArray(parseObject(context?.firstTurnQueuedInput).interactionIds) ? parseObject(context?.firstTurnQueuedInput).interactionIds as string[] : []),
    const interactionId = payload.interactionId ?? wakeContext.interactionId;
    if (typeof interactionId === "string") pending.add(interactionId);
/** Continuous Pi retains its session unless opted in to fresh-session
 * recovery. Do not repeat that strategy after its current retained-binding
 * refusal. This only gates automatic recovery; a person's Retry/comment uses
 * normal admission. No provider I/O or historical-error inference. */
  if ((await instanceSettingsService(db).getExperimentalReadOnly()).autoFreshSessionOnRecovery === true) return false;
