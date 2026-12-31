// A save, one cut and its next turn only. The step back can skip more turns than this.
import { and, eq, gt, gte, inArray, isNull, notInArray, or, sql } from "drizzle-orm";
import { agentTaskSessions, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { readRunCancellation } from "../run-cancellation.js";
import { nativeSha256 } from "./canonical.js";
import { firstTurnClaimedCommentIds } from "./first-turn-queued-input.js";
import { acknowledgedSteering } from "./native-steered-chat-replies.js";
import type { NativeToolCatalogStartup } from "./native-tool-catalog-fallback.js";
import { onlyAfterUnfinishedRun, type LastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import { fellBeforeTurn, newestRealTurn, TURN_START_EVENTS } from "./last-saved-turn.fork.js";

export type StoreClaim = {
  companyId: string; agentId: string; issueId: string; runId: string; normalizedSessionId: string; providerSessionId: string;
  pin: LastSavedTurnPin; save: Record<string, unknown>; leaseId: string; owner: NativeToolCatalogStartup["claim"];
};

// Take the same short locks before asking for private bytes and when naming them. No network or file work under locks.
export async function historyStoreClaim(db: Db, input: StoreClaim & { userEntries?: number }, commit?: { expected: string; place: Record<string, unknown> }) {
  const { companyId, agentId, issueId, runId, normalizedSessionId: sessionId, providerSessionId, pin } = input;
  const openings = pin.openingRunIds ?? [];
  if (pin.missingRunIds.length !== 1 || pin.missingRunIds[0] !== pin.lostRunId || pin.answers || pin.rememberedRunIds?.length
    || pin.retry && !openings.includes(pin.retry.failedRunId)) return null;
  return db.transaction(async tx => {
    const { owner } = input;
    const [controller] = await tx.select({ expires: nativeRunFinalizations.leaseExpiresAt }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner), eq(nativeRunFinalizations.attempt, owner.attempt),
      eq(nativeRunFinalizations.controllerGeneration, owner.controllerGeneration), eq(nativeRunFinalizations.controllerBootId, owner.controllerBootId),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
    )).for("update");
    if (!controller?.expires) return null;
    const prior = await tx.select({ owner: nativeRunFinalizations.leaseOwner, result: nativeRunFinalizations.resultId,
      recovery: nativeRunFinalizations.recoveryState, phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, companyId), inArray(nativeRunFinalizations.runId, [pin.lostRunId, ...openings]))).for("share");
    if (prior.some(row => row.owner !== null || row.result !== null || row.recovery !== null
      && !(row.recovery === "blocked" && row.phase === "terminal_failure"))) return null;
    const [issue] = await tx.select({ generation: issues.conversationSessionGeneration, chat: issues.conversationAgentId, epoch: issues.claimEpoch,
      user: issues.conversationUserId, version: issues.statusVersion }).from(issues).where(and(
      eq(issues.id, issueId), eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId), eq(issues.executionRunId, runId),
      or(isNull(issues.checkoutRunId), eq(issues.checkoutRunId, runId)), isNull(issues.hiddenAt), notInArray(issues.status, ["cancelled", "done"]),
    )).for("no key update");
    if (!issue || issue.chat && issue.chat !== agentId) return null;
    // Recheck exactly the openings whose IDs are checked against the writer's pieces. An unpinned start still blocks.
    const ids = [pin.savedRunId, pin.lostRunId, runId, ...openings];
    const runs = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, started: heartbeatRuns.startedAt,
      person: heartbeatRuns.responsibleUserId, context: heartbeatRuns.contextSnapshot, result: heartbeatRuns.resultJson,
      checkpoint: sql<{ sessionId: string; providerSessionId: string; identity: Record<string, string> }>`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'`,
    }).from(heartbeatRuns).where(and(inArray(heartbeatRuns.id, ids), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId),
      eq(heartbeatRuns.driverKind, "pi_rpc"), eq(heartbeatRuns.runtimeMode, "native"),
      openings.length ? or(notInArray(heartbeatRuns.id, openings), and(fellBeforeTurn,
        sql`${heartbeatRuns.runnerProfileJson}#>>'{historyContinueAfter,runId}' is distinct from ${pin.lostRunId}`)) : undefined,
      or(sql`${heartbeatRuns.id} <> ${runId}`, sql`${heartbeatRuns.runnerProfileJson}->'lastSavedTurn' = ${JSON.stringify(pin)}::jsonb
        and ${heartbeatRuns.runnerProfileJson}->'historyContinueAfter' = ${JSON.stringify(input.save)}::jsonb
        and ${heartbeatRuns.runnerProfileJson}->>'historyRecovery' = 'save'`),
    )).orderBy(heartbeatRuns.id).for("update");
    const [saved, cut, next] = ids.map(id => runs.find(row => row.id === id));
    if (runs.length !== ids.length || !saved?.started || !cut?.started || !next?.started || !(saved.started < cut.started && cut.started < next.started)
      || saved.status !== "succeeded" || !["failed", "timed_out", "interrupted"].includes(cut.status) || next.status !== "running"
      || !next.person?.trim() || issue.user && issue.user !== next.person || !saved.checkpoint?.sessionId
      || next.result?.firstTurnDispatchCommitted || next.result?.executionCancellation || next.result?.nativeCancellation || next.result?.cancellation
      || next.context?.refusedBackupSourceRunId || next.context?.forceFreshSession === true && !onlyAfterUnfinishedRun(next.context)) return null;
    for (const { id, checkpoint, person, context, result, started } of runs) {
      // An opening may have no checkpoint yet, or just a staged copy. It never supplies the restore identity.
      if (openings.includes(id)) {
        if (!started || started <= saved.started || started >= next.started
          || checkpoint?.providerSessionId != null && checkpoint.providerSessionId !== providerSessionId) return null;
      } else {
        const identity = checkpoint?.identity;
        if (identity?.companyId !== companyId || identity.agentId !== agentId || identity.issueId !== issueId || identity.runId !== id
          || identity.sessionId !== sessionId || checkpoint.sessionId !== saved.checkpoint.sessionId || checkpoint.providerSessionId !== providerSessionId) return null;
      }
      if (person !== next.person || context?.issueId && context.issueId !== issueId || issue.chat && context?.conversationSessionGeneration !== issue.generation
        || result?.contentDeletedAt || result?.personStop || result?.personStopHeld || result?.startupCancellation || readRunCancellation(result)?.initiator.type === "user"
        || context?.handedOnFor && context.handedOnFor !== person || context?.annotationReactionUserId && context.annotationReactionUserId !== person
        || context?.interactionId || Array.isArray(context?.interactionIds) && context.interactionIds.length) return null;
    }
    const [session] = await tx.select({ id: agentTaskSessions.id, last: agentTaskSessions.lastRunId, updated: agentTaskSessions.updatedAt })
      .from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
        eq(agentTaskSessions.taskKey, issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"),
        sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${sessionId}`)).for("share");
    // In particular, exact watchdog delivery keeps the task pointer on the failed opening, not the archive writer.
    if (!session?.last || session.last !== saved.id && session.last !== cut.id && !openings.includes(session.last)) return null;
    const [other] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId)), notInArray(heartbeatRuns.id, ids),
      or(gte(heartbeatRuns.startedAt, saved.started), inArray(heartbeatRuns.status, ["queued", "running"]),
        sql`${heartbeatRuns.runnerProfileJson}#>>'{historyContinueAfter,runId}' = ${cut.id}`))).limit(1);
    if (other) return null;
    const [begun] = await tx.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
      inArray(heartbeatRunEvents.eventType, TURN_START_EVENTS))).limit(1);
    if (begun) return null;
    const turn = await newestRealTurn(tx as unknown as Db, { companyId, issueId, agentId, runId, sessionId });
    if (turn?.id !== cut.id || turn.turn !== "turn.started") return null;
    // An opening can also have taken queued messages, and the cut turn may have been steered.
    const comments = [...new Set(runs.flatMap(({ id, context, result }) => [
      ...queuedCommentIdsFromRunContext(context), context?.wakeCommentId, context?.commentId,
      ...firstTurnClaimedCommentIds({ id, contextSnapshot: context }), ...acknowledgedSteering(result).flatMap(ack => [ack.id, ack.combinedOpeningId])])
      .filter((id): id is string => typeof id === "string" && !!id))];
    // A seal can precede a steering. Never suppress the missing-turn handoff when the
    // suffix lacks room for the opening (including queued input) and accepted steers.
    if (input.userEntries !== undefined) {
      const steers = acknowledgedSteering(cut.result).length;
      const opening = cut.context?.wakeCommentId || cut.context?.commentId || queuedCommentIdsFromRunContext(cut.context ?? {}).length
        || firstTurnClaimedCommentIds({ id: cut.id, contextSnapshot: cut.context }).size;
      if ((opening || steers) && input.userEntries < 1 + steers) return null;
    }
    if (comments.length) {
      const authors = await tx.select({ by: issueComments.authorUserId, agent: issueComments.authorAgentId, for: issueComments.onBehalfOfUserId }).from(issueComments)
        .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt), inArray(issueComments.id, comments))).for("share");
      if (authors.length !== comments.length || authors.some(row => (row.by === null ? row.agent !== agentId : row.by !== next.person)
        || row.for !== null && row.for !== next.person)) return null;
    }
    const leases = await tx.select({ id: environmentLeases.id, box: environmentLeases.providerLeaseId }).from(environmentLeases)
      .innerJoin(environments, eq(environments.id, environmentLeases.environmentId)).where(and(eq(environmentLeases.companyId, companyId),
        eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.issueId, issueId), eq(environmentLeases.status, "active"),
        isNull(environmentLeases.releasedAt), or(isNull(environmentLeases.expiresAt), gt(environmentLeases.expiresAt, sql`clock_timestamp()`)),
        sql`${environments.config}->>'piHistoryConfig' is not null`)).limit(2);
    if (leases.length !== 1 || !leases[0]?.box || leases[0].id !== input.leaseId) return null;
    const witness = nativeSha256({ issue, leases, session: { ...session, updated: session.updated.toISOString() },
      runs: runs.map(({ id, checkpoint, person, context, started }) => ({ id, checkpoint, person, context, started: started!.toISOString() })) });
    if (commit) {
      if (witness !== commit.expected) return null;
      const field = { historyRecovery: "store", historyContinueAfter: commit.place };
      const [written] = await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify(field)}::jsonb` })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
          sql`clock_timestamp() < ${controller.expires.toISOString()}::timestamptz`)).returning({
          named: sql<boolean>`${heartbeatRuns.runnerProfileJson} @> ${JSON.stringify(field)}::jsonb` });
      if (!written?.named) throw new Error("history receipt not recorded");
    }
    return witness;
  });
}
