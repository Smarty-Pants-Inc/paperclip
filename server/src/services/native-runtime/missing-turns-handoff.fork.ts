// Fork: a conversation goes on without its last turns (last-saved-turn.fork.ts). The task still has what was said in them, and the
// person reads it there. A new conversation gets such history handed over; one that goes on does not, and in a chat nothing else
// names it. So the first turn after going back gets exactly that part, with the same masking, trust and limits.
import { and, desc, eq, inArray, lt, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { cutTurnRecord } from "./cut-turn-record.fork.js";
import { NATIVE_RESUME_CANDIDATE_WINDOW } from "./kept-restart-source.fork.js";
import { lastSavedTurnNotice, opensTheSaveInstead, readLastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import { buildNativeSessionHandoff } from "./native-session-handoff.js";
import { stoppedStartDidNothing } from "./stopped-start-proof.fork.js";

const messagesOf = (context: Record<string, unknown> | null) => context ? [...new Set([...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId])]
  .filter((id): id is string => typeof id === "string" && id.length > 0) : [];
/** The cards whose answers a run brought. */
const cardsOf = (context: Record<string, unknown> | null) => context ? [...new Set([context.interactionId, ...(Array.isArray(context.interactionIds) ? context.interactionIds : [])])]
  .filter((id): id is string => typeof id === "string" && id.length > 0) : [];
// The index of that module is read when it is asked for: it loads files that need its values, so nobody may open it first from here.
const replayThrough = async (context: Record<string, unknown>) => typeof context.conversationReplayThroughCommentId === "string" && context.conversationReplayThroughCommentId
  ? context.conversationReplayThroughCommentId : context.interactionKind ? null : (await import("../../modules/run-dispatch/index.js")).deriveCommentId(context, null);

/**
 * The run that went back: this one, or the start right before it that a person's Stop ended (`stoppedStartDidNothing`), before anybody was told.
 * The conversation goes on from what that start opened, so the same turns are missing.
 */
async function wentBack(db: Db, companyId: string, runId: string): Promise<string> {
  for (let id = runId, tries = 0; tries < NATIVE_RESUME_CANDIDATE_WINDOW; tries++) {
    if (await readLastSavedTurnPin(db, { companyId, runId: id })) return id;
    const [run] = await db.select({ agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId,
      normalizedSessionId: heartbeatRuns.nativeSessionId, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
    if (!run?.issueId || !run.normalizedSessionId) break;
    const { agentId, issueId, normalizedSessionId } = run;
    const [before] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, normalizedSessionId), lt(heartbeatRuns.createdAt, run.createdAt)))
      .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
    if (before?.status !== "cancelled" || !await stoppedStartDidNothing(db, { companyId, agentId, issueId, normalizedSessionId, runId: before.id })) break;
    id = before.id;
  }
  return runId;
}

/**
 * What the agent reads before it goes on: which turns it does not remember, and what was said in them. Asked for right before the
 * first turn, in the conversation that was chosen: only now is it certain that it opened. So the person is told now as well.
 */
export async function missingTurnsHandoff(db: Db, { companyId, runId }: { companyId: string; runId: string }): Promise<string | null> {
  const from = { companyId, runId: await wentBack(db, companyId, runId) }, pin = await readLastSavedTurnPin(db, from);
  if (!pin) return null;
  const [run] = await db.select({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.nativeIssueId,
    delivered: sql<Record<string, string> | null>`${heartbeatRuns.runnerProfileJson}->'nativeDeliveredContinuationMessages'`, context: heartbeatRuns.contextSnapshot, createdAt: heartbeatRuns.createdAt,
    fromStore: sql<boolean>`${heartbeatRuns.runnerProfileJson}->>'historyRecovery' = 'store'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  // Don't replay the cut turn as missing, or tell the person that the agent forgot it.
  if (run?.fromStore) {
    return "The connection broke during your last turn. You remember that turn, but your files may be older than what you remember. "
      + "The last command without a result may have run. Check your files and what was sent, pushed or posted before you repeat anything. Redo only what's missing.";
  }
  const runIds = pin.missingRunIds.filter(id => !pin.rememberedRunIds?.includes(id));
  const missing = run?.issueId && runIds.length ? await db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId), inArray(heartbeatRuns.id, runIds))) : [];
  // This run's own text can already hold the message of the turn that was cut, or of the start that fell behind it, whole. Such an order isn't told twice,
  // unless it was changed since. The message of a turn that was answered stays beside its answer.
  const unanswered = opensTheSaveInstead(pin) ? missing.filter(turn => turn.id === pin.lostRunId || turn.id === pin.retry?.failedRunId).flatMap(turn => messagesOf(turn.context)) : [];
  const ids = unanswered.filter(id => run?.delivered?.[id]), whole = run?.issueId && ids.length ? (await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, run.issueId), inArray(issueComments.id, ids))))
    .filter(message => run.delivered![message.id] === message.updatedAt.toISOString()).map(message => message.id) : [];
  const { continuationOriginCommentIds } = await import("../execution-continuation.js");
  const said = run?.issueId && missing.length ? await buildNativeSessionHandoff({ db, companyId: run.companyId, issueId: run.issueId, agentId: run.agentId, before: run.createdAt,
    // The messages of this run are in its own text.
    excludeCommentIds: [...new Set([...messagesOf(run.context), ...whole])],
    openingRun: { id: runId, takenIn: () => continuationOriginCommentIds(run.context) },
    // The same end as in the hand-over of a new conversation (heartbeat/session-preparation.ts).
    throughCommentId: await replayThrough(run.context ?? {}),
    missing: { runIds, unfinished: pin.ended !== undefined, commentIds: missing.flatMap(turn => messagesOf(turn.context)),
      cardIds: missing.flatMap(turn => cardsOf(turn.context)), ownCardIds: cardsOf(run.context),
      since: new Date(Math.min(...missing.map(turn => turn.createdAt.getTime()))) } }) : null;
  if (run?.issueId) {
    const { tellPersonOfMissingTurns } = await import("./last-saved-turn.fork.js");
    await tellPersonOfMissingTurns(db, { companyId: run.companyId, issueId: run.issueId, runId }, pin);
  }
  // A turn that was never accepted has no record. The others' is there, whatever became of the sandbox.
  const record = pin.sandbox === "unconfirmed" ? null : await cutTurnRecord(db, runId, async () => ({ companyId, runId, cut: pin.lostRunId, unknown: pin.missingRunIds.filter(id => !pin.rememberedRunIds?.includes(id)) }));
  return [[await lastSavedTurnNotice(db, from), record].filter(Boolean).join(" "), said].filter(Boolean).join("\n\n");
}
