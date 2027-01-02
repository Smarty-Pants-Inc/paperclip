// Fork: the answer of a turn whose files the server couldn't copy back. The turn itself ended well and its result was accepted,
// but its status is decided only after its files are saved, and the ordinary ways to post an answer wait for that decision. So it
// goes on the task when the first copy has failed, while nothing newer can stand above it. Whatever becomes of the files later,
// the run then keeps the decision and nobody posts the answer again.
import { and, asc, desc, eq, gt, inArray, isNotNull, isNull, ne, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { redactNativeReplyText } from "../../redaction.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { completedPlanProposalIds, findHeartbeatRunCompletionComment, isExternalChatPresentationContext, readCompletedAssistantMessageCandidate, resolveHeartbeatRunResponse, selectHeartbeatRunFinalAgentMessage } from "../heartbeat-run-summary.js";
import { isConversation } from "../agent-conversations.js";
import { hasChatRunOwnedProviderInteraction } from "../chat-interaction-arbitration.js";
import { instancePublicOrigin, mayContainInventedHostLink, relativizeInventedHostLinks } from "../agent-invented-host-links.js";
import { chatProseBesideCardEnabled } from "../chat-prose-beside-card.js";
import { finalFollowsOwnCard } from "../answer-first-cards.fork.js";
import { resolveChatRunPresentationAuthorizationReason } from "../chat-run-publications.js";
import { issueService } from "../issues.js";
import { publishChatPublicationCommitSignal } from "../chat-publication-reconciliation.js";
import { nativeEffectiveTerminal } from "./native-accepted-outcome.js";
import { boardReplyText, readNativeBoardResponseWaitOrigin } from "./native-board-response-wait.js";
import { conversationTurnAnswered, personAsked, POSTED_BEFORE_FILES } from "./native-governance.js";
import { announceRunReply, LATE_ANSWER_WINDOW_MS, settledResponsePublicationSql, tooOldToPost } from "./native-response-publication-receipt.js";
import { acceptedResponseDigestMatches } from "./native-run-finalizer.js";
import { persistValidFencedSchemaBlocksOnComment } from "./native-schema-fences.js";
import { acknowledgedSteering } from "./native-steered-chat-replies.js";
import { nativeRunTurnStopRequested } from "./status-decision-committer.js";

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const LATE_AFTER_MS = 2 * 60_000;
export const LATE_ANSWER_NOTICE_KEY_PREFIX = "late-answer-notice:";

/** The server's line under an answer that comes late, or under something newer. It names its run only in its key, as the card-wait line does.
 * It is announced like that line, too: an open task reads only the comment that it hears of. Announce the answer first, so that the page never
 * shows the line alone. The line about a task that was opened again stands between them (reopenedReportNotice). */
export async function addLateAnswerNotice(db: Db, tx: Db, input: { companyId: string; issueId: string; runId: string; writtenAt: Date; under: { id: string; createdAt: Date } },
  publications: ActivityPublication[]) {
  const [newer] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), gt(issueComments.createdAt, input.writtenAt), ne(issueComments.id, input.under.id),
    sql`${issueComments.createdByRunId} is distinct from ${input.runId}`, sql`${issueComments.authorType} is distinct from 'system'`, isNull(issueComments.deletedAt))).limit(1);
  if (!newer && input.under.createdAt.getTime() - input.writtenAt.getTime() < LATE_AFTER_MS) return;
  const at = input.writtenAt.toISOString();
  const line = await issueService(db).addComment(input.issueId, `Written on ${at.slice(0, 10)} at ${at.slice(11, 16)} UTC and posted late.`, {}, {
    authorType: "system" as const, clientRequestId: `${LATE_ANSWER_NOTICE_KEY_PREFIX}${input.runId}`, createdAt: new Date(input.under.createdAt.getTime() + 2),
    presentation: { kind: "system_notice" as const, tone: "info" as const, title: "Posted late", detailsDefaultOpen: true, density: "compact" as const } }, tx);
  await logActivity(tx, { companyId: input.companyId, actorType: "system", actorId: "late-answer", action: "issue.comment_added", entityType: "issue", entityId: input.issueId,
    details: { commentId: line.id, source: "late_answer_notice", sourceRunId: input.runId } }, publications);
}

/** Every failed copy leaves its count here, whether the server tries again or saw at once that it can't work. */
function filesNotCopied() {
  return and(inArray(nativeRunFinalizations.phase, ["retryable_failure", "terminal_failure"]), sql`${nativeRunFinalizations.failureDetail} ? 'workspaceFinalizeAttempt'`,
    isNull(nativeRunFinalizations.leaseOwner), isNotNull(nativeRunFinalizations.resultId));
}

export async function readUnsavedAnswerCandidates(db: Pick<Db, "select">) {
  return db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, issueId: nativeRunFinalizations.issueId, agentId: heartbeatRuns.agentId })
    .from(nativeRunFinalizations).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId), eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
    .where(and(filesNotCopied(), gt(nativeRunFinalizations.updatedAt, new Date(Date.now() - LATE_ANSWER_WINDOW_MS)), inArray(heartbeatRuns.status, ["running", "failed"]),
      sql`${heartbeatRuns.resultJson} -> 'presentationDecision' is null`,
      sql`${heartbeatRuns.contextSnapshot}->'skipIssueComment' is distinct from 'true'::jsonb`))
    .orderBy(asc(heartbeatRuns.id)).limit(100);
}

/** Posts it once: the comment and the run's record of it are one transaction. Does nothing for any other run. */
export async function postUnsavedAnswer(db: Db, input: { companyId: string; issueId: string; runId: string }): Promise<void> {
  let agentId: string | null = null;
  const publications: ActivityPublication[] = [];
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, input.runId),
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId), filesNotCopied())).for("update");
    const [issue] = coordinator ? await tx.select().from(issues).where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId))).for("update") : [];
    const [run] = issue ? await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.runtimeMode, "native"))).for("update") : [];
    if (!run || !issue || !["running", "failed"].includes(run.status) || run.resultJson?.presentationDecision !== undefined || run.contextSnapshot?.skipIssueComment === true) return;
    const [accepted] = await tx.select().from(nativeRunResults).where(and(eq(nativeRunResults.id, coordinator!.resultId!), eq(nativeRunResults.runId, run.id),
      eq(nativeRunResults.companyId, input.companyId), eq(nativeRunResults.completionContractId, run.completionContractId!), eq(nativeRunResults.schemaStatus, "accepted"))).for("share");
    const envelope = record(accepted?.resultJson), result = record(envelope.result), terminal = nativeEffectiveTerminal(envelope, record(envelope.terminal));
    // As everywhere else: only a turn that ended by itself. External chats keep their own rule.
    if (!accepted || tooOldToPost(accepted.createdAt) || terminal.runTerminalState !== "succeeded" || terminal.turnTerminalState !== "completed" || nativeRunTurnStopRequested(run.resultJson)
      || isExternalChatPresentationContext(run.contextSnapshot) || !await acceptedResponseDigestMatches(tx, run, accepted)) return;
    const authorizationReason = await resolveChatRunPresentationAuthorizationReason(tx, input);
    if (authorizationReason !== "internal_agent_write") return;
    const events = (type: "item.completed" | "plan.proposed") => tx.select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, type),
        type === "item.completed" ? sql`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId' = ${accepted.turnId} and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' = 'agentMessage'
          and ${heartbeatRunEvents.payload} #>> '{prpEvent,payload,channel}' = 'final'` : undefined)).orderBy(desc(heartbeatRunEvents.seq)).limit(200);
    const proposedItemIds = completedPlanProposalIds(await events("plan.proposed"));
    const finalAgentMessage = selectHeartbeatRunFinalAgentMessage({ candidates: (await events("item.completed")).flatMap(row => {
      const candidate = readCompletedAssistantMessageCandidate({ seq: row.seq, prpEvent: record(row.payload).prpEvent, proposedItemIds }); return candidate ? [candidate] : []; }) });
    const comments = await tx.select({ id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation, clientRequestId: issueComments.clientRequestId })
      .from(issueComments).where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), eq(issueComments.createdByRunId, run.id)))
      .orderBy(desc(issueComments.createdAt), desc(issueComments.id));
    const conversation = isConversation(issue);
    // A chat's turn that took in further messages has an answer for each. They stay together, for the pass after the files are saved.
    if (conversation && acknowledgedSteering(run.resultJson).length) return;
    const yielded = result.reportedWorkDisposition === "yielded", waitsFor = record(result.continuation).kind;
    // A turn that waits for its own timer and wrote no closing message shows its summary, as it does when its files were saved.
    const timer = !finalAgentMessage && yielded && !conversation ? waitsFor === "monitor" ? "scheduled_monitor_waiting" : waitsFor === "same_agent" ? "live_continuation_registered" : null : null;
    // From here on the live path's own rules (run-completion.ts): in a chat, and to a person's message, a card that this very run put up is the answer.
    const answered = await conversationTurnAnswered({ db: tx, ...input });
    const asked = yielded && !conversation && waitsFor === "response_wake" && await personAsked({ db: tx, ...input, agentId: run.agentId });
    const toPerson = yielded && !conversation && waitsFor === "response_wake" && Boolean(await readNativeBoardResponseWaitOrigin(tx, { ...input, agentId: run.agentId }));
    const resolved = resolveHeartbeatRunResponse({
      resultJson: { ...record(run.resultJson), nativeResult: result, ...(timer ? { finalizationPhase: "committed", finalizationReasonCode: timer } : {}) },
      existingComment: findHeartbeatRunCompletionComment(comments, run.resultJson, finalAgentMessage?.replyKey), runComments: comments, finalAgentMessage,
      nativeFinalAnswer: true, nativeConversationFinalResponse: conversation, conversationTurnFinished: conversation && answered,
      chatProseBesideCard: conversation && (chatProseBesideCardEnabled()
        || finalAgentMessage !== null && await finalFollowsOwnCard(tx, { ...input, finalSeq: finalAgentMessage.seq })),
      interactionOwnsResponse: (conversation || timer !== null) && await hasChatRunOwnedProviderInteraction(tx, input),
      boardResponseTurnFinished: toPerson && answered, waitingTurnFinished: yielded && !conversation && !asked,
      finalTextAsSaved: finalAgentMessage && mayContainInventedHostLink(finalAgentMessage.text) ? relativizeInventedHostLinks(finalAgentMessage.text, { companyPrefix: issue.identifier?.split("-")[0] ?? null, ownOrigin: instancePublicOrigin() }) : null });
    // Nothing new to post: the pass after the files are saved decides, as today.
    if (!resolved.text || resolved.decision.commentAction !== "create") return;
    // A person's question gets the text that settling the turn would give it.
    const text = toPerson && finalAgentMessage && typeof result.summary === "string" ? redactNativeReplyText(boardReplyText(finalAgentMessage.text, result.summary)) : resolved.text;
    const comment = await issueService(db).addComment(issue.id, text, { agentId: run.agentId, runId: run.id }, { authorizationReason, completionReply: true }, tx);
    await persistValidFencedSchemaBlocksOnComment(tx, input.companyId, comment.id, text);
    await announceRunReply(tx, run, issue, comment, authorizationReason, resolved.decision.chosenSource, publications);
    await addLateAnswerNotice(db, tx, { ...input, writtenAt: accepted.createdAt, under: comment }, publications);
    await tx.update(heartbeatRuns).set({ updatedAt: new Date(), resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      presentationDecision: { ...resolved.decision, commentId: comment.id, reasonCodes: [...resolved.decision.reasonCodes, POSTED_BEFORE_FILES] } })}::jsonb || ${settledResponsePublicationSql()}` }).where(eq(heartbeatRuns.id, run.id));
    agentId = run.agentId;
  });
  for (const publication of publications) publishActivity(publication);
  if (agentId) publishChatPublicationCommitSignal({ ...input, agentId, eventType: "run.presentation.resolved" });
}
