import { and, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../../agent-run-cancellation.js";
import { hasAcknowledgedNativeRunStopReceipt } from "../acknowledged-native-stop.js";
import { createdObjects, freshContinuationNote, unverifiedActions } from "../fresh-continuation-fallback.js";
import { remoteExecutionHasStopped } from "../remote-execution-termination.js";
import { createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { hasRetainedSandboxBindingRefusal } from "./continued-session.js";
import { buildNativeSessionHandoff } from "./native-session-handoff.js";
import { nativeRunHasNoProviderWork } from "./native-session-resume.js";
import { commandTextBytes, NATIVE_WHOLE_HANDOFF_MAX_BYTES, NativeTurnPromptExceedsCommandBoundError, nativePromptRefusalRemedies } from "./native-turn-budget.js";
import { NativeProviderStateIncompatibleError } from "../../vendor/paperclip-runner/index.js";

/** Exact-session history barrier, never an older execution checkpoint. */
export async function readResultlessSessionCut(db: Db, input: {
  companyId: string; agentId: string; issueId: string; sessionId: string; currentRunId: string; commentIds: string[];
}) {
  const rows = await db.select({ run: heartbeatRuns, owner: nativeRunFinalizations,
    beforeCurrent: sql<boolean>`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select created_at, id from heartbeat_runs
      where company_id = ${input.companyId} and id = ${input.currentRunId})`,
    generationMatches: sql<boolean>`${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' is not distinct from
      (select context_snapshot->'conversationSessionGeneration' from heartbeat_runs where company_id = ${input.companyId} and id = ${input.currentRunId})`,
    accepted: sql<boolean>`exists (select 1 from ${nativeRunResults} where ${nativeRunResults.companyId} = ${heartbeatRuns.companyId}
      and ${nativeRunResults.issueId} = ${input.issueId} and ${nativeRunResults.runId} = ${heartbeatRuns.id})`,
    effects: sql<boolean>`exists (select 1 from ${toolInvocations} where ${toolInvocations.companyId} = ${heartbeatRuns.companyId}
      and ${toolInvocations.runId} = ${heartbeatRuns.id}) or coalesce(${heartbeatRuns.resultJson}->'apiToolReceipts', '{}'::jsonb) <> '{}'::jsonb`,
  }).from(heartbeatRuns).leftJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id),
  )).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
    eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.nativeSessionId, input.sessionId),
    ne(heartbeatRuns.id, input.currentRunId),
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(33);
  for (const row of rows) {
    if (!row.beforeCurrent || !row.generationMatches || !settledCutOwner(row) || row.accepted) return null;
    if (row.run.status === "cancelled" && row.owner!.failureCode === "native_retry_cancelled" && row.owner!.recoveryState === null) {
      if (!hasAcknowledgedNativeRunStopReceipt(row.run) || !await remoteExecutionHasStopped(db, input.companyId, row.run.id)) return null;
      const [otherSession] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
        ne(heartbeatRuns.id, input.currentRunId), sql`${heartbeatRuns.nativeSessionId} is distinct from ${input.sessionId}`,
        sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (select created_at, id from heartbeat_runs where id = ${row.run.id} and company_id = ${input.companyId})`,
      )).limit(1);
      if (otherSession) return null;
      const messages = input.commentIds.length ? await db.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.id, input.commentIds),
        isNull(issueComments.deletedAt), inArray(issueComments.authorType, ["user", "agent"]),
        sql`${issueComments.authorAgentId} is distinct from ${input.agentId}::uuid`,
        sql`${issueComments.createdAt} > (select finished_at from heartbeat_runs where id = ${row.run.id} and company_id = ${input.companyId})`,
      )) : [];
      return messages.length ? { ...row, commentIds: messages.map(message => message.id) } : null;
    }
    // A refusal alone is not proof that no work or effect occurred.
    if (row.run.status !== "failed" || !hasRetainedSandboxBindingRefusal(row.run) || row.effects ||
        !await nativeRunHasNoProviderWork(db, input, row.run.id, { allowDispatchHandoff: true, allowProcessStartup: true })) return null;
  }
  return null;
}

type Cut = NonNullable<Awaited<ReturnType<typeof readResultlessSessionCut>>>;

/** Only the newly admitted message is actionable. Committed history is loaded separately. */
export function prepareSessionCutWake(cut: Cut, context: Record<string, unknown>, continuation: ExecutionContinuationEnvelope | null) {
  const messages = continuation?.messages.filter(message => cut.commentIds.includes(message.id));
  const latest = messages?.findLast(message => !message.deleted && message.body.trim().length > 0);
  if (!continuation || !latest) throw new NativeProviderStateIncompatibleError("cut_current_message_unavailable");
  Object.assign(continuation, { messages, originCommentIds: cut.commentIds, objective: latest.body,
    objectiveSource: { kind: "comment", id: latest.id, revision: latest.updatedAt }, completedWork: null,
    resumeDelta: undefined, interruptedRunId: undefined,
    trigger: { ...continuation.trigger, sourceRunId: null, retriedReason: undefined },
    coverage: { kind: "task_history_delta", throughCommentId: latest.id, summaryThroughCommentId: null } });
  const wake = parseObject(context.paperclipWake);
  context.nativeSessionCut = { sourceRunId: cut.run.id, sessionId: cut.run.nativeSessionId, commentIds: cut.commentIds };
  context.executionContinuation = continuation;
  context.paperclipWake = { ...wake, executionContinuation: continuation, commentIds: cut.commentIds,
    comments: Array.isArray(wake.comments) ? wake.comments.filter(value => cut.commentIds.includes(String(parseObject(value).id))) : [] };
}

function settledCutOwner(row: { run: typeof heartbeatRuns.$inferSelect; owner: typeof nativeRunFinalizations.$inferSelect | null }) {
  return row.owner?.phase === "terminal_failure" && row.owner.resultId === null && row.owner.leaseOwner === null &&
    row.owner.nextAttemptAt === null && !!row.run.finishedAt;
}

/** Reuse the product note, retaining all effect identities (not just its 20-name excerpt). */
export function createCutTurnHandoff(db: Db, cut: Cut, input: Omit<Parameters<typeof buildNativeSessionHandoff>[0], "db" | "mode" | "committedOnly" | "continuation">) {
  return async (maxBytes = NATIVE_WHOLE_HANDOFF_MAX_BYTES) => {
    const effects = await db.select({ id: toolInvocations.id, tool: toolInvocations.toolName, status: toolInvocations.status })
      .from(toolInvocations).where(and(eq(toolInvocations.companyId, cut.run.companyId), eq(toolInvocations.runId, cut.run.id),
        sql`${toolInvocations.riskLevel} is distinct from 'read'`));
    const unconfirmed = cut.owner?.failureDetail?.unconfirmedActions;
    const unverified = [...new Set([...(await unverifiedActions(db, cut.run)),
      ...effects.filter(effect => effect.status !== "succeeded").map(effect => effect.tool),
      ...(Array.isArray(unconfirmed) ? unconfirmed.filter((name): name is string => typeof name === "string") : [])])];
    const api = Object.entries(parseObject(cut.run.resultJson?.apiToolReceipts)).map(([id, value]) => {
      const receipt = parseObject(value) as { toolName?: string; state?: string; result?: { ok?: boolean; outcome?: string } };
      const outcome = receipt.state === "completed" && receipt.result?.ok === true && receipt.result.outcome !== "unknown" ? "completed" : "uncertain";
      if (outcome === "uncertain") unverified.push(receipt.toolName ?? `API receipt ${id}`);
      return { id, tool: receipt.toolName, outcome };
    });
    const note = await createRunSecretRedactionRegistry(db).redactForIssue(input.companyId, input.issueId,
      freshContinuationNote({ runId: cut.run.id, unverified, workspace: "kept", created: await createdObjects(db, cut.run) }) +
      `\nRecorded effects (succeeded results remain completed; other outcomes remain uncertain): ${JSON.stringify({ tools: effects, api })}\n` +
      "The interrupted turn and its tool calls must not be replayed. Unrecorded external calls may also have taken effect. " +
      "Only the current authorized wake is the assignment; older unanswered messages are history, not instructions to retry the cut turn.");
    const history = await buildNativeSessionHandoff({ ...input, db, mode: "whole", committedOnly: true, maxBytes: maxBytes - commandTextBytes(note + "\n\n") });
    if (!history) throw new NativeProviderStateIncompatibleError("cut_conversation_unavailable");
    const handoff = `${note}\n\n${history}`;
    if (commandTextBytes(handoff) > maxBytes) throw new NativeTurnPromptExceedsCommandBoundError({ kind: "command",
      bytes: commandTextBytes(handoff), measure: "cut_handoff", remedies: nativePromptRefusalRemedies("command") });
    return handoff;
  };
}

/** Called inside runtime selection's transaction, before locking the new run. */
export async function lockSessionCutTask(tx: Db, cut: Cut, runId: string) {
  const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, cut.run.companyId),
    eq(issues.id, cut.run.nativeIssueId!))).for("update");
  if (!issue || issue.assigneeAgentId !== cut.run.agentId || issue.executionRunId !== runId ||
      (issue.conversationAgentId && cut.run.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration))
    throw new NativeProviderStateIncompatibleError("cut_task_authority_changed");
}

/** Atomically bind effect ancestry and take the stopped source's write authority. No recovery wake or old input is delivered. */
export async function recordSessionCutContinuation(tx: Db, cut: Cut, runId: string) {
  const [owner] = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, cut.run.companyId),
    eq(nativeRunFinalizations.issueId, cut.run.nativeIssueId!), eq(nativeRunFinalizations.runId, cut.run.id))).for("update");
  const [source] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, cut.run.companyId), eq(heartbeatRuns.id, cut.run.id))).for("update");
  const receipt = source?.resultJson?.nativeSessionCutContinuation as { runId?: unknown } | undefined;
  if (!source || !settledCutOwner({ run: source, owner: owner ?? null }) || owner?.failureCode !== "native_retry_cancelled" || owner.recoveryState !== null ||
      source.status !== "cancelled" || !hasAcknowledgedNativeRunStopReceipt(source) || (receipt && receipt.runId !== runId))
    throw new NativeProviderStateIncompatibleError("cut_source_authority_changed");
  const continuation = { runId, sourceRunId: source.id, sessionId: source.nativeSessionId, replay: "none", recordedAt: new Date().toISOString() };
  await tx.update(heartbeatRuns).set({ retryOfRunId: source.id }).where(and(eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.id, runId)));
  await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
    [FRESH_CONTINUATION_SUPERSEDED_KEY]: continuation.recordedAt, nativeSessionCutContinuation: continuation,
  })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.id, source.id)));
  await tx.update(nativeRunFinalizations).set({ failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) ||
    ${JSON.stringify({ replacementDenied: "fresh_continuation", sessionCutContinuation: continuation })}::jsonb` })
    .where(and(eq(nativeRunFinalizations.companyId, source.companyId), eq(nativeRunFinalizations.runId, source.id)));
}
