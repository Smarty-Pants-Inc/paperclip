import { readFileSync } from "node:fs";
import { and, eq, inArray, sql } from "drizzle-orm";
import { agents, completionContracts, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunResults, type Db } from "@paperclipai/db";
import { validatePrpStructuredRunResult, type PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import { issueService } from "../issues.js";
import { redactNativeReplyText } from "../../redaction.js";
import { redactRegisteredSecretValues, registeredSecretValuesForRuns } from "../run-secret-redaction.js";
import { resolveChatRunPresentationAuthorizationReason } from "../chat-run-publications.js";
import { nativeInFlightTerminalIs } from "./native-accepted-outcome.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { canonicalJson } from "./lost-box-held-result.js";
import type { NativeRunStoreBinding } from "./native-run-coordinator-store.js";

/**
 * A held-result cut's filed result, completed under the continuation. The cut run's controller filed the proposal (proven twice from the kept original) and the Runner's own
 * recovered terminal said the turn completed and succeeded; the continuation runs no turn, so that proposal and that terminal are COMPLETED UNDER THE CONTINUATION through the
 * ordinary door (the coordinator store's completeRun: the same validation against the continuation's own completion contract, the same finalization, the same assessment). Nothing is
 * invented: a contract that does not match, a terminal that was not recovered, or a result already completed differently refuses, and the caller falls back to the ordinary recovery.
 */
export const LOST_BOX_RECOVERED_RESULT_EVENT = "lost_box.result_recovered";

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The Runner's recovered run.terminal as the event log kept it (its body), or null when none was kept or more than one was. */
export function recoveredTerminalFromEventsLog(eventsFile: string, ownerRunId: string): PrpTerminalState | null {
  let text: string;
  try { text = readFileSync(eventsFile, "utf8"); } catch { return null; }
  const terminals: Record<string, unknown>[] = [];
  for (const line of text.split("\n")) {
    if (!line.trim()) continue;
    try {
      const frame = record(record(record(JSON.parse(line)).envelope).payload);
      if (frame.eventType === "run.terminal" && frame.runId === ownerRunId) terminals.push(record(frame.payload));
    } catch { /* a torn line is not an event */ }
  }
  return terminals.length === 1 ? terminals[0] as unknown as PrpTerminalState : null;
}

function criterionIds(contractJson: unknown): string[] | null {
  const criteria = record(contractJson).criteria;
  if (!Array.isArray(criteria)) return null;
  const ids = criteria.map(criterion => record(criterion).id);
  return ids.every(id => typeof id === "string" && id.length > 0) ? ids as string[] : null;
}

/** The continuation's own store binding, from its own run, issue and completion contract rows. */
export async function continuationStoreBinding(db: Db, input: { companyId: string; issueId: string; runId: string; agentId: string; normalizedSessionId: string; runnerSourceInstanceId: string }):
  Promise<NativeRunStoreBinding | null> {
  const [row] = await db.select({ run: heartbeatRuns, contract: completionContracts }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.id, heartbeatRuns.nativeIssueId), eq(issues.companyId, heartbeatRuns.companyId)))
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .innerJoin(completionContracts, and(eq(completionContracts.id, heartbeatRuns.completionContractId), eq(completionContracts.companyId, heartbeatRuns.companyId),
      eq(completionContracts.issueId, heartbeatRuns.nativeIssueId)))
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      eq(heartbeatRuns.runtimeMode, "native"))).limit(1);
  const ids = row ? criterionIds(row.contract.contractJson) : null;
  if (!row || !row.run.completionContractId || !row.run.completionContractSha256 || row.contract.canonicalSha256 !== row.run.completionContractSha256 || !ids) return null;
  return { companyId: input.companyId, issueId: input.issueId, runId: input.runId, agentId: input.agentId, normalizedSessionId: input.normalizedSessionId,
    runnerSourceInstanceId: input.runnerSourceInstanceId, completionContractId: row.run.completionContractId, completionContractSha256: row.run.completionContractSha256,
    completionContractRevision: String(row.contract.revision), completionContractCriterionIds: ids };
}

export type RecoveredResultOutcome = { ok: true; disposition: "committed" | "duplicate" } | { ok: false; reason: string };

/** The control plane this continuation's own run accepts its results through (the executor's PaperclipControlPlanePort for this run: the owner fences of its ownership are its own). */
export interface RecoveredResultControlPlane {
  completeRun(value: { result: never; terminal: PrpTerminalState; turnId?: string | null; callerDedupeKey?: string }, options?: { signal: AbortSignal; inResultTransaction?: (tx: Db) => Promise<void> }): Promise<void>;
}

/**
 * Complete the filed proposal under the continuation, through the continuation's OWN control plane (the same validation, the same owner fence, the same finalization row as a turn's
 * result), and in the SAME transaction write where the result came from (a run event and a result-record merge) and post the filed reply (masked, once, keyed by the owner): all three
 * commit together or none does, so a restart can never leave an accepted result without its reply. Idempotent per owner (the dedupe key is the owner's). The owner's own run stays failed.
 */
export async function completeRecoveredHeldResult(db: Db, input: { controlPlane: RecoveredResultControlPlane; binding: NativeRunStoreBinding; ownerRunId: string; custodyDirectory: string;
  proposal: Record<string, unknown>; proposalSha256: string; terminal: PrpTerminalState; replySha256: string; replyText: string; signal?: AbortSignal }): Promise<RecoveredResultOutcome> {
  const key = `lost-box-recovered:${input.ownerRunId}`;
  const [before] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(eq(nativeRunResults.runId, input.binding.runId), eq(nativeRunResults.callerDedupeKey, key))).limit(1);
  const provenance = { recoveredFromRunId: input.ownerRunId, custodyDirectory: input.custodyDirectory, proposalSha256: input.proposalSha256, replySha256: input.replySha256 };
  try {
    await input.controlPlane.completeRun({ result: input.proposal as never, terminal: input.terminal, turnId: null, callerDedupeKey: key }, { signal: input.signal ?? new AbortController().signal,
      inResultTransaction: async tx => {
        const [run] = await tx.select({ next: heartbeatRuns.nextEventSeq }).from(heartbeatRuns).where(eq(heartbeatRuns.id, input.binding.runId)).for("update");
        const [existing] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, input.binding.companyId),
          eq(heartbeatRunEvents.runId, input.binding.runId), eq(heartbeatRunEvents.eventType, LOST_BOX_RECOVERED_RESULT_EVENT))).limit(1);
        if (!existing) {
          await tx.insert(heartbeatRunEvents).values({ companyId: input.binding.companyId, runId: input.binding.runId, agentId: input.binding.agentId, seq: run?.next ?? 1,
            eventType: LOST_BOX_RECOVERED_RESULT_EVENT, stream: "system", level: "info", message: "The result the earlier run had already filed was completed here; no turn ran.", payload: provenance as never });
          await tx.update(heartbeatRuns).set({ nextEventSeq: (run?.next ?? 1) + 1,
            resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ lostBoxRecoveredFrom: provenance })}::jsonb` }).where(eq(heartbeatRuns.id, input.binding.runId));
        }
        await postRecoveredReplyWithin(tx, { companyId: input.binding.companyId, issueId: input.binding.issueId, agentId: input.binding.agentId, runId: input.binding.runId,
          ownerRunId: input.ownerRunId, text: input.replyText });
      } });
  } catch (error) {
    return { ok: false, reason: error instanceof Error ? error.message : "native_result_not_committed" };
  }
  return { ok: true, disposition: before ? "duplicate" : "committed" };
}

/**
 * The filed final reply, posted ONCE as the agent's own comment on the continuation (the reply the cut run wrote and never delivered), the way the finalizer posts a run's reply
 * (the same authorization reasoning for a chat origin), keyed by the owner so a second call returns the first comment. The text is the one proven from the kept original, masked as
 * every reply the server writes from a run's text is (the kept Pi text is raw). Runs inside the caller's transaction.
 */
export async function postRecoveredReplyWithin(tx: Db, input: { companyId: string; issueId: string; agentId: string; runId: string; ownerRunId: string; text: string }): Promise<{ commentId: string; posted: boolean }> {
  const key = `lost-box-recovered:${input.ownerRunId}`;
  const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    eq(issueComments.authorAgentId, input.agentId), eq(issueComments.clientRequestId, key))).limit(1);
  if (existing) return { commentId: existing.id, posted: false };
  const authorizationReason = await resolveChatRunPresentationAuthorizationReason(tx, { companyId: input.companyId, issueId: input.issueId, runId: input.runId });
  const comment = await issueService(tx).addComment(input.issueId, redactNativeReplyText(input.text), { agentId: input.agentId, runId: input.runId },
    { authorizationReason, completionReply: true, clientRequestId: key }, tx);
  if (comment.clientRequestId !== key || comment.authorAgentId !== input.agentId || comment.createdByRunId !== input.runId) throw new Error("lost_box_recovered_reply_not_posted_exactly");
  return { commentId: comment.id, posted: true };
}

export function postRecoveredReply(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string; ownerRunId: string; text: string }): Promise<{ commentId: string; posted: boolean }> {
  return db.transaction(tx => postRecoveredReplyWithin(tx as unknown as Db, input));
}

const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((item): item is string => typeof item === "string" && item.length > 0) : [];

/**
 * What a run took in as its input, ORDERED and bound to each message's REVISION: every message id it carries (its queued comments, its wake comments, its envelope's origin comments and
 * messages, its first-turn queued input, what its sent prompt delivered), in that order without repeats, each with the revision (the message's updatedAt, or the revision its delivered record
 * kept) and whether it was deleted; and the person's answers to questions it was given. A queued edit keeps its comment id, so ids alone never say that the edit was answered.
 */
function runInputs(run: { id: string; contextSnapshot: unknown; runnerProfileJson?: unknown; startedAt?: Date | null }) {
  const context = record(run.contextSnapshot), envelope = record(record(context.paperclipWake).executionContinuation);
  const messages = (Array.isArray(envelope.messages) ? envelope.messages : []).map(record);
  const byId = new Map(messages.filter(message => typeof message.id === "string").map(message => [message.id as string, message]));
  const delivered = record(record(run.runnerProfileJson).nativeDeliveredContinuationMessages);
  const receipt = readFirstTurnQueuedInputReceipt(run);
  const ids = [...new Set([...queuedCommentIdsFromRunContext(run.contextSnapshot), ...strings(context.wakeCommentIds), ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : []),
    ...strings(envelope.originCommentIds), ...messages.map(message => message.id).filter((id): id is string => typeof id === "string"),
    ...(receipt?.commentIds ?? []), ...Object.keys(delivered)])];
  const ordered = ids.map(id => [id, byId.get(id)?.updatedAt ?? delivered[id] ?? null, byId.get(id)?.deleted === true] as [string, unknown, boolean]);
  const execution = record(record(run.runnerProfileJson).nativeExecutionInput);
  const hasExecution = Object.keys(execution).length > 0;
  // When no envelope or delivered record names a message's revision (a chat task has no envelope), the only bound is when the run took its input in: its first-turn claim, or its start.
  const tookInputAt = receipt?.claimedAt ? Date.parse(receipt.claimedAt) : run.startedAt ? run.startedAt.getTime() : Number.NaN;
  return { orderedKey: JSON.stringify(ordered), ordered, answers: canonicalJson(execution.interactionResponses ?? null), hasExecution, tookInputAt };
}

const contractShape = (contractJson: unknown) => JSON.stringify({ objective: record(contractJson).objective ?? null,
  criteria: (Array.isArray(record(contractJson).criteria) ? record(contractJson).criteria as unknown[] : []).map(criterion => ({ id: record(criterion).id ?? null, requirement: record(criterion).requirement ?? null })) });

/**
 * A held result answers the messages and the requirements the cut run had, and nothing else. The filed reply was written for the cut run's inputs: a continuation that carries a message the
 * cut run never received would have it answered by an older reply (and one that carries fewer is not the same inputs), and a continuation whose contract has other requirements under the same criterion ids would accept a result written
 * for different ones (the ids are not what binds; the requirements are). Either way the held path is refused (null = it binds) and the ordinary recovery runs; the newer message stays queued.
 */
export async function heldResultAnswersOwnerInputs(db: Pick<Db, "select">, input: { companyId: string; ownerRunId: string; runId: string }): Promise<"held_result_inputs_differ" | "held_result_inputs_unproven" | "held_result_contract_differs" | null> {
  const runs = await db.select({ run: heartbeatRuns, contract: completionContracts }).from(heartbeatRuns)
    .leftJoin(completionContracts, and(eq(completionContracts.id, heartbeatRuns.completionContractId), eq(completionContracts.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), sql`${heartbeatRuns.id} in (${input.ownerRunId}, ${input.runId})`));
  const owner = runs.find(row => row.run.id === input.ownerRunId), kept = runs.find(row => row.run.id === input.runId);
  if (!owner || !kept) return "held_result_inputs_differ";
  // The SAME inputs, in the same order, at the same revisions, with the same human answers: the filed reply was written for exactly those. Any difference (a message the cut run never saw, one fewer, an
  // edit, a reversal, another answer) refuses the held path; the ordinary recovery runs and delivers every owed message. Missing evidence refuses too: a run whose executed input is not recorded, a
  // message that no longer exists, a revision that cannot be placed.
  const ownerInputs = runInputs(owner.run), keptInputs = runInputs(kept.run);
  if (!ownerInputs.hasExecution || !keptInputs.hasExecution) return "held_result_inputs_unproven";
  if (ownerInputs.orderedKey !== keptInputs.orderedKey || ownerInputs.answers !== keptInputs.answers) return "held_result_inputs_differ";
  // Every message, as it is NOW (this runs under the task and run locks): not deleted, and not edited after the cut run took it in. The revision the cut run kept is compared exactly; with none, the
  // message must not have changed after the cut run's own claim of its input (a chat task has no envelope to carry the revision).
  const rows = ownerInputs.ordered.length === 0 ? [] : await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt, deletedAt: issueComments.deletedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, input.companyId), inArray(issueComments.id, ownerInputs.ordered.map(([id]) => id))));
  const current = new Map(rows.map(row => [row.id, row]));
  for (const [id, revision] of ownerInputs.ordered) {
    const row = current.get(id);
    if (!row) return "held_result_inputs_unproven";
    if (row.deletedAt) return "held_result_inputs_differ";
    if (typeof revision === "string") {
      const kept = Date.parse(revision);
      if (!Number.isFinite(kept)) return "held_result_inputs_unproven";
      if (row.updatedAt.getTime() !== kept) return "held_result_inputs_differ";
    } else {
      if (!Number.isFinite(ownerInputs.tookInputAt)) return "held_result_inputs_unproven";
      if (row.updatedAt.getTime() > ownerInputs.tookInputAt) return "held_result_inputs_differ";
    }
  }
  if (!owner.contract || !kept.contract || contractShape(owner.contract.contractJson) !== contractShape(kept.contract.contractJson)) return "held_result_contract_differs";
  return null;
}

/**
 * The filed reply, masked BEFORE any shape rule with the values of BOTH runs: a value registered on the cut run (a tool value, an output secret) travels by that run's id only, and the
 * continuation's own masks do not know it. Then the continuation's own redactor (its secrets, its identity key). A registry that cannot be read throws: the caller withholds the reply.
 */
export async function maskHeldReply(db: Db, input: { companyId: string; runIds: readonly string[]; text: string; redactRunText: (text: string) => string }): Promise<string> {
  const values = [...(await registeredSecretValuesForRuns(db, input.companyId, input.runIds)).values()].flat();
  return input.redactRunText(redactRegisteredSecretValues(input.text, values));
}

/**
 * Whether the filed proposal (its summary, its evidence, every string in it) holds a value the CUT run registered. The continuation's control plane masks a result with the continuation's own values
 * only, so a value only the cut run knew would be stored, and served, in clear. The proposal is proven byte for byte against the kept original, so it is not rewritten: the held path refuses (the
 * ordinary recovery runs). A registry that cannot be read throws, and the caller refuses too.
 */
export async function heldProposalHoldsOwnerValue(db: Db, input: { companyId: string; ownerRunId: string; proposal: Record<string, unknown> }): Promise<boolean> {
  const values = (await registeredSecretValuesForRuns(db, input.companyId, [input.ownerRunId])).get(input.ownerRunId) ?? [];
  if (values.length === 0) return false;
  return JSON.stringify(redactRegisteredSecretValues(input.proposal, values)) !== JSON.stringify(input.proposal);
}

/** The refusals the store would raise, asked BEFORE anything is attached or suspended, so a result that cannot be completed under this continuation falls back to the ordinary recovery
 * with nothing half done: the proposal is a result, it reports this continuation's contract revision and criteria, and it agrees with the terminal's disposition. */
export function checkRecoveredCompletion(binding: NativeRunStoreBinding, proposal: Record<string, unknown>, terminal: PrpTerminalState): string | null {
  const validated = validatePrpStructuredRunResult(proposal);
  if (!validated.ok) return "native_result_schema_invalid";
  const claim = validated.result.completionClaim;
  const ids = claim.criteria.map((criterion: { criterionId: string }) => criterion.criterionId);
  if (claim.contractRevision !== binding.completionContractRevision || ids.length !== binding.completionContractCriterionIds.length
    || ids.some((id: string, index: number) => id !== binding.completionContractCriterionIds[index])) return "native_result_completion_contract_mismatch";
  if (validated.result.reportedWorkDisposition !== terminal.reportedWorkDisposition) return "native_result_terminal_disposition_mismatch";
  return nativeInFlightTerminalIs(terminal, { run: "succeeded", turn: "completed", disposition: validated.result.reportedWorkDisposition }) ? null : "native_result_terminal_not_succeeded";
}
