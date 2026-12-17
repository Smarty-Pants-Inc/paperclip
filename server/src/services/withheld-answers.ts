import type { Db } from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { PROVIDER_INPUT_ID_HOLDS_VALUE, providerInputRedactor } from "./provider-input-redaction.js";
import { failRefusedWakeAnswers } from "./question-response-delivery.js";

/** The marker a continuation carries in place of answers it leaves out. Fixed text: no id, no value. */
export const WITHHELD_ANSWER_NOTE = "An answer was withheld: one of its question or choice ids holds one of this task's "
  + "secret values, so it cannot be sent. The person was asked to send it as a plain message.";

/**
 * Ours: a task's continuation carries every answered card of the task (humanResponses, interactionOutcomes), and a card's
 * question and choice ids are sent as they are, never rewritten. When one of them holds a value registered for the task
 * (provider-input-redaction.ts refuses it), sending the continuation would refuse every later run of the task, forever,
 * whatever the person sends. So the continuation leaves that card's answer out and carries a fixed marker instead, with no
 * id and no value, and the task keeps running. The answers this run was carrying to the agent (its wake deliveries for
 * those cards) were not sent: they fail and the person is told once to send the answer as a plain message. An answer that
 * was sent earlier and whose id holds a value registered since is only left out: it was sent.
 */
export async function withholdUnsendableAnswers(db: Db, continuation: ExecutionContinuationEnvelope | null,
  scope: { companyId: string; issueId: string; runId: string }): Promise<ExecutionContinuationEnvelope | null> {
  if (!continuation || (!continuation.humanResponses?.length && !continuation.interactionOutcomes?.length)) return continuation;
  const mask = await providerInputRedactor(db, scope);
  if (mask.values.length === 0) return continuation;
  const withheld = new Set<string>();
  let left = 0;
  const sendable = (entry: { id: string }) => {
    try {
      mask(entry);
      return true;
    } catch (error) {
      if (!(error instanceof Error) || error.message !== PROVIDER_INPUT_ID_HOLDS_VALUE) throw error;
      withheld.add(entry.id);
      left += 1;
      return false;
    }
  };
  const humanResponses = continuation.humanResponses?.filter(sendable);
  const interactionOutcomes = continuation.interactionOutcomes.filter(sendable);
  if (left === 0) return continuation;
  await failRefusedWakeAnswers(db, { companyId: scope.companyId, issueId: scope.issueId, runId: scope.runId,
    errorCode: PROVIDER_INPUT_ID_HOLDS_VALUE, interactionIds: [...withheld] });
  return { ...continuation, ...(humanResponses ? { humanResponses } : {}), interactionOutcomes,
    withheldAnswers: { count: withheld.size, note: WITHHELD_ANSWER_NOTE } };
}
