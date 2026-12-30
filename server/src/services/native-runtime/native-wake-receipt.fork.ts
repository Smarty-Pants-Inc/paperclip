import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { parseObject } from "@paperclipai/adapter-utils/server-utils";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { nativeSha256 } from "./canonical.js";

// A restored input can outlive the code which classified it. Only these labels, never
// a wake reason or other text from that input, can go in a long-wake event.
const reasons = new Set([
  "review_request", "planning_turn", "last_turn_cut", "previous_run_sent_no_turn",
  "previous_run_recorded_no_assignment", "assignment_changed", "previous_input_unreadable",
  "delta_of_another_run", "no_delta", "agent_files_notice", "attachments", "comments_left_out",
  "plan_feedback", "chat_updates", "external_chat", "recovery", "interrupted_run",
  "external_chat_binding", "external_chat_answer", "task_watchdog", "liveness_continuation",
  "tree_hold", "skill_test", "execution_stage", "agent_message", "document_feedback", "stall",
  "answer_not_verified", "nothing_new", "too_large", "history_not_accounted",
  "recovery_unproven", "recovery_too_large", "wake_details",
]);

export function longWakeLabel(value: unknown) {
  return typeof value === "string" && reasons.has(value) ? value : "unknown";
}

type Outcomes = NonNullable<ExecutionContinuationEnvelope["recoveryOutcomes"]>;

export function incompleteDecision({ decision }: Outcomes[number]) {
  const data = parseObject(decision);
  return data.outcomeEvidenceOmitted === true || data.resultOmitted === true;
}

// Include the action id AND decision: a correction under the same id is new evidence.
// Hash the provider projection, never compare timestamps or infer delivery from a snapshot.
export function recoveryRevisions(outcomes: Outcomes = []) {
  return outcomes.filter(entry => !incompleteDecision(entry)).map(nativeSha256);
}

export type RecoveryForms = { bootstrap: string[]; resume: string[] };
export type NativeWakeReceipt = {
  reason: string | null;
  prepared?: RecoveryForms;
  delivered: string[] | null;
};

export function knownRecoveries(receipt: unknown): string[] | undefined {
  const revisions = parseObject(receipt).delivered;
  return Array.isArray(revisions) && revisions.every(value => typeof value === "string" && /^[a-f0-9]{64}$/.test(value))
    ? revisions : undefined;
}

// Only the opening the Runner actually sent counts. If this write is lost, the next
// turn sees null (unknown), not the prepared list. Acceptance is checked separately.
export async function recordRecoveryDelivery(db: Db, binding: { companyId: string; runId: string }, form: "bootstrap" | "resume") {
  await db.update(heartbeatRuns).set({
    runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWake,delivered}',
      ${heartbeatRuns.runnerProfileJson} #> array['nativeWake','prepared',${form}::text])`,
  }).where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId),
    sql`jsonb_typeof(${heartbeatRuns.runnerProfileJson} #> array['nativeWake','prepared',${form}::text]) = 'array'`));
}
