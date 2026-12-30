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

// One key per current decision, including those outside the window of eight. A
// different provider projection must not spend the old projection's receipt.
type Credit = "new" | "settled" | "told" | { told: string };
type Ledger = Record<string, Credit>;
export type RecoverySnapshot = {
  all: string[];
  selected: string[];
  baseRunId?: string | null;
  previous?: { receipt: unknown; succeeded: boolean };
};
export type RecoveryForms = { bootstrap: Ledger; resume: Ledger; compact: boolean };
export type NativeWakeReceipt = {
  reason: string | null;
  before: Ledger;
  prepared?: RecoveryForms;
  sent?: "fresh" | "long" | "short";
};

function incomplete({ decision }: Outcomes[number]) {
  const data = parseObject(decision);
  return data.outcomeEvidenceOmitted === true || data.resultOmitted === true;
}

const digest = (value: unknown) => typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
function validLedger(value: unknown): value is Ledger {
  return !!value && typeof value === "object" && !Array.isArray(value) &&
    Object.entries(value).every(([key, credit]) => digest(key) && (credit === "new" || credit === "settled"
      || credit === "told" || digest(parseObject(credit).told)));
}

// A failed turn can carry earlier proof but cannot add to it. Only a new
// conversation discards that proof. Controls have no prepared task opening.
function knownRecoveries(receipt: unknown, succeeded: boolean): Ledger | undefined {
  const saved = parseObject(receipt);
  const { before, sent } = saved;
  if (!validLedger(before)) return undefined;
  if (!saved.prepared) return before;
  // Even a failed attempt may have opened a replacement. Without a receipt
  // we cannot attribute the earlier conversation's ledger to this one.
  if (sent !== "fresh" && sent !== "long" && sent !== "short") return undefined;
  if (!succeeded) return sent === "fresh" ? {} : before;
  const prepared = parseObject(saved.prepared);
  const shown = sent === "short" ? prepared.resume : prepared.bootstrap;
  if (typeof prepared.compact !== "boolean" || !validLedger(shown)) return undefined;
  const known = { ...before };
  // A long opening settles its entire snapshot. A resumed full framing with
  // delta history also has the long renderer's bounded evidence section.
  if (sent !== "short" || !prepared.compact) {
    for (const key of Object.keys(known)) {
      if (sent === "fresh" || known[key] === "new") known[key] = "settled";
    }
  }
  return Object.assign(known, shown);
}

export function recoveryPlan(snapshot: RecoverySnapshot | undefined, base: { id: string; submitted: boolean } | null, outcomes: Outcomes) {
  // turn.started can establish the generation without proving acceptance.
  // In that case retain the ledger before that run, never the opening it attempted.
  const previous = base && snapshot?.baseRunId === base.id ? snapshot.previous : undefined;
  const prior = previous && knownRecoveries(previous.receipt, previous.succeeded && base?.submitted === true);
  const before: Ledger = {};
  const missing = new Set<string>();
  for (const key of snapshot?.all ?? []) {
    before[key] = prior?.[key] ?? "new";
    if (before[key] === "new") missing.add(key);
  }

  const required: Outcomes = [], waiting: Outcomes = [];
  const byProjection = new Map<string, string>();
  // The selected keys follow the same order as the bounded snapshot, even
  // when a decision itself had to be replaced by a reference.
  const aligned = outcomes.length === (snapshot?.selected.length ?? 0);
  if (snapshot && aligned) outcomes.forEach((entry, index) => {
    if (incomplete(entry)) return;
    const key = snapshot.selected[index]!;
    const revision = nativeSha256(entry);
    byProjection.set(revision, key);
    missing.delete(key);
    const credit = before[key];
    if (credit === "new") required.push(entry);
    else {
      const told = credit === "told" ? key : typeof credit === "object" ? credit.told : undefined;
      if (told !== revision) waiting.push(entry);
    }
  });
  const reason = !aligned || (!prior && snapshot?.all.length) ? "recovery_unproven"
    : missing.size ? "recovery_too_large" : null;

  // Only whole entries in this particular rendering add proof. In particular
  // the short turn may defer some or all of the waiting list for space.
  const proof = (shown: Outcomes = []) => {
    const told: Ledger = {};
    for (const entry of shown) {
      if (incomplete(entry)) continue;
      const revision = nativeSha256(entry), key = byProjection.get(revision);
      if (key) told[key] = key === revision ? "told" : { told: revision };
    }
    return told;
  };
  return { before, required, waiting, reason, proof };
}
export type RecoveryPlan = ReturnType<typeof recoveryPlan>;

// The whole best-effort write, including pool acquisition, shares one budget.
// Leave scheduling room inside the one-second end-to-end limit.
const DELIVERY_BUDGET_MS = 900;

export async function recordRecoveryDelivery(db: Db, binding: { companyId: string; runId: string }, form: "fresh" | "long" | "short") {
  const deadline = performance.now() + DELIVERY_BUDGET_MS;
  let expired = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<void>(resolve => {
    timer = setTimeout(() => { expired = true; resolve(); }, DELIVERY_BUDGET_MS);
    timer.unref?.();
  });
  try {
    await Promise.race([timeout, db.transaction(async tx => {
      // A queued transaction can acquire its connection after the caller has
      // moved on. Never start its update then, or extend a tighter DB limit.
      const remaining = Math.floor(deadline - performance.now());
      if (expired || remaining <= 0) return;
      await tx.execute(sql`select set_config('statement_timeout', least(${remaining}::int,
        (select nullif(setting::int, 0) from pg_settings where name = 'statement_timeout'))::text, true)`);
      if (expired || performance.now() >= deadline) return;
      // Patch only this run's note on the current row, not a saved profile.
      await tx.update(heartbeatRuns).set({
        runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeWake,sent}', to_jsonb(${form}::text))`,
      }).where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId),
        sql`${heartbeatRuns.runnerProfileJson} #> '{nativeWake,prepared}' is not null`,
        sql`${heartbeatRuns.runnerProfileJson} #> '{nativeWake,sent}' is null`));
      if (expired || performance.now() >= deadline) tx.rollback();
    })]);
  } finally {
    clearTimeout(timer);
  }
}
