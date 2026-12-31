// Fork: a Pi turn can fail while its Runner lives, and without an error of the model's provider: Pi itself ends, or Pi's driver
// fails the turn because the history store did not confirm it. Both say so in the run's events only. This reads the reason from
// those events in the driver's own closed forms, and puts it into words for the person and for the task's next run.

import { constants } from "node:os";

export interface NativePiTurnFailure {
  /** `ended`: Pi's program ended. `history`: the history store did not confirm the turn. */
  kind: "ended" | "history";
  /** The Runner restored the conversation after the driver process exited. */
  driver?: true;
  /** The exit code or signal, or the driver's reason. Null when it named none. */
  reason: string | null;
  /** Labels of the tool calls that were open when Pi ended, never their arguments or output. */
  toolCalls: string[];
  /** Includes unnamed calls, with the same bound as a lost Runner. */
  openCalls: number;
  openCallsExact?: boolean;
  confirmedOpenCalls?: number;
  observedAt: string;
}

// A bounded, colon-separated driver code, never a single word (which could itself be a command).
const HISTORY_REASON = /^[a-z][a-z0-9]*(?:_[a-z0-9]+)*(?::[a-z][a-z0-9]*(?:_[a-z0-9]+)*){1,3}$/;
function howEnded(value: unknown): string | null {
  return typeof value === "string" && (/^exit code \d{1,3}$/.test(value) || Object.hasOwn(constants.signals, value)) ? value : null;
}
const DRIVER_ENDED = /^Pi exited unexpectedly \((\d{1,3}|SIG[A-Z0-9]{2,10})\)$/;

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

const matching = (value: unknown, form: RegExp) => typeof value === "string" && value.length <= 120 && form.test(value) ? value : null;

// A decision can keep its reason but lose its retry effect (for example a handoff to a person).
// The committer saves this effect and its wake atomically or rolls the decision back. Read the
// applied decision, not the proposal. Never wait for dispatch: a later Stop can retire the wake.
export function piRetryOutcome(decision: { applicationState: string; reasonCode: string; decisionJson: unknown },
  agentId: string, chat: boolean) {
  if (decision.applicationState !== "applied") return null;
  if (decision.reasonCode === "native_run_failed_continuation_exhausted") return chat ? "chat_exhausted" : "exhausted";
  const effects = record(decision.decisionJson).effects;
  return decision.reasonCode === "run_failed_partial_evidence_preserved" && Array.isArray(effects)
    && effects.some(effect => effect?.kind === "schedule_retry" && effect.cause === "native_run_failed" && effect.agentId === agentId)
    ? "scheduled" : null;
}

const PI_ENDED = "Pi, the program that runs the agent, ended in the middle of the turn";
const DRIVER_FOR = "The driver for ";
const HISTORY_UNVERIFIED = "The history store did not confirm this turn, so the turn was ended";
const SCHEDULED = " Paperclip scheduled one automatic retry.";
const EXHAUSTED = " Paperclip does not try again by itself, because this was already its second try. The saved work is kept. ";
const TASK_EXHAUSTED = EXHAUSTED + "Check the run, then Retry the task.";
const CHAT_EXHAUSTED = EXHAUSTED + "Check the run, then try again in the chat.";

/** The continuation document and session handoff can copy the stored error into a prompt. */
export function withoutPiRetryNote(error: string | null): string | null {
  if (!error || ![PI_ENDED, DRIVER_FOR + PI_ENDED, HISTORY_UNVERIFIED].some(text => error.startsWith(text))) return error;
  const note = [SCHEDULED, TASK_EXHAUSTED, CHAT_EXHAUSTED].find(text => error.endsWith(text));
  return note ? error.slice(0, -note.length) : error;
}

/** For the stored run error only. The next prompt and retry summary still use the original explanation. */
export function piRetryNote(result: { finalizationReasonCode?: unknown; nativePiRetryOutcome?: unknown }): string {
  const outcome = result.nativePiRetryOutcome;
  if (result.finalizationReasonCode === "run_failed_partial_evidence_preserved" && outcome === "scheduled")
    return SCHEDULED;
  if (result.finalizationReasonCode !== "native_run_failed_continuation_exhausted"
    || (outcome !== "exhausted" && outcome !== "chat_exhausted")) return "";
  return outcome === "chat_exhausted" ? CHAT_EXHAUSTED : TASK_EXHAUSTED;
}

/** The Runner's report that Pi's process ended, or the error Pi's driver gave the failed turn; null for anything else. */
export function readNativePiTurnFailure(event: { eventType: string; payload: unknown }): Pick<NativePiTurnFailure, "kind" | "reason"> | null {
  const payload = record(event.payload);
  if (event.eventType === "harness.diagnostic") {
    if (payload.code !== "provider_process_exited" || payload.provider !== "pi_rpc") return null;
    // Runner reports a numeric signal; the driver reports its name.
    const signal = typeof payload.signal === "number"
      ? Object.entries(constants.signals).find(([, number]) => number === payload.signal)?.[0] : payload.signal;
    return { kind: "ended", reason: howEnded(signal)
      ?? (Number.isInteger(payload.exitCode) ? howEnded(`exit code ${payload.exitCode}`) : null) };
  }
  if (event.eventType !== "turn.failed") return null;
  const error = record(payload.error);
  if (error.code === "pi_history_unverified") return { kind: "history", reason: matching(error.why, HISTORY_REASON) };
  const how = typeof error.message === "string" && error.message.length <= 64 ? DRIVER_ENDED.exec(error.message)?.[1] : undefined;
  const reason = how && howEnded(/^\d/.test(how) ? `exit code ${how}` : how);
  return reason ? { kind: "ended", reason } : null;
}

/**
 * Ours: only the words change. The failure code stays the ordinary one, so the task's usual automatic continuation still applies.
 * `during` names the open tool calls, as `nativeOpenToolCallsText` puts them.
 */
export function describeNativePiTurnFailure(evidence: unknown, { during, check }: { during: string; check: string }): string | null {
  const { kind, reason, driver } = record(evidence);
  if (kind === "history") {
    const why = matching(reason, HISTORY_REASON);
    return `${HISTORY_UNVERIFIED}${why ? ` (${why})` : ""}${during}. `
      + `The conversation was kept, but the turn did not finish. C${check.slice(1)}, then go on from there.`;
  }
  if (kind !== "ended") return null;
  const how = howEnded(reason);
  return `${driver === true ? DRIVER_FOR : ""}${PI_ENDED}${how ? ` (${how})` : ""}${during}. `
    + "That turn did not finish, so its work may be incomplete. "
    + `Before you run the same thing again, ${check}. `
    + "If it was a large script, split it into smaller ones.";
}
