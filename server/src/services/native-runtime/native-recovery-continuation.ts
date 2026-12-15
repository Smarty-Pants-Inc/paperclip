import type { NativeStatusDecision } from "./status-arbiter.js";

export const NATIVE_RECOVERY_CONTINUATION_CODE = "native_recovery_continuation";
export const NATIVE_RECOVERY_MAX_CONTINUATIONS = 1;
export const NATIVE_RECOVERY_CONTINUATION_DELAY_MS = 30_000;
export const NATIVE_RECOVERY_CONTINUATION_MESSAGE = "The task stayed open with an action for the agent. Paperclip continues the task once.";

/**
 * A decision's record_recovery asks the run's own agent to act, but the note it writes is shaped as this run's
 * finalization-retry notice, which the same committed finalization resolves (native-recovery-notices.ts), so nobody is
 * told. Deliver it instead: continue the agent once with the next action as its instruction. A person's Stop or pause
 * ends the turn, never the task, and starts no turn: no continuation. With the continuation spent, a person gets the
 * task with the action to take.
 */
export function deliverNativeRecovery(decision: NativeStatusDecision, delivery: "continue" | "stopped" | "spent"): NativeStatusDecision {
  const recovery = decision.effects.find(effect => effect.kind === "record_recovery");
  if (!recovery || recovery.kind !== "record_recovery") return decision;
  if (delivery === "stopped") return { ...decision, effects: decision.effects.filter(effect => effect.kind !== "record_recovery") };
  if (delivery === "continue") return { ...decision, effects: decision.effects.map(effect => effect.kind === "record_recovery"
    ? { kind: "schedule_retry", cause: NATIVE_RECOVERY_CONTINUATION_CODE, summary: effect.nextAction, agentId: effect.agentId } : effect) };
  const action = recovery.personAction ?? recovery.nextAction;
  return { ...decision, statusAction: "blocked", toStatus: "blocked", unblockDescriptor: { owner: "board", action },
    effects: [{ kind: "bind_blocker", owner: "board", action }] };
}
