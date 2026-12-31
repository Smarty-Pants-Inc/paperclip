// Fork: the agent's program can end by itself in the middle of a turn. The Runner records that end (provider_process_exited), opens the
// conversation again and reads there that the turn failed, sometimes without a cause. Then the end of the program is the cause.
const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const SIGNAL = /^SIG[A-Z0-9]{1,12}$/;

export interface AgentProgramEndedEvidence { exitCode: number | null; signal: string | number | null; /** It wrote nothing to its error output. */ silent: boolean; observedAt: string }

/** The newest end of the program, for as long as the turn in which it ended is the last one. */
export function createAgentProgramEndObservation() {
  let ended: AgentProgramEndedEvidence | null = null, turn: string | null = null, open = false;
  return {
    observe(event: { eventType: string; turnId?: string | null; payload: unknown }): void {
      const payload = record(event.payload);
      if (event.eventType === "turn.started") {
        // A turn can report its start more than once. Another turn leaves the end behind, also when nothing told how the last one went.
        const id = event.turnId ?? null;
        if (!open || id !== turn) ended = null;
        turn = id;
        open = true;
      } else if (event.eventType === "turn.completed" || event.eventType === "turn.cancelled" || event.eventType === "turn.interrupted") {
        ended = null;
        open = false;
      } else if (event.eventType === "turn.failed") open = false;
      else if (event.eventType === "harness.diagnostic" && payload.code === "provider_process_exited" && payload.provider === "pi_rpc" && open) {
        ended = { exitCode: Number.isSafeInteger(payload.exitCode) ? payload.exitCode as number : null,
          signal: Number.isSafeInteger(payload.signal) ? payload.signal as number
            : typeof payload.signal === "string" && SIGNAL.test(payload.signal) ? payload.signal : null,
          silent: typeof payload.stderrTail === "string" && !payload.stderrTail.trim(), observedAt: new Date().toISOString() };
      }
    },
    evidence: (): AgentProgramEndedEvidence | null => ended,
  };
}

/** Ours: the ordinary failure code stays, so the task goes on as after any other failed turn. */
export function agentProgramEndedMessage(evidence: unknown): string {
  const { exitCode, signal, silent } = record(evidence);
  const how = Number.isSafeInteger(exitCode) ? ` with exit code ${exitCode}` : Number.isSafeInteger(signal) ? ` on signal ${signal}`
    : typeof signal === "string" && SIGNAL.test(signal) ? ` on ${signal}` : "";
  return `The agent's program ended in the middle of the turn${how}${silent === true ? " and wrote no error message" : ""}. The turn did not finish, so its work may be incomplete.`;
}
