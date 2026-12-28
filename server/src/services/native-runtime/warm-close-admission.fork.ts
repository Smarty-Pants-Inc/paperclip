import type { Db } from "@paperclipai/db";
import { AgentDirectoryPreparationDeferral } from "../heartbeat/agent-directory-busy.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";

/** Only closes which own this preparation's predecessor. Not a turn, reservation or sweep. */
export type WarmPreparationClose = {
  kind: "failed_turn" | "idle_timer";
  done: Promise<void>;
};

/** The waiter owns only its timer and abort listener. Neither is authority to stop or forget the owner. */
export async function waitForPredecessorClose(db: Db, input: {
  companyId: string; agentId: string; runId: string; predecessorRunId: string;
  close: WarmPreparationClose; signal: AbortSignal; startedAt: number; boundMs: number;
}) {
  const { signal, close, companyId, agentId, runId, predecessorRunId, boundMs } = input;
  signal.throwIfAborted();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let abort: () => void;
  const deadline = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    timer = setTimeout(() => reject(new AgentDirectoryPreparationDeferral("predecessor_close_pending")),
      Math.max(0, input.startedAt + boundMs - Date.now()));
  });
  try {
    await Promise.race([deadline, Promise.all([
      appendHeartbeatRunEvent(db, {
        companyId, agentId, runId, eventType: "native.predecessor_close_wait", stream: "system", level: "info",
        message: "Waiting for the previous run to finish saving its session.",
        payload: { predecessorRunId, closeKind: close.kind, boundMs, reasonCode: "predecessor_close_pending" },
      }),
      // A rejection isn't proof of retirement. Admission re-reads the owner and its containment flags.
      close.done.catch(() => undefined),
    ])]);
    signal.throwIfAborted();
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", abort!);
  }
}
