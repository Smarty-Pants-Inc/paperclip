import { eq } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { AgentDirectoryPreparationDeferral } from "../heartbeat/agent-directory-busy.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";

/** Only closes which own this preparation's predecessor. Not a turn, reservation or sweep. */
export type WarmPreparationClose = {
  kind: "failed_turn" | "idle_timer";
  done: Promise<void>;
};

export type WarmPreparationWaitOutcome = "resolved" | "rejected-close" | "bound-elapsed" | "aborted";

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
  let closeRejected = false;
  const closeSettled = close.done.then(
    () => undefined,
    // A rejection isn't proof of retirement. Admission re-reads the owner and its containment flags.
    () => { closeRejected = true; },
  );
  const waitRecord = appendHeartbeatRunEvent(db, {
    companyId, agentId, runId, eventType: "native.predecessor_close_wait", stream: "system", level: "info",
    message: "Waiting for the previous run to finish saving its session.",
    payload: { predecessorRunId, closeKind: close.kind, boundMs, reasonCode: "predecessor_close_pending" },
  });
  let outcome: WarmPreparationWaitOutcome | undefined;
  let failure: { error: unknown } | undefined;
  try {
    await Promise.race([deadline, Promise.all([waitRecord, closeSettled])]);
    signal.throwIfAborted();
    outcome = closeRejected ? "rejected-close" : "resolved";
  } catch (error) {
    if (signal.aborted && error === signal.reason) {
      outcome = "aborted";
    } else if (error instanceof AgentDirectoryPreparationDeferral && error.code === "predecessor_close_pending") {
      outcome = "bound-elapsed";
    }
    if (!outcome) throw error;
    failure = { error };
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", abort!);
  }
  try {
    const { row } = await waitRecord;
    await db.update(heartbeatRunEvents)
      .set({ payload: { predecessorRunId, closeKind: close.kind, boundMs, reasonCode: "predecessor_close_pending", outcome } })
      .where(eq(heartbeatRunEvents.id, row.id));
  } catch (error) {
    if (!failure) throw error;
  }
  if (failure) throw failure.error;
}
