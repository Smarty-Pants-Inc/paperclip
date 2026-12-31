import { hasAcknowledgedNativeRunStopRequest, hasRecordedUserStopRequest } from "../acknowledged-native-stop.js";

/**
 * Fork: a person's Stop was acknowledged while the provider was still starting. There was no session to deliver it to, so its receipt
 * says `dispatched: false`, and a reader that asks for a delivered Stop takes the run for one that broke off. It says nothing about the
 * Runner: whether the start has really ended, and whether its conversation may be opened again, is for the caller to prove.
 */
export function personStoppedStart(run: Parameters<typeof hasAcknowledgedNativeRunStopRequest>[0]): boolean {
  return run.status === "cancelled" && run.resultJson?.firstTurnDispatchCommitted !== true && hasRecordedUserStopRequest(run)
    && hasAcknowledgedNativeRunStopRequest(run) && (run.resultJson?.nativeCancellation as Record<string, unknown>).dispatched === false;
}
