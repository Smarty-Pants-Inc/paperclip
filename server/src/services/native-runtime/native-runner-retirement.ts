export const NATIVE_RUNNER_RETIREMENT_SCHEMA = "paperclip.native-runner-retirement.v1";

/** One Runner process: the launch marker's nonce, the Runner instance id and the
 * pid the marker names, with the process-start fingerprint when the sandbox has one. */
export type NativeRunnerIncarnation = {
  runnerInstanceId: string;
  nonce: string;
  pid: number;
  processStartFingerprint: string | null;
  markerPath: string;
};

/** Proof that a retired incarnation can no longer run, as a successor recorded it. */
export type NativeRetiredRunnerStopEvidence =
  | { kind: "process_exit"; observed: "not_running" | "stopped"; nonce: string; pid: number }
  | { kind: "sandbox_restarted"; restartKey: string }
  | { kind: "sandbox_replaced"; previousProviderLeaseId: string | null; reason: string };

/** An owner's retirement of the run's current Runner incarnation. A recorded
 * exit stays with it until a new incarnation is bound to the run. */
export type NativeRetiredRunner = {
  commandId: string;
  runnerInstanceId: string;
  incarnation: Omit<NativeRunnerIncarnation, "runnerInstanceId"> | null;
  /** A successor already proved this incarnation exited; nothing is stopped again. */
  stopEvidence?: NativeRetiredRunnerStopEvidence;
};

/** Reads the retirement of this Runner instance from a coordinator row, with its recorded exit if any. */
export function readNativeRunnerRetirement(value: unknown, runnerInstanceId: string | null | undefined): NativeRetiredRunner | null {
  const retirement = value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  if (!retirement || retirement.schema !== NATIVE_RUNNER_RETIREMENT_SCHEMA || retirement.disposition !== "retire"
    || typeof retirement.commandId !== "string"
    || typeof retirement.runnerInstanceId !== "string" || retirement.runnerInstanceId !== runnerInstanceId) return null;
  // A stop time without readable evidence proves nothing: that incarnation is stopped again.
  const stopEvidence = retirement.stoppedAt != null && retirement.stopEvidence && typeof retirement.stopEvidence === "object"
    && typeof (retirement.stopEvidence as Record<string, unknown>).kind === "string"
    ? retirement.stopEvidence as NativeRetiredRunnerStopEvidence : undefined;
  const incarnation = retirement.incarnation && typeof retirement.incarnation === "object"
    ? retirement.incarnation as Record<string, unknown> : null;
  return {
    commandId: retirement.commandId,
    runnerInstanceId: retirement.runnerInstanceId,
    incarnation: incarnation && typeof incarnation.nonce === "string" && Number.isSafeInteger(incarnation.pid)
      && typeof incarnation.markerPath === "string" ? {
        nonce: incarnation.nonce, pid: incarnation.pid as number, markerPath: incarnation.markerPath,
        processStartFingerprint: typeof incarnation.processStartFingerprint === "string" ? incarnation.processStartFingerprint : null,
      } : null,
    ...(stopEvidence ? { stopEvidence } : {}),
  };
}
