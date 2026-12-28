/** The setting that switches the checkpoint keep sweep: `off` (default), `dry` (report only) or `on`. */
export const NATIVE_CHECKPOINT_KEEP_SWEEP_SETTING = "PAPERCLIP_CHECKPOINT_KEEP2_SWEEP";
export type NativeCheckpointKeepSweepMode = "off" | "dry" | "on";

/** Anything but `dry` or `on` (any case, surrounding space ignored) is `off`. */
export function readNativeCheckpointKeepSweepMode(value: string | undefined): NativeCheckpointKeepSweepMode {
  const mode = value?.trim().toLowerCase();
  return mode === "dry" || mode === "on" ? mode : "off";
}
