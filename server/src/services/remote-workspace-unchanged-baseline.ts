// Leaf module: the unchanged-baseline receipt that remote workspace writers
// record. Recovery proofs read it without loading the unchanged-proof module.

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * Preparation identifies the writer's starting snapshot. A no-work journal
 * does not exclude a predecessor's process still writing into a reused root.
 */
export const UNCHANGED_BASELINE_KEY = "remoteWorkspaceUnchangedBaseline";
export const UNCHANGED_BASELINE_SCHEMA = "paperclip.remote-workspace-unchanged-baseline.v1";

export type UnchangedBaseline = {
  schema: typeof UNCHANGED_BASELINE_SCHEMA; epoch: number; runId: string; snapshotId: string;
  folder?: "restored" | "matched" | "pending" | "captured";
  /** Set once the writer was released without a new save. */
  releasedAt?: string;
};

/** Missing or malformed fields (an older or partial record) never prove anything. */
export function readUnchangedBaseline(metadata: Record<string, unknown> | null | undefined): UnchangedBaseline | null {
  const value = object(metadata?.[UNCHANGED_BASELINE_KEY]);
  if (value.schema !== UNCHANGED_BASELINE_SCHEMA || !Number.isSafeInteger(value.epoch) || (value.epoch as number) < 1
    || typeof value.runId !== "string" || !value.runId || typeof value.snapshotId !== "string" || !value.snapshotId
    || (value.releasedAt !== undefined && typeof value.releasedAt !== "string")) return null;
  return value as UnchangedBaseline;
}
