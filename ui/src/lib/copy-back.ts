export interface CopyBack {
  state: "pending" | "saved" | "incomplete";
  runId: string;
  startedAt: string;
  finishedAt?: string;
  lastWholeCopyAt?: string;
  reason?: string;
}

/** The confirmed server home is execution-workspace metadata. Keep the run
 * fallbacks for older payloads; only this function changes if the home moves.
 * Keep wire-shape knowledge here, not in the thread or its status renderer. */
export function readCopyBack(run?: unknown, workspace?: unknown): CopyBack | null {
  const record = (value: unknown): Record<string, unknown> | null =>
    value !== null && typeof value === "object" && !Array.isArray(value)
      ? value as Record<string, unknown> : null;
  const date = (value: unknown): string | undefined => {
    if (typeof value !== "string" || !value.trim()) return undefined;
    const at = new Date(value);
    return Number.isFinite(at.getTime()) ? at.toISOString() : undefined;
  };
  const source = record(run);
  const runId = source?.runId ?? source?.id;
  const candidates = [
    record(record(workspace)?.metadata)?.copyBack,
    record(source?.contextSnapshot)?.copyBack,
    record(source?.resultJson)?.copyBack,
  ];
  for (const candidate of candidates) {
    const value = record(candidate);
    if (!value || typeof value.state !== "string" || !["pending", "saved", "incomplete"].includes(value.state) ||
      typeof value.runId !== "string" || !value.runId.trim() ||
      (typeof runId === "string" && value.runId !== runId)) continue;
    const startedAt = date(value.startedAt);
    const finishedAt = date(value.finishedAt);
    const lastWholeCopyAt = date(value.lastWholeCopyAt);
    if (!startedAt || (value.finishedAt != null && !finishedAt) ||
      (value.lastWholeCopyAt != null && !lastWholeCopyAt) ||
      (value.reason != null && typeof value.reason !== "string")) continue;
    return {
      state: value.state as CopyBack["state"], runId: value.runId, startedAt,
      ...(finishedAt ? { finishedAt } : {}),
      ...(lastWholeCopyAt ? { lastWholeCopyAt } : {}),
      ...(typeof value.reason === "string" ? { reason: value.reason } : {}),
    };
  }
  return null;
}
