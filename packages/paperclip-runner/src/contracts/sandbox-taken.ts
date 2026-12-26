/**
 * The `code` of a refused relaunch: a newer start has taken the sandbox, so the
 * Runner that ended there must not come back beside the new one. Runner process
 * recovery stops at once on it.
 */
export const SANDBOX_TAKEN_BY_NEWER_START = "sandbox_taken_by_newer_start";

export function isSandboxTakenByNewerStart(error: unknown): boolean {
  return typeof error === "object" && error !== null
    && (error as { code?: unknown }).code === SANDBOX_TAKEN_BY_NEWER_START;
}
