/**
 * The project a run was admitted under.
 *
 * Admission is the one moment Paperclip decides what a run may do: it stores the task's project then, and the run's
 * tool access, project environment (secrets) and managed gateways all follow it. A task can be moved to another
 * project while its run is queued or running, and preparation then re-reads the LIVE project into `context.projectId`
 * so the run works in the moved-to project's workspace. That live value must not carry authority: P2's grants and
 * secrets would replace P1's, and P1's blocks would vanish.
 *
 * So the admission project is its own key. It is minted from the stored task at admission (heartbeat/queue.ts) and
 * nowhere else: a caller-supplied value is dropped, and a later wake coalescing into the run never replaces it
 * (mergeCoalescedContextSnapshot). The live project only ADDS restrictions (tool-access-policy `movedToProjectId`).
 * A run admitted before this key existed has none and keeps its saved `projectId`.
 */
export const ADMITTED_PROJECT_ID_KEY = "admittedProjectId";

/** The admitted project of a saved run context, else its saved project (a run that predates the key). */
export function admittedProjectIdOf(context: Record<string, unknown> | null | undefined): string | null {
  for (const key of [ADMITTED_PROJECT_ID_KEY, "projectId"]) {
    const value = context?.[key];
    if (typeof value === "string" && value.trim()) return value;
  }
  return null;
}
