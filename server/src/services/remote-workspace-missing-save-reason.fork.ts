/** The cause of a restore failure whose saved object the store does not have. */
export const REMOTE_WORKSPACE_SAVE_MISSING = "remote_workspace_snapshot_object_missing";
const RETRY_WITHOUT = `${REMOTE_WORKSPACE_SAVE_MISSING}; retry_goes_on_without=`;
const MANY_AT_ONCE = "; many_folders_at_once";

/** The failure's words when a person has to decide: nothing proves the store to be the right one, or many folders have lost their
 * newest save at once. They name the one save that a person's Retry gives up. */
export const offerRetryWithout = (message: string, snapshotId: string, manyAtOnce = false) =>
  message.replace(REMOTE_WORKSPACE_SAVE_MISSING, () => RETRY_WITHOUT + snapshotId + (manyAtOnce ? MANY_AT_ONCE : ""));

/** The save that a person's Retry of this run goes on without, or null when its Retry needs that save as before. */
export function retryGoesOnWithout(error: string | null | undefined): string | null {
  const at = error?.indexOf(RETRY_WITHOUT) ?? -1;
  return at < 0 ? null : /^[0-9a-f-]{36}/u.exec(error!.slice(at + RETRY_WITHOUT.length))?.[0] ?? null;
}

/** Whether this start ended because many folders had lost their newest save within a short time. */
export const manyLostTheirSave = (error: string | null | undefined): boolean => retryGoesOnWithout(error) !== null && error!.includes(MANY_AT_ONCE);
