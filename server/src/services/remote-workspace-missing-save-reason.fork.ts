/** The cause of a restore failure whose saved object the store does not have. */
export const REMOTE_WORKSPACE_SAVE_MISSING = "remote_workspace_snapshot_object_missing";
const RETRY_WITHOUT = `${REMOTE_WORKSPACE_SAVE_MISSING}; retry_goes_on_without=`;
const MANY_AT_ONCE = "; many_folders_at_once", LOOKED_AGAIN = "; looked_again";

const OLDER_AVAILABLE = "; older_save_available", OTHER_FOLDERS = "; other_folders_only";
const reason = { person_decides: "", many_at_once: MANY_AT_ONCE, older_save_available: OLDER_AVAILABLE, other_folders_only: OTHER_FOLDERS };

/** Name the one save that the person can give up and what the store had when we looked. */
export const offerRetryWithout = (message: string, snapshotId: string, why: keyof typeof reason, lookedAgain = false) =>
  message.replace(REMOTE_WORKSPACE_SAVE_MISSING, () => RETRY_WITHOUT + snapshotId + reason[why] + (lookedAgain ? LOOKED_AGAIN : ""));

/** The save that a person can go on without from this run, or null when every Retry needs that save as before. */
export function retryGoesOnWithout(error: string | null | undefined): string | null {
  const at = error?.indexOf(RETRY_WITHOUT) ?? -1;
  return at < 0 ? null : /^[0-9a-f-]{36}/u.exec(error!.slice(at + RETRY_WITHOUT.length))?.[0] ?? null;
}

/** Whether this start ended because many folders had lost their newest save within a short time. */
export const manyLostTheirSave = (error: string | null | undefined): boolean => retryGoesOnWithout(error) !== null && error!.includes(MANY_AT_ONCE);

/** Whether an earlier start of the same task had looked for the same save in vain. */
export const lookedForSaveAgain = (error: string | null | undefined): boolean => retryGoesOnWithout(error) !== null && error!.includes(LOOKED_AGAIN);

/** The second way, as its button on the task names it. */
export const WITHOUT_SAVED_FILES = "Go on without the saved files";
const EMPTY = {
  message: "This task's saved files can't be found, and no other saved files of this organization either. The storage is probably not set up "
    + "right, so nothing was started. Please tell whoever runs this server. Once it's repaired, try again or write a message here, and the task "
    + "goes on with its files.",
  lost: "The task goes on in a new folder. You can't bring the missing files back yourself afterwards.",
};
const MANY = {
  message: "The newest saved files of this task can't be found, and the same happened to other folders on this server within the last hour. The storage itself "
    + "probably has a problem, so nothing was started. Please tell whoever runs this server. Once it's repaired, try again or write a message "
    + "here, and the task goes on with all its files.",
  lost: "The task goes on from an older save, or in a new folder if there is none. You can't bring the newest changes back yourself afterwards.",
};
const OLDER = {
  message: "The newest save of this task's files is still missing. An older save is available. Try again to look for the newest one.",
  lost: "The task goes on from the older save. Changes made after it was saved may be lost.",
};
const OTHERS = { message: "Other folders are back, but this task's saved files are still missing. Try again to look for them.", lost: EMPTY.lost };
/** What the person reads on the task whose start ended like this: what is missing, what brings it back, and what going on without it costs. */
export function savedFilesMissing(error: string | null | undefined) {
  if (!error || retryGoesOnWithout(error) === null) return null;
  const words = manyLostTheirSave(error) ? MANY : error.includes(OLDER_AVAILABLE) ? OLDER : error.includes(OTHER_FOLDERS) ? OTHERS : EMPTY;
  return { title: "Saved files are missing", ...words };
}
/** The same in one text, for the notice in the task and for its card. */
export const savedFilesMissingText = ({ message, lost }: { message: string; lost: string }) => `${message} ${WITHOUT_SAVED_FILES} only if you can do without them: ${
  lost.charAt(0).toLowerCase()}${lost.slice(1)}`;
