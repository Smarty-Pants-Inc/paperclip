import { isAssignmentRefusal } from "./project-access-denial.js";

/** The cause of a restore failure whose saved object the store does not have. */
export const REMOTE_WORKSPACE_SAVE_MISSING = "remote_workspace_snapshot_object_missing";
const RETRY_WITHOUT = `${REMOTE_WORKSPACE_SAVE_MISSING}; retry_goes_on_without=`;
const MANY_AT_ONCE = "; many_folders_at_once", LOOKED_AGAIN = "; looked_again";

/** The failure's words when a person has to decide: nothing proves the store to be the right one, or many folders have lost their
 * newest save at once. They name the one save that a person can give up: a Retry that says so goes on without it. */
export const offerRetryWithout = (message: string, snapshotId: string, manyAtOnce = false, lookedAgain = false) =>
  message.replace(REMOTE_WORKSPACE_SAVE_MISSING, () => RETRY_WITHOUT + snapshotId + (manyAtOnce ? MANY_AT_ONCE : "") + (lookedAgain ? LOOKED_AGAIN : ""));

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
/** What the person reads on the task whose start ended like this: what is missing, what brings it back, and what going on without it costs. */
export const savedFilesMissing = (error: string | null | undefined) => retryGoesOnWithout(error) === null ? null
  : { title: "Saved files are missing", ...(manyLostTheirSave(error) ? MANY : EMPTY) };
/** The same in one text, for the notice in the task and for its card. */
export const savedFilesMissingText = ({ message, lost }: { message: string; lost: string }) => `${message} ${WITHOUT_SAVED_FILES} only if you can do without them: ${
  lost.charAt(0).toLowerCase()}${lost.slice(1)}`;

/** What an agent or a person reads when the save itself is there, but the older one that it builds on is gone or damaged. No try can help before that is back,
 * so nothing here offers one. */
export const savedFilesNotWhole = (error: string | null | undefined) => /; remote_workspace_snapshot_(?:base|delta)_invalid$/u.test(error ?? "") ? {
  title: "Saved files can't be opened",
  nextAction: "A part of this task's saved files is missing or damaged in the storage, so nothing was started, and nothing was given up. Trying again doesn't "
    + "help until that part is back. Please tell whoever runs this server. Once it's repaired, write a message on this task, and it goes on with all its files.",
} : null;

/** The agent who gave such a task away hears of it first, and a person only when that agent does not settle it in this time. */
export const UNREADABLE_SAVE_POLICY = "unreadable_save_maker", UNREADABLE_SAVE_AGENT_MS = 24 * 60 * 60_000;
/** Whether an agent holds this action for a task that he gave away. It is never his to take over. */
export const isMakersAction = (action: { cause: unknown; routingPolicy: unknown }) => isAssignmentRefusal(action.cause) || action.routingPolicy === UNREADABLE_SAVE_POLICY;
