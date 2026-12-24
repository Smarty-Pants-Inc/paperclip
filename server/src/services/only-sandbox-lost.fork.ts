// Fork: what the page says when a person has to decide about the files of a sandbox that the provider can't show. No other sandbox can show
// that the key is right, or the provider was asked for more than two hours and the doubt has stayed. The server decides nothing by itself. A
// person can: the page says what speaks against it, what is lost and from which save Retry goes on, and offers Retry.
/** The recovery's cause where the environment has no other sandbox on record. Said only after the provider's list has said "destroyed" twice, 60 seconds apart. */
export const NO_OTHER_ON_RECORD = "NO_OTHER_ON_RECORD";
/** Beside the recovery in the hold's record: of which time the save is (null: nothing was saved), and a person's Retry that decided to go on from it.
 * `afterDoubt`: it was pressed when the two hours were over. Then nothing but the sandbox itself speaks against it. */
export type OnlySandboxLost = { sandbox: string; savedAt: string | null; decision?: { actorId: string; at: string; afterAttempts: number; afterDoubt?: true } };

const object = (value: unknown) => value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export function readOnlySandboxLost(evidence: Record<string, unknown> | null | undefined): OnlySandboxLost | null {
  const lost = object(evidence?.onlySandboxLost);
  return typeof lost.sandbox === "string" && (lost.savedAt === null || typeof lost.savedAt === "string" && !Number.isNaN(Date.parse(lost.savedAt))) ? lost as OnlySandboxLost : null;
}

/** The recovery's causes that speak of the key or the provider, and not of this task's sandbox. */
export const SANDBOX_DOUBTS = ["SEVERAL_AT_ONCE", "KEY_SEES_NO_OTHER", NO_OTHER_ON_RECORD, "LIST_GAVE_NO_ANSWER"];
/** The provider was asked for more than two hours, and the doubt has stayed. */
export const sandboxDoubtEnded = (evidence: Record<string, unknown> | null | undefined) => object(evidence?.systemRecovery).state === "exhausted"
  && SANDBOX_DOUBTS.includes(String(object(object(object(evidence?.systemRecovery).failure).cause).code));

/** While the server still asks: why it takes so long. Nothing when the provider's list has given no answer. */
export function sandboxReportedGoneText(evidence: Record<string, unknown> | null | undefined): string {
  const cause = object(object(object(evidence?.systemRecovery).failure).cause);
  return cause.label === "sandbox_absent" && [null, "SEVERAL_AT_ONCE", "KEY_SEES_NO_OTHER", NO_OTHER_ON_RECORD].includes(cause.code as string | null)
    ? " The provider reports its sandbox gone." : "";
}

const GONE = "the provider says that their sandbox no longer exists.";
const WHY: Record<string, string> = {
  [NO_OTHER_ON_RECORD]: GONE,
  SEVERAL_AT_ONCE: "the provider says that their sandbox no longer exists, and that several others went at the same time.",
  LIST_GAVE_NO_ANSWER: "the provider doesn't say whether the sandbox still exists.",
  // One wrong key says this about every task. Nobody may give up the files of all of them for it.
  KEY_SEES_NO_OTHER: "Paperclip's access to the provider finds none of this environment's sandboxes, so the access is probably at fault, not your files. "
    + "If you can, have it checked before a Retry.",
};

/** The sentence on the page, or null. Without it there is no such Retry on the page, and a Retry decides nothing. */
export function onlySandboxLostText(evidence: Record<string, unknown> | null | undefined): string | null {
  const recovery = object(evidence?.systemRecovery), failure = object(recovery.failure), lost = readOnlySandboxLost(evidence), code = String(object(failure.cause).code);
  if (!lost) return null;
  if (!sandboxDoubtEnded(evidence) && (recovery.state !== "scheduled" || code !== NO_OTHER_ON_RECORD || failure.evidenceFingerprint !== lost.sandbox || !lost.savedAt)) return null;
  const from = lost.savedAt ? `continues the task from the last saved version, of ${new Date(lost.savedAt).toLocaleString("en-US", { dateStyle: "long", timeStyle: "short", timeZone: "UTC" })} UTC, without those files.`
    : "starts the task again from its original files, without those: nothing was saved before.";
  return `Paperclip can't fetch the unsaved files from the previous run: ${WHY[code]} Retry ${from}`;
}

const hour = (at: Date) => `${at.toLocaleString("en-US", { dateStyle: "long", timeStyle: "short", timeZone: "UTC" })} UTC`;

/** Said once in the task when it goes on without the files. The sandbox may stand after all, so it is named, and Paperclip leaves it alone. */
export function filesLeftText({ sandbox, at, savedAt, byPerson }: { sandbox: string; at: Date; savedAt: Date | null; byPerson: boolean }): string {
  return `${byPerson ? "You continued without the unsaved files of an earlier run." : "The unsaved files of an earlier run are gone: the provider no longer has their sandbox."} `
    + (savedAt ? `What was changed in the files after the last saved version, of ${hour(savedAt)}, is missing. ` : "Nothing was saved before, so the task starts from its original files. ")
    + `They were in the sandbox ${sandbox}, which the provider could not show at ${hour(at)}. Paperclip keeps its record and never removes it: if the provider shows it again, the task says so, and its files can still be fetched by hand.`;
}
export const sandboxSeenAgainText = (sandbox: string, leftAt: string) => `The provider shows the sandbox ${sandbox} again. The task went on without its files on ${hour(new Date(leftAt))}. `
  + "Paperclip has not touched it, so they can still be fetched by hand.";
