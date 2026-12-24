// Fork: what the page says while the only sandbox of an environment is reported gone. No other sandbox can show that the key is right, so
// the server decides nothing by itself. A person can: the page says what is lost and from which save Retry goes on, and offers Retry.
/** The recovery's cause for it. Said only after the provider's list has said "destroyed" twice, 60 seconds apart. */
export const NO_OTHER_ON_RECORD = "NO_OTHER_ON_RECORD";
/** Beside the recovery in the hold's record: of which time the save is, and a person's Retry that decided to go on from it. */
export type OnlySandboxLost = { sandbox: string; savedAt: string; decision?: { actorId: string; at: string; afterAttempts: number } };

const object = (value: unknown) => value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export function readOnlySandboxLost(evidence: Record<string, unknown> | null | undefined): OnlySandboxLost | null {
  const lost = object(evidence?.onlySandboxLost);
  return typeof lost.sandbox === "string" && typeof lost.savedAt === "string" && !Number.isNaN(Date.parse(lost.savedAt)) ? lost as OnlySandboxLost : null;
}

/** The recovery's causes that speak of the key or the provider, and not of this task's sandbox. */
export const SANDBOX_DOUBTS = ["SEVERAL_AT_ONCE", "KEY_SEES_NO_OTHER", NO_OTHER_ON_RECORD, "LIST_GAVE_NO_ANSWER"];
/** The provider was asked for more than two hours, and the doubt has stayed. A person's Retry asks again. */
export const sandboxDoubtEnded = (evidence: Record<string, unknown> | null | undefined) => object(evidence?.systemRecovery).state === "exhausted"
  && SANDBOX_DOUBTS.includes(String(object(object(object(evidence?.systemRecovery).failure).cause).code));

/** While the server still asks: why it takes so long. Nothing when the provider's list has given no answer. */
export function sandboxReportedGoneText(evidence: Record<string, unknown> | null | undefined): string {
  const cause = object(object(object(evidence?.systemRecovery).failure).cause);
  return cause.label === "sandbox_absent" && [null, "SEVERAL_AT_ONCE", "KEY_SEES_NO_OTHER", NO_OTHER_ON_RECORD].includes(cause.code as string | null)
    ? " The provider reports its sandbox gone." : "";
}

/** The sentence on the page, or null. Without it there is no Retry on the page, and a Retry decides nothing. */
export function onlySandboxLostText(evidence: Record<string, unknown> | null | undefined): string | null {
  const recovery = object(evidence?.systemRecovery), failure = object(recovery.failure), lost = readOnlySandboxLost(evidence);
  if (!lost || !["scheduled", "exhausted"].includes(String(recovery.state)) || object(failure.cause).code !== NO_OTHER_ON_RECORD
    || failure.evidenceFingerprint !== lost.sandbox) return null;
  const savedAt = `${new Date(lost.savedAt).toLocaleString("en-US", { dateStyle: "long", timeStyle: "short", timeZone: "UTC" })} UTC`;
  return "Paperclip can't fetch the unsaved files from the previous run: the provider says that their sandbox no longer exists. "
    + `Retry continues the task from the last saved version, of ${savedAt}, without those files.`;
}
