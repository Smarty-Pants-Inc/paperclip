// Fork: what a task says once a turn broke off and its files were saved. Upstream's sentence promises that Retry goes on from those files. Today such a
// Retry can begin in a new folder without them in their place, while a message goes on in the task's own one. So wherever a person or an agent reads the sentence, it names
// the message. Rows that hold the old sentence stay as they are and are read with the new one. The page itself takes "Send a message to continue." away
// once a message waits, so the words are exactly the house's own (workspace-recovery-receipt.ts). This file goes when Retry keeps the folder.
const PROMISES_RETRY = "Saved work recovered. Retry continues from it.";
const NAMES_THE_MESSAGE = "Saved work recovered. Send a message to continue.";

export function trueRecoveredWords<T>(text: T): T {
  return typeof text === "string" && text.includes(PROMISES_RETRY) ? text.replaceAll(PROMISES_RETRY, NAMES_THE_MESSAGE) as T : text;
}

/** A task's hold, as a person or an agent reads it. */
export function withTrueRecoveredWords<Hold extends { nextAction: string; workspaceRecovery?: { message?: string } } | null>(hold: Hold): Hold {
  if (!hold) return hold;
  return { ...hold, nextAction: trueRecoveredWords(hold.nextAction),
    ...(hold.workspaceRecovery ? { workspaceRecovery: { ...hold.workspaceRecovery, message: trueRecoveredWords(hold.workspaceRecovery.message) } } : {}) };
}
