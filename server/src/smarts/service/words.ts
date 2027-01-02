// Every refusal of the service in words that a person understands. The page
// shows them as they are.

/** What somebody may do with a document, as Paperclip says. `why` is there only if they may not write. */
export type May = { read: true; write: boolean; why?: Why };
export type Why = { code: string; say: string };

export const LOCKED: Why = { code: "locked", say: "This document is locked. You can read it, but not change it." };

/** Why a live connection ends: the code of its close frame, and its words. */
export const CLOSE = {
  signedOut: { code: 4403, say: "You're signed out of Paperclip." },
  noAccess: { code: 4403, say: "You can no longer open this task." },
  deleted: { code: 4404, say: "This document was deleted." },
  switchedOff: { code: 4409, say: "Smarts were switched off. What was saved is kept." },
  tooManyWindows: { code: 4429, say: "You have too many documents open. Close some of them, then open this one again." },
  crowded: { code: 4429, say: "Too many people have documents open just now. Try again in a minute." },
  restarting: { code: 1012, say: "Paperclip is restarting." },
  notSaved: { code: 1011, say: "Your last change may not be saved." },
} as const;
export type Close = (typeof CLOSE)[keyof typeof CLOSE];

const REFUSED: Record<string, string> = {
  "too-large": "This document is full. Your last change isn't saved. Split it into two documents.",
  "no-room": "Too many documents are open at once. Your change is saved as soon as there's room.",
  "too-much": "You've sent more than can be saved at once. Your last change is kept here and saved within a few minutes.",
  "store unavailable": "Your change isn't saved yet. We're trying again.",
  gone: CLOSE.deleted.say,
  locked: LOCKED.say,
};
/** The words for a refused edit. What isn't listed is a fault of the page's, never the person's. */
export const sayRefused = (error: string) => REFUSED[error] ?? "This change can't be saved. Reload the page.";
