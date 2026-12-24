// Fork: what one run decided about the turns its conversation has to do without (last-saved-turn.fork.ts). It binds that run
// alone: every later run looks for itself.
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";

export const LAST_SAVED_TURN_KEY = "lastSavedTurn";
export type LastSavedTurnPin = { schema: "paperclip.last-saved-turn.v1"; savedRunId: string; missingRunIds: string[];
  /** The newest turn that is lost. */ lostRunId: string; /** How many answers the conversation does without. */ answers: number; sandbox: "destroyed" | "unreachable" | "restarted" | "save_lost"
  /** Nothing was lost: somebody ordered the way back into this conversation (ordered-way-back.fork.ts). */ | "ordered";
  /** Somebody ended the newest turn, and this server stopped its sandbox (ended-turn-unsaved.fork.ts). `tools`: one had run to its end in it. */ ended?: { person: boolean; tools: boolean };
  /** With "save_lost" (earlier-save.fork.ts): the save that this run opens, when it was made, and the hours of the turns that are missing from it. */
  backupId?: string; savedAt?: string; missingFrom?: string; missingTo?: string;
  /** Its sandbox was gone before its files were saved: of when the save is that the folder has now. */ filesSavedAt?: string };
/** Which turns are missing, by their hours. */
const missingTurns = ({ answers, missingFrom, missingTo }: Pick<LastSavedTurnPin, "answers" | "missingFrom" | "missingTo">) =>
  `${answers === 1 ? "last turn" : `last ${answers} turns`}${missingFrom && missingTo ? ` (from ${missingFrom} to ${missingTo})` : ""}`;

export async function readLastSavedTurnPin(db: Pick<Db, "select">, runId: string): Promise<LastSavedTurnPin | null> {
  const [run] = await db.select({ pin: sql<LastSavedTurnPin | null>`${heartbeatRuns.runnerProfileJson}->${LAST_SAVED_TURN_KEY}` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  return run?.pin?.schema === "paperclip.last-saved-turn.v1" ? run.pin : null;
}

/** An ordered start whose conversation can't go on with what the agent has now: its error begins like this. */
export const ORDERED_NOT_ACCEPTED = "ordered_conversation_not_opened";

/** An ordered start that had no turn in the conversation it was to go back to. */
export async function fellOnWayBack(db: Pick<Db, "select">, run: { id: string; companyId: string; runnerProfileJson: Record<string, unknown> | null }): Promise<boolean> {
  if ((run.runnerProfileJson?.[LAST_SAVED_TURN_KEY] as LastSavedTurnPin | undefined)?.sandbox !== "ordered") return false;
  return (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
    eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started"))).limit(1)).length === 0;
}

const ONLY_AFTER_UNFINISHED_RUN = "freshOnlyAfterUnfinishedRun";

/**
 * A new conversation that nobody asked for: the run before did not end, and what follows it began anew. The start takes that
 * back when the conversation can go on (crashedTurn). A new conversation that was asked for before stays one.
 */
export function freshAfterUnfinishedRun(context: Record<string, unknown>): Record<string, unknown> {
  return { forceFreshSession: true, ...(context.forceFreshSession !== true || context[ONLY_AFTER_UNFINISHED_RUN] === true ? { [ONLY_AFTER_UNFINISHED_RUN]: true } : {}) };
}

export const onlyAfterUnfinishedRun = (context: Record<string, unknown>) => context.forceFreshSession === true && context[ONLY_AFTER_UNFINISHED_RUN] === true;

/** Somebody does ask for it. */
export const freshAskedFor = (context: Record<string, unknown>) => { context.forceFreshSession = true; delete context[ONLY_AFTER_UNFINISHED_RUN]; };

/** Two wakes become one: it goes on only when neither of them asked for a new conversation. */
export function mergeFreshSession(merged: Record<string, unknown>, ...wakes: Record<string, unknown>[]): void {
  const fresh = wakes.filter(wake => wake.forceFreshSession === true);
  if (fresh.length && !fresh.every(onlyAfterUnfinishedRun)) freshAskedFor(merged);
}

/** Whether what the sandbox of this run holds is left behind: a turn that was cut, or a state that didn't open when the last save was lost. */
export async function leavesSandboxStateBehind(db: Pick<Db, "select">, runId: string): Promise<boolean> {
  return ["restarted", "save_lost"].includes((await readLastSavedTurnPin(db, runId))?.sandbox ?? "");
}

/** One line for the agent, before the messages that it was never shown in this conversation. */
export async function lastSavedTurnNotice(db: Pick<Db, "select">, runId: string): Promise<string | null> {
  const pin = await readLastSavedTurnPin(db, runId);
  if (!pin) return null;
  if (pin.ended) return `${pin.ended.person ? "A person ended your last turn" : "Your last turn was ended"} before it was finished, and you don't remember it. What was said in it is in the messages of this turn. `
    + (pin.ended.tools ? "You had already used tools in it, and what they did is not undone. " : "") + (pin.sandbox === "destroyed" ? `Its sandbox is gone, and the files it changed are gone with it: your folder is as it was saved last${pin.filesSavedAt ? `, at ${pin.filesSavedAt}` : ""}. Work outside it may be half done. Look at both before you go on.`
      : "Its files are in your folder and may be half done, and so may be any work outside it. Look at both before you go on.");
  if (pin.sandbox === "restarted") {
    const before = !pin.answers ? "" : pin.answers === 1 ? " You don't remember the answer before it either."
      : ` You don't remember the ${pin.answers} answers before it either.`;
    return `Your last turn was cut off when the sandbox stopped, and you don't remember it.${before} What was said in ${pin.answers ? "them" : "it"} is in the messages of this turn. `
      + "The files of the turn that was cut off are in your folder and may be half done, and it may already have acted elsewhere: comments, pull requests, messages. Check both before you do any of it again.";
  }
  if (pin.sandbox === "ordered") return pin.answers
    ? `Another conversation worked here since (run ${pin.lostRunId}). What was said in it is in the messages of this turn. Look at your files before you go on.`
    : "You are back in this conversation. Nobody has worked on the task since your last turn. What was written since is in the messages of this turn.";
  const one = pin.answers === 1, turns = one ? "your last turn" : `your last ${pin.answers} turns`;
  if (pin.sandbox === "save_lost") return `You go on from the saved copy of this conversation from ${pin.savedAt}: the last copy is missing or damaged in the file storage. `
    + (pin.answers ? `Your ${missingTurns(pin)} ${one ? "is" : "are"} missing from this conversation, and you don't remember ${one ? "it" : "them"}. The files and comments of ${one ? "that turn" : "those turns"} are there: `
      + `read them first, before you do any of that work again. What was said in ${one ? "it" : "them"} and since then is in the messages of this turn, your own answers included.` : "No turn came after it.");
  const why = pin.sandbox === "destroyed" ? `the sandbox was lost before ${one ? "it" : "they"} could be saved with it`
    : `${one ? "it was" : "they were"} not saved, and the sandbox with ${one ? "it" : "them"} can't be reached right now`;
  return `You don't remember ${turns} in this conversation: ${why}. `
    + `What was said in ${one ? "it" : "them"} and since then is in the messages of this turn, your own answers included. Look at the files of your task before you do any of that work again.`;
}

/**
 * The same for the person, who still reads those answers in the task. A changed setting can be behind it as well as a sandbox that
 * is gone, so it only says what is true of both. `answeredAt`: when something else was written since the one
 * answer, it is named by its time. The page shows that in the reader's own zone (ui: notice-time.fork.ts).
 */
export function lastSavedTurnPersonNotice({ answers, sandbox, ended, savedAt, ...hours }: Pick<LastSavedTurnPin, "answers" | "sandbox" | "ended" | "savedAt" | "missingFrom" | "missingTo">, answeredAt: Date | null = null): string {
  if (sandbox === "save_lost") return `The last saved copy of this conversation is missing or damaged in the file storage. Your agent goes on with its memory from ${savedAt}.`
    + (answers ? ` The ${missingTurns({ answers, ...hours })} ${answers === 1 ? "is" : "are"} missing from it; the files and comments are there, and your agent reads them first.` : "");
  if (ended) return "This turn was ended before it was finished, and it couldn’t be saved. Your agent goes on from your last saved turn.";
  if (sandbox === "restarted") return "The agent’s computer stopped in the middle of the last answer. Your agent goes on, but doesn’t remember what it did there"
    + `${!answers ? "" : answers === 1 ? ", or the answer before that" : `, or the ${answers} answers before that`}. The files are still in place, but some may be half done.`;
  if (sandbox === "ordered") return `Your agent is back in the earlier conversation of this task, as it was ordered.${answers ? " It gets what was said in the other one since." : ""}`;
  const one = answers === 1, which = !one ? `its last ${answers} answers above` : answeredAt ? `its answer from ${answeredAt.toISOString()}` : "its last answer above";
  return `Your agent goes on without ${which}: ${one ? "it" : "they"} couldn’t be saved.`;
}
