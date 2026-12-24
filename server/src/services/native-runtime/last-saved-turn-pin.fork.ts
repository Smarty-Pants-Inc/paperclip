// Fork: what one run decided about the turns its conversation has to do without (last-saved-turn.fork.ts). It binds that run
// alone: every later run looks for itself.
import { eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";

export const LAST_SAVED_TURN_KEY = "lastSavedTurn";
export type LastSavedTurnPin = { schema: "paperclip.last-saved-turn.v1"; savedRunId: string; missingRunIds: string[];
  /** The newest turn that is lost. */ lostRunId: string; /** How many answers the conversation does without. */ answers: number; sandbox: "destroyed" | "unreachable" | "restarted";
  /** Somebody ended the newest turn, and this server stopped its sandbox (ended-turn-unsaved.fork.ts). `tools`: one had run to its end in it. */ ended?: { person: boolean; tools: boolean };
  /** Its sandbox was gone before its files were saved: of when the save is that the folder has now. */ filesSavedAt?: string };

export async function readLastSavedTurnPin(db: Pick<Db, "select">, runId: string): Promise<LastSavedTurnPin | null> {
  const [run] = await db.select({ pin: sql<LastSavedTurnPin | null>`${heartbeatRuns.runnerProfileJson}->${LAST_SAVED_TURN_KEY}` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  return run?.pin?.schema === "paperclip.last-saved-turn.v1" ? run.pin : null;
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

/** One line for the agent, before the messages that it was never shown in this conversation. */
export async function lastSavedTurnNotice(db: Pick<Db, "select">, runId: string): Promise<string | null> {
  const pin = await readLastSavedTurnPin(db, runId);
  if (!pin) return null;
  if (pin.ended) return `${pin.ended.person ? "A person ended your last turn" : "Your last turn was ended"} before it was finished, and you don't remember it. What was said in it is in the messages of this turn. `
    + (pin.ended.tools ? "You had already used tools in it, and what they did is not undone. " : "") + (pin.sandbox === "destroyed" ? `Its sandbox is gone, and the files it changed are gone with it: your folder is as it was saved last${pin.filesSavedAt ? `, at ${pin.filesSavedAt}` : ""}. Work outside it may be half done. Look at both before you go on.`
      : "Its files are in your folder and may be half done, and so may be any work outside it. Look at both before you go on.");
  if (pin.sandbox === "restarted") return "Your last turn was cut off when the sandbox stopped, and you don't remember it. What was said in it is in the messages of this turn; "
    + "its files are in your folder and may be half done. Look at them before you go on.";
  const one = pin.answers === 1, turns = one ? "your last turn" : `your last ${pin.answers} turns`;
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
export function lastSavedTurnPersonNotice({ answers, sandbox, ended }: Pick<LastSavedTurnPin, "answers" | "sandbox" | "ended">, answeredAt: Date | null = null): string {
  if (ended) return "This turn was ended before it was finished, and it couldn’t be saved. Your agent goes on from your last saved turn.";
  if (sandbox === "restarted") return "The computer stopped in the middle of this answer. It goes on from your last saved turn.";
  const one = answers === 1, which = !one ? `its last ${answers} answers above` : answeredAt ? `its answer from ${answeredAt.toISOString()}` : "its last answer above";
  return `Your agent goes on without ${which}: ${one ? "it" : "they"} couldn’t be saved.`;
}
