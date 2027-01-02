// Fork: what one run decided about the turns its conversation has to do without (last-saved-turn.fork.ts). It binds that run
// alone: every later run looks for itself.
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";

export const LAST_SAVED_TURN_KEY = "lastSavedTurn";
/** On the lease of a sandbox in which an earlier try of its run had begun, before a save was opened there: what that try left lies beside it, and only there. */
export const SESSION_PUT_ASIDE_KEY = "sessionPutAside";
export type LastSavedTurnPin = { schema: "paperclip.last-saved-turn.v1"; savedRunId: string; missingRunIds: string[];
  /** The newest turn that is lost. */ lostRunId: string; /** How many answers the conversation does without. */ answers: number; sandbox: "destroyed" | "unreachable" | "restarted" | "reaped" | "unconfirmed";
  /** Somebody ended the newest turn, and this server stopped its sandbox (ended-turn-unsaved.fork.ts). `tools`: one had run to its end in it. */ ended?: { person: boolean; tools: boolean; /** Nobody ended it: it failed. */ failed?: boolean };
  /** Skip these staged checkpoints, but don't replay them as missing turns. */ openingRunIds?: string[];
  /** Retry the original writer, never the failed opening's archive. For an unconfirmed submission
   * failedRunId is the lost run itself, not a silent opening: never restore its tail from the history store. */
  retry?: { failedRunId: string; manifestSha256?: string };
  /** Those of missingRunIds that were made after the saved run but ran before it. The conversation knows them: they are only passed over. */ rememberedRunIds?: string[];
  /** The line to its sandbox broke in the middle of the newest turn, and this run has another sandbox (cut-off-turn.fork.ts). */ cutOff?: true };

export const runsPassedOver = (pin: LastSavedTurnPin) => [...pin.missingRunIds, ...(pin.openingRunIds ?? [])];

/** An operator's switch for the cases that need a history writer which can go back: a line that broke, and a start that wasn't confirmed.
 * Whether a conversation goes back in the other cases is asked where it does (historyStoreStaysAhead). */
export const conversationsGoBack = () => process.env.PAPERCLIP_PI_HISTORY_STEPS_BACK === "1";

type Run = { companyId: string; runId: string };

/**
 * For a query on heartbeat_runs: the history store refused the first request of this run, so the agent heard nothing. The same reason also
 * comes before a later request of a turn that worked. So nothing may stand beside it but the two items that every opening writes.
 * "turn.started" and a result are there in both cases.
 */
export const heardNothing = sql<boolean>`(exists (select 1 from heartbeat_run_events refused where refused.company_id = heartbeat_runs.company_id
  and refused.run_id = heartbeat_runs.id and refused.event_type = 'turn.failed'
  and coalesce(refused.payload#>>'{error,why}', refused.payload#>>'{prpEvent,payload,error,why}') like 'seal_before_provider_request%')
  and not exists (select 1 from heartbeat_run_events work where work.company_id = heartbeat_runs.company_id and work.run_id = heartbeat_runs.id
    and (work.event_type like 'tool.%' or work.event_type like 'semantic_tool.%'
      or work.event_type like 'item.%' and coalesce(work.payload#>>'{prpEvent,payload,kind}', '') not in ('model', 'thread_lineage'))))`;

export async function readLastSavedTurnPin(db: Pick<Db, "select">, { companyId, runId }: Run): Promise<LastSavedTurnPin | null> {
  const [run] = await db.select({ pin: sql<LastSavedTurnPin | null>`${heartbeatRuns.runnerProfileJson}->${LAST_SAVED_TURN_KEY}` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  return run?.pin?.schema === "paperclip.last-saved-turn.v1" ? run.pin : null;
}

/** A start that went back and in which the agent heard nothing. It doesn't use up the one automatic start after a failed turn: at most two go back behind the same turn, and the third begins a new conversation. */
export async function wentBackUnheard(db: Pick<Db, "select">, run: Run): Promise<boolean> {
  if (!await readLastSavedTurnPin(db, run)) return false;
  const [row] = await db.select({ heardNothing }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)));
  return row?.heardNothing === true;
}

/**
 * This run doesn't use what its sandbox holds of the conversation: that is moved aside, and the save is opened in its place. After a restart or a reap it was
 * cut off in the middle of a turn. In another sandbox only a start that went back before this one can have left something there, and it fell or was
 * refused; the history store has to be told the place again, and that is done when the save is opened.
 */
export const opensSameSandboxSave = (pin: LastSavedTurnPin | null) => pin?.sandbox === "restarted" || pin?.sandbox === "reaped" || pin?.sandbox === "unconfirmed";
export const opensTheSaveInstead = (pin: LastSavedTurnPin | null) => opensSameSandboxSave(pin) || pin?.cutOff === true;

/**
 * Whether this run goes on behind a turn that was cut off, in another sandbox, and the run that holds the conversation's session has nothing
 * for it: the session of that turn, or of one before it, whose Runner was stopped. A start that went back behind the same turn and fell is not
 * meant: its Runner was in this run's own sandbox.
 */
export async function goesOnBehindCutOffTurn(db: Pick<Db, "select">, run: Run, holderRunId: string): Promise<boolean> {
  const pin = await readLastSavedTurnPin(db, run);
  return pin?.cutOff === true && (await readLastSavedTurnPin(db, { ...run, runId: holderRunId }))?.lostRunId !== pin.lostRunId;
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

/** Whether this run goes on behind a turn that failed and that nobody can save, in another sandbox than that turn's. Whoever still holds its session has nothing for this run. */
export async function goesOnWithoutHeldSession(db: Pick<Db, "select">, run: Run): Promise<boolean> {
  const pin = await readLastSavedTurnPin(db, run);
  return pin?.ended?.failed === true && pin.sandbox === "unreachable";
}

/** One line for the agent, before the messages that it was never shown in this conversation. */
export async function lastSavedTurnNotice(db: Pick<Db, "select">, run: Run): Promise<string | null> {
  const pin = await readLastSavedTurnPin(db, run);
  if (!pin) return null;
  if (pin.ended) return `${pin.ended.failed ? "Your last turn failed" : `${pin.ended.person ? "A person ended your last turn" : "Your last turn was ended"} before it was finished`}, and you don't remember it. What was said in it is in the messages of this turn. `
    + (pin.ended.tools ? "You had already used tools in it, and what they did is not undone. " : "") + (pin.ended.failed && !opensSameSandboxSave(pin) ? "Its files can be missing from your folder or be half done" : "Its files are in your folder and may be half done")
    + ", and so may be any work outside it. Look at both before you go on.";
  if (pin.sandbox === "unconfirmed") return "The last request was sent but its acceptance wasn't confirmed. You are continuing from the save before it. Check the task and files before repeating any action.";
  if (pin.sandbox === "restarted" || pin.sandbox === "reaped" || pin.cutOff) {
    const before = !pin.answers ? "" : pin.answers === 1 ? " You don't remember the answer before it either."
      : ` You don't remember the ${pin.answers} answers before it either.`;
    if (pin.cutOff) return `The connection to your last turn broke in the middle of it, and you don't remember that turn.${before} What was said in ${pin.answers ? "them" : "it"} is in the messages of this turn. `
      + "Its last commands may have run, and it may already have acted elsewhere: comments, pull requests, messages. Its files can be missing from your folder or be half done. Check both before you do any of it again.";
    const when = pin.sandbox === "reaped" ? "" : " when the sandbox stopped";
    return `Your last turn was cut off${when}, and you don't remember it.${before} What was said in ${pin.answers ? "them" : "it"} is in the messages of this turn. `
      + "The files of the turn that was cut off are in your folder and may be half done, and it may already have acted elsewhere: comments, pull requests, messages. Check both before you do any of it again."
      + (pin.sandbox === "reaped" ? " A program that you left running in the background may still be at work: look for it before you start it again." : "");
  }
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
export function lastSavedTurnPersonNotice({ answers, sandbox, ended, cutOff }: Pick<LastSavedTurnPin, "answers" | "sandbox" | "ended" | "cutOff">, answeredAt: Date | null = null): string {
  if (ended?.failed) return "The last turn failed, and it couldn’t be saved. Your agent goes on from your last saved turn.";
  if (ended) return "This turn was ended before it was finished, and it couldn’t be saved. Your agent goes on from your last saved turn.";
  if (sandbox === "unconfirmed") return "The last start didn’t confirm receipt of the request. Your agent continues from the save before that start.";
  if (cutOff) return "The connection to the agent’s computer broke in the middle of the last answer. Your agent continues on another computer, but doesn’t remember what it did there"
    + `${!answers ? "" : answers === 1 ? ", or the answer before that" : `, or the ${answers} answers before that`}. Some of its last files may be missing.`;
  if (sandbox === "restarted" || sandbox === "reaped") {
    const why = sandbox === "reaped" ? "The last answer was cut off." : "The agent’s computer stopped in the middle of the last answer.";
    return `${why} Your agent goes on, but doesn’t remember what it did there`
      + `${!answers ? "" : answers === 1 ? ", or the answer before that" : `, or the ${answers} answers before that`}. The files are still in place, but some may be half done.`;
  }
  const one = answers === 1, which = !one ? `its last ${answers} answers above` : answeredAt ? `its answer from ${answeredAt.toISOString()}` : "its last answer above";
  return `Your agent goes on without ${which}: ${one ? "it" : "they"} couldn’t be saved.`;
}
