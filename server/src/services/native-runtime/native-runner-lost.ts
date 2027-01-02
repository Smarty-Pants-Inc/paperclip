// Fork: when the Runner is lost in the middle of a turn, say so, with the tool
// call it cut off, to whatever goes on with the task: the same run's next turn
// on a new Runner, and the next run when that run fails. Otherwise the agent
// repeats the step that lost the Runner without knowing it.

import { and, desc, eq, isNotNull, or, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { describeNativePiTurnFailure, piRetryNote, readNativePiTurnFailure, type NativePiTurnFailure } from "./native-pi-turn-failure.js";
import type { RunnerReplacedDiagnostic } from "./native-session-diagnostics.js";

const TOOL_CALLS_MAX = 16;
const TOOL_NAMES_SHOWN_MAX = 4;
const OPEN_TOOL_CALLS_MAX = 512;
/**
 * The one label of every tool that runs a command. A provider can report such a
 * tool's `name` as its whole command line, so that field is never read for it.
 */
const COMMAND_TOOL_LABEL = "bash";
/**
 * The provider's own tools that are named. A provider can report a display title as a built-in tool's `name`, and one
 * word of a title looks like an identifier, so only these fixed labels are used. Any other such call counts without a name.
 */
const BUILTIN_TOOL_LABELS: ReadonlySet<string> = new Set(["read", "write", "edit", "apply_patch", "grep", "glob", "find", "ls", "codemode"]);
/** A declared tool's identifier. A sentence, a command or a path never matches. */
const TOOL_IDENTIFIER = /^[A-Za-z][A-Za-z0-9_-]{0,127}$/;

/** How the transport names a Runner whose end nobody could confirm, as when its whole box stops answering. */
const RUNNER_END_UNCONFIRMED = /^(?:Notification transport failed closed: )?runner_process_termination_unconfirmed(?::|$)/;

export interface NativeRunnerLostEvidence extends RunnerReplacedDiagnostic {
  /** Labels of the tool calls that were open, never their arguments or output. Empty when none was open or nameable. */
  toolCalls: string[];
  /** Includes unnamed calls. An upper bound when openCallsExact is false.
   * Legacy rows have no flag and used 512 to mean 512 or more. */
  openCalls: number;
  openCallsExact?: boolean;
  confirmedOpenCalls?: number;
  /** The Runner stopped answering and its end was not confirmed, so no new Runner took over in that run. */
  unconfirmed?: true;
  observedAt: string;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** One label for each open call, from a stored loss record or the open calls: identifiers only, and bounded. */
export function nativeRunnerLostToolCalls(evidence: unknown): string[] {
  const calls = record(evidence).toolCalls;
  return (Array.isArray(calls) ? calls : [])
    .filter((label): label is string => typeof label === "string" && TOOL_IDENTIFIER.test(label)).slice(0, TOOL_CALLS_MAX);
}

/** The run's tool calls as its Runner reports them, and the loss of that Runner while they were open. */
export function createNativeRunnerLossObservation() {
  const open = new Map<string, string | null>();
  let untracked = 0;
  let turnStarted = false;
  let turnFailed = false;
  let lost: (RunnerReplacedDiagnostic & { observedAt: string }) | null = null;
  let piTurnId: string | null = null;
  let piFailure: Omit<NativePiTurnFailure, "toolCalls" | "openCalls" | "openCallsExact" | "confirmedOpenCalls"> | null = null;
  const openCalls = () => ({ toolCalls: nativeRunnerLostToolCalls({ toolCalls: [...open.values()] }),
    openCalls: open.size + untracked, openCallsExact: untracked === 0, ...(untracked ? { confirmedOpenCalls: open.size } : {}) });
  const executionLabel = (payload: Record<string, unknown>): unknown => {
    if (payload.transport === "process" || payload.operation === "execute") return COMMAND_TOOL_LABEL;
    if (payload.transport !== "builtin") return payload.name;
    const name = typeof payload.name === "string" ? payload.name.toLowerCase() : "";
    return BUILTIN_TOOL_LABELS.has(name) ? name : null;
  };
  const start = (id: unknown, label: unknown) => {
    // The first report names the call; a progress report can leave its name or kind out.
    if (typeof id === "string" && open.has(id)) return;
    // Never evict an open write. Beyond the ID budget even progress could be
    // the first sighting of a call. Count it conservatively; a completion we
    // cannot match might be a duplicate, so it cannot reduce this allowance.
    if (typeof id !== "string" || !id || id.length > 1024 || open.size >= OPEN_TOOL_CALLS_MAX) {
      untracked = Math.min(Number.MAX_SAFE_INTEGER - OPEN_TOOL_CALLS_MAX, untracked + 1);
      return;
    }
    open.set(id, typeof label === "string" && TOOL_IDENTIFIER.test(label) ? label : null);
  };
  const forget = () => {
    open.clear();
    untracked = 0;
    lost = piFailure = piTurnId = null;
    turnStarted = turnFailed = false;
  };
  // After a loss, or after Pi ended, a call that ends any other way than normally is the one it cut off: keep it.
  const end = (id: unknown, normally: boolean) => {
    if (typeof id === "string" && (normally || !(lost || piFailure))) open.delete(id);
  };
  return {
    observe(event: { eventType: string; payload: unknown; sourceKind: string; turnId?: string | null }): void {
      const payload = record(event.payload);
      // A reattached controller may see only the driver's terminal. Bind it to its own turn;
      // piTurnFailure still checks the final turn ID and cannot borrow calls from a missed start.
      if (!turnStarted && !turnFailed && event.eventType === "turn.failed" && event.sourceKind === "runner" && event.turnId)
        piTurnId = event.turnId;
      // A silent exit precedes a failed turn with no error (or a lost-on-restore code).
      // Don't borrow an idle exit after a terminal, or override the driver's own failure.
      if (piTurnId && event.turnId === piTurnId && event.sourceKind === "runner" && !turnFailed) {
        const failure = readNativePiTurnFailure(event);
        if (failure) piFailure = { ...failure, observedAt: new Date().toISOString() };
        else if (event.eventType === "turn.failed" && payload.error != null) {
          if (piFailure?.kind === "ended" && record(payload.error).code === "provider_turn_lost_on_restore")
            piFailure.driver = true;
          else piFailure = null;
        }
      }
      switch (event.eventType) {
        case "turn.started":
          // A new turn leaves an earlier one's loss behind. A turn can report its start more than once.
          if (turnFailed) forget();
          piFailure = null;
          piTurnId = event.turnId ?? null;
          turnStarted = true;
          return;
        case "turn.interrupted":
        case "turn.submitted":
          piTurnId = piFailure = null;
          return;
        case "turn.failed":
          if (event.turnId !== piTurnId) piFailure = null;
          turnFailed = true;
          return;
        case "turn.completed":
        case "turn.cancelled":
          forget();
          return;
        case "tool.execution.started":
        case "tool.execution.progressed":
          start(payload.executionId, executionLabel(payload));
          return;
        case "tool.execution.completed":
          end(payload.executionId, payload.status === "completed");
          return;
        // Paperclip's own tools: `{ kind, item: { id, name } }`.
        case "item.started":
        case "item.completed": {
          if (payload.kind !== "dynamicToolCall" && payload.kind !== "mcpToolCall") return;
          const item = record(payload.item);
          if (event.eventType === "item.started") start(item.id, item.name);
          else end(item.id ?? item.tool_use_id, item.is_error !== true);
        }
      }
    },
    runnerReplaced(exit: RunnerReplacedDiagnostic): void {
      lost = { ...exit, observedAt: new Date().toISOString() };
    },
    /** What to record when the turn has failed, with the error that ended the run if one did; null when no Runner was lost during it. */
    evidence(error?: unknown): NativeRunnerLostEvidence | null {
      const unconfirmed = error instanceof Error && RUNNER_END_UNCONFIRMED.test(error.message);
      const loss = unconfirmed ? { exitCode: null, signal: null, unconfirmed: true as const, observedAt: new Date().toISOString() } : lost;
      return loss && turnStarted
        ? { ...openCalls(), ...loss } : null;
    },
    /** A driver exit confirmed by the lost-turn report, before a continuation or a terminal throw. */
    piDriverLoss(): NativePiTurnFailure | null {
      return piFailure?.driver && turnFailed && !lost ? { ...openCalls(), ...piFailure } : null;
    },
    /** Why a Pi turn failed with its Runner alive; null when Pi and its driver gave no reason. */
    piTurnFailure(turnId: string | null | undefined): NativePiTurnFailure | null {
      if (!piFailure || piTurnId !== turnId || !turnFailed || lost) return null;
      return { ...(turnStarted ? openCalls() : { toolCalls: [], openCalls: 0 }), ...piFailure };
    },
  };
}

/**
 * Keep why the turn failed on its running run, for whatever settles the run later. A failed write never fails the turn's end.
 * The save of the work folder waits behind this write, so on a busy row it gives up after a second. The database ends the
 * statement itself, so nothing is written later.
 */
export async function storeNativeTurnLoss(db: Pick<Db, "transaction">, run: { runId: string; companyId: string },
  { runnerLost, piTurnFailure }: { runnerLost: NativeRunnerLostEvidence | null; piTurnFailure: NativePiTurnFailure | null }): Promise<void> {
  const loss = runnerLost ? { nativeRunnerLost: runnerLost } : piTurnFailure ? { nativePiTurnFailure: piTurnFailure } : null;
  if (loss) await db.transaction(async tx => {
    // Not lock_timeout: that bounds each lock wait by itself, and one update can wait for several in a row.
    await tx.execute(sql`set local statement_timeout = '1s'`);
    await tx.update(heartbeatRuns).set({
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(loss)}::jsonb`,
    }).where(and(eq(heartbeatRuns.id, run.runId), eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.status, "running"), sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ? 'nativeRunnerLost')`));
  }).catch(() => undefined);
}

/** Count and name the same calls whether the whole Runner or only Pi ended. */
function nativeOpenToolCallsText(evidence: unknown) {
  const labels = nativeRunnerLostToolCalls(evidence);
  const counted = Number(record(evidence).openCalls);
  const open = Math.max(labels.length, Number.isSafeInteger(counted) ? counted : 0);
  // Every open call counts: any of them can be the one that lost the Runner, and the last one can be harmless.
  const names = [...new Set(labels)].slice(0, TOOL_NAMES_SHOWN_MAX);
  const shown = names.map(name => ({ name, calls: labels.filter(label => label === name).length }));
  const uncertain = record(evidence).openCallsExact === false;
  const confirmed = Number(record(evidence).confirmedOpenCalls);
  const known = uncertain ? Math.max(labels.length, Number.isSafeInteger(confirmed) ? Math.min(confirmed, open) : 0) : open;
  const others = known - shown.reduce((sum, { calls }) => sum + calls, 0);
  const list = [...shown.map(({ name, calls }) => calls > 1 ? `"${name}" (${calls} calls)` : `"${name}"`),
    ...(names.length > 0 && others > 0 ? [`and ${others} more`] : [])].join(", ");
  const legacyLimit = record(evidence).openCallsExact === undefined && open >= OPEN_TOOL_CALLS_MAX;
  const during = uncertain
    ? `, while up to ${open} ${open === 1 ? "tool call was" : "tool calls were"} open (exact count unknown)${list ? `; confirmed: ${list}` : ""}`
    : open === 0 ? "" : open === 1 ? `, during ${list ? `the tool call ${list}` : "a tool call without a known name"}`
    : `, while ${legacyLimit ? "at least " : ""}${open} tool calls were open${list ? `: ${list}` : ""}`;
  const check = `check what ${open === 0 ? "the turn" : open === 1 ? "that tool call" : "each of those tool calls"} left behind`;
  return { during, check };
}

export function nativePiTurnFailureMessage(evidence: unknown): string | null {
  return evidence ? describeNativePiTurnFailure(evidence, nativeOpenToolCallsText(evidence)) : null;
}

/** Match only the plain Pi explanation, never a different or already annotated failure. */
export function projectPiTurnError(error: SQL, piError: string, result: Parameters<typeof piRetryNote>[0]) {
  const note = piRetryNote(result);
  return note ? sql`case when ${heartbeatRuns.status} <> 'cancelled' and ${error} = ${piError}
    then ${piError + note} else ${error} end` : error;
}

/**
 * Ours: a turn whose Runner was lost keeps its ordinary failure code, so the
 * task's usual automatic continuation still applies; only the message names the
 * lost Runner and the tool call it interrupted when one was open. The cause is
 * not known here, so it names the two likely ones: smaller batches help when
 * memory ran out, and do nothing for a command that ends the Runner by itself.
 */
export function nativeRunnerLostTurnMessage(evidence: unknown): string {
  const { during, check } = nativeOpenToolCallsText(evidence);
  if (record(evidence).unconfirmed === true) {
    return `Paperclip lost contact with the runner in the middle of the turn${during}. `
      + "It could not confirm that the runner ended: the box or its machine may have stopped answering. "
      + "That turn did not finish, and the last things it wrote may be missing from the saved files. "
      + `Before you run the same thing again, ${check}.`;
  }
  return `The runner was lost in the middle of the turn${during}. `
    + "Paperclip went on with the task on a new runner, but that turn did not finish, so its work may be incomplete. "
    + "Two causes are likely: the box ran out of memory, or a command ended the runner itself, for example pkill or killall by name. "
    + `Find out which, and ${check}, before you run the same thing again. `
    + "If memory ran out, run heavy work one batch at a time.";
}

/**
 * What to tell a run whose agent's last run on this task lost its Runner, or whose Pi turn failed for a reason of its own. It is
 * read from that run, so every way to the next run has it: the automatic retry, a due monitor or a comment that joined it, and the
 * resume of a held task.
 * A run that ended before its first turn told the agent nothing, so it does not count as the last one: a start often
 * fails like that while the lost box is still being replaced.
 */
export async function previousRunnerLoss(db: Pick<Db, "select">, task: { companyId: string; agentId: string; issueId: string }): Promise<string | null> {
  const [previous] = await db.select({ status: heartbeatRuns.status, lost: sql<unknown>`${heartbeatRuns.resultJson}->'nativeRunnerLost'`,
    piFailure: sql<unknown>`${heartbeatRuns.resultJson}->'nativePiTurnFailure'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.nativeIssueId, task.issueId),
      eq(heartbeatRuns.agentId, task.agentId), isNotNull(heartbeatRuns.startedAt), isNotNull(heartbeatRuns.finishedAt),
      or(eq(heartbeatRuns.status, "succeeded"), sql`${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb`,
        isNotNull(sql`${heartbeatRuns.resultJson}->'nativeRunnerLost'`), isNotNull(sql`${heartbeatRuns.resultJson}->'nativePiTurnFailure'`))))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return previous?.lost ? nativeRunnerLostTurnMessage(previous.lost)
    : previous?.status === "failed" ? nativePiTurnFailureMessage(previous.piFailure) : null;
}
