import { and, eq, isNull, or, sql } from "drizzle-orm";
import { companyObservability, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { rememberTold, SIGN_IN_LABELS, signInLabel, signInsOf, wasTold, withoutHoldingUp } from "../comment-sign-ins.js";
import { primaryAgentOf } from "../primary-agent.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";

const FRESH_SESSION_MESSAGES = 20;
// Programs that copy transcripts elsewhere cut the note off at its first words, up to "sign-ins": keep them.
const HEADING = "[Paperclip note, not from the person: which of their sign-ins each message came through, and since when that sign-in exists. Only this person and you, their primary agent, are shown it; do not repeat it where others can read it, nor in your thinking.]";
const KEPT = "[Paperclip note: which sign-ins this person's messages came through is not kept here.]";
const LABELS = SIGN_IN_LABELS.join("|");
const ID = "[0-9a-f]{8}-[0-9a-f-]{27}", TIME = "\\d\\d\\d\\d-\\d\\d-\\d\\d \\d\\d:\\d\\d:\\d\\d";
/** One line of the note, as `readTurnSignInNote` writes it. Only our own labels: a person's similar line stays as it is. */
const LINE = `- (?:${LABELS}), since ${TIME} UTC: message ${ID}(?:, ${ID})*`;
/** A line break as it is, or as a string inside JSON has it. */
const BREAK = "(?:\\n|\\\\+n)";

// What a command prints, for example, is saved only up to a length, or from the middle on. So a copy can end and begin anywhere.
/** `text` as far as it goes, and `rest` only behind the whole of it. */
const asFarAs = (text: string, rest = "") => [...text].reduceRight((next, char) => `(?:${char}${next})?`, rest);
/** The other way round: `pattern` from wherever in it a copy begins, and `front` only before the whole of it. */
const fromWithin = (pattern: string, front = "") => pattern.match(/\\?./g)!.reduce((before, char) => `(?:${before}${char})?`, front);
/** Every start of a label, the longest first. It counts only where no word goes on: a list of someone's own keeps its words. */
const LABEL_STARTS = SIGN_IN_LABELS.flatMap(label => [...label].map((_, end) => label.slice(0, end + 1))).sort((a, b) => b.length - a.length).join("|");
const LABEL_ENDS = SIGN_IN_LABELS.flatMap(label => [...`- ${label}`].map((_, start) => `- ${label}`.slice(start))).join("|");
const MORE_IDS = "(?:, [0-9a-f-]{0,36}(?![A-Za-z]))*,?";
const TIME_CUT = `[\\d-]{0,10}(?: [\\d:]{0,8})?${asFarAs(" UTC: message ", `[0-9a-f-]{0,36}${MORE_IDS}`)}`;
/** Lines behind a part that is ours for sure: each may be cut off, and any space may stand before it. */
const LINES_CUT = `(?:(?:\\s|\\\\+[nrt])*- (?:(?:${LABELS}),${asFarAs(" since ", TIME_CUT)}|(?:${LABEL_STARTS})(?![A-Za-z])))`;
/**
 * Where a copy begins that lacks its front: a text's start, also behind an exit code; behind a quote or the mark of what was left
 * out; or any line, as `cut -c` prints them, unless it begins with a whole time, as a line of a log does.
 */
const BEGINS = `(?:(?<=^(?:exit code \\d+\\n)?${BREAK}?|["\\]…*](?:\\s|\\\\{1,8}[nrt]){0,4})|(?<=${BREAK})(?!${TIME}|${TIME.slice(-14)} ))`;
/** There the end of a line is enough, from its time's last digit to the start of its first id. Ids alone could be anybody's, unless a line of ours follows. */
const LINE_END = `${BEGINS}(?:${fromWithin(`, since ${TIME.slice(0, -2)}`, `(?:${LABEL_ENDS})?`)}\\d UTC: message [0-9a-f]{8}-[0-9a-f-]{0,27}${MORE_IDS}`
  + `|${fromWithin(" UTC: message ")},? ?[0-9a-f-]{1,36}(?:, ${ID})*${BREAK}- (?:${LABELS}), since ${TIME_CUT})`;
const HEADING_END = "nor in your thinking.]";
const HEAD = `(?:${HEADING.slice(0, -HEADING_END.length).replace(/[[.]/g, "\\$&")})?${HEADING_END.replace(/[\].]/g, "\\$&")}`;
const NOTE = new RegExp(`${HEAD}${LINES_CUT}+|${LINE_END}${LINES_CUT}*|${LINE}(?:${BREAK}${LINE})*`, "g");
/** Most texts hold none of these, and are spared the long search. */
const MAYBE = /UTC: message |, since \d|thinking\.\]/;

/**
 * Whoever may read a run may read its saved events; the note is for two. They keep one fixed line in its place: not the
 * words, and not which messages belong together.
 */
export function withoutSignInNote<T>(value: T): T {
  if (typeof value === "string") return (MAYBE.test(value) ? value.replace(NOTE, KEPT) : value) as T;
  if (Array.isArray(value)) return value.map(withoutSignInNote) as T;
  return value && typeof value === "object"
    ? Object.fromEntries(Object.entries(value).map(([key, item]) => [key, withoutSignInNote(item)])) as T : value;
}

const stringIds = (value: unknown) => (Array.isArray(value) ? value : [value]).filter((id): id is string => typeof id === "string" && id.length > 0);

/**
 * The note that stands beside a person's messages in their primary agent's turn. It joins the turn at the last hop, and
 * the run's saved events leave it out (withoutSignInNote), because others may read a run. Null unless the run is the
 * person's own conversation with their own primary agent, acts for that person and was opened by a message of theirs:
 * another agent may write there too, and reads the answer. Null as well when the turn's text goes to a tool outside.
 *
 * `messageId` names the one message steered into a live turn. Without it, the note covers the messages that opened the
 * turn, and a session that starts fresh also gets the person's latest ones of this conversation (since the last /new),
 * because it holds no earlier note. A turn never waits long for it (withoutHoldingUp).
 */
export function turnSignInNote(db: Pick<Db, "select">, input: TurnInput): Promise<string | null> {
  return withoutHoldingUp(db, tx => readTurnSignInNote(tx, input));
}

type TurnInput = { companyId: string; runId: string; messageId?: string };

async function readTurnSignInNote(db: Db, input: TurnInput): Promise<string | null> {
  const [run] = await db.select({
    agentId: heartbeatRuns.agentId, responsibleUserId: heartbeatRuns.responsibleUserId, issueId: issues.id,
    personId: issues.conversationUserId, boundaryId: issues.conversationBoundaryCommentId,
    wakeCommentIds: sql<unknown>`${heartbeatRuns.contextSnapshot}->'wakeCommentIds'`,
    wakeCommentId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'wakeCommentId'`,
    firstTurnQueuedInput: sql<unknown>`${heartbeatRuns.contextSnapshot}->'firstTurnQueuedInput'`,
    resumed: sql<boolean>`${heartbeatRuns.contextSnapshot}#>'{executionContinuation,resumeDelta}' is not null`,
    // The harness this run was started with; the agent's own setting can differ (a pool of accounts) or have changed since.
    provider: sql<{ kind?: string; agent?: string } | null>`${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,provider}'`,
    // A change since the run started doesn't reach the harness that is already running: count it as exporting.
    exported: sql<boolean>`exists (select 1 from ${companyObservability} where ${companyObservability.companyId} = ${heartbeatRuns.companyId}
      and ((${companyObservability.enabled} and ${companyObservability.capture}->'userPrompts' = 'true'::jsonb)
        or ${companyObservability.updatedAt} > ${heartbeatRuns.startedAt}))`,
  }).from(heartbeatRuns).innerJoin(issues, and(
    eq(issues.companyId, heartbeatRuns.companyId),
    or(eq(issues.id, heartbeatRuns.nativeIssueId), and(isNull(heartbeatRuns.nativeIssueId), eq(issues.id, heartbeatRuns.issueId))),
    eq(issues.conversationAgentId, heartbeatRuns.agentId),
  )).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
  if (!run?.personId || run.responsibleUserId !== run.personId) return null;
  if (await primaryAgentOf(db, input.companyId, run.personId) !== run.agentId) return null;
  // Pi is the one harness here that never reports to such a tool (execution-configuration.ts).
  if (run.exported && run.provider?.kind !== "pi_rpc" && !(run.provider?.kind === "acpx" && run.provider.agent === "pi")) return null;

  const scope = { companyId: input.companyId, issueId: run.issueId, userId: run.personId };
  // The opening of a turn puts the chat's agent on the search's list (rememberTold), also when it gets no note itself, and commits
  // that before the note leaves. A message that joins the turn only asks: its caller's transaction can still be rolled back.
  if (!input.messageId) await rememberTold(db, scope);
  else if (!await wasTold(db, scope)) return null;
  const opening = input.messageId ? [input.messageId] : [...new Set([
    ...stringIds(run.wakeCommentIds), ...stringIds(run.wakeCommentId),
    ...(readFirstTurnQueuedInputReceipt({ id: input.runId, contextSnapshot: { firstTurnQueuedInput: run.firstTurnQueuedInput } })?.commentIds ?? []),
  ])];
  const opened = opening.length ? await signInsOf(db, { ...scope, commentIds: opening }, opening.length) : [];
  if (!opened.length) return null;
  const earlier = input.messageId || run.resumed ? [] : await signInsOf(db, { ...scope, afterCommentId: run.boundaryId }, FRESH_SESSION_MESSAGES);
  const rows = new Map([...opened, ...earlier].map(row => [row.commentId, row]));

  // By the exact time: two sign-ins of the same second are two lines, though they read the same.
  const groups = new Map<string, { words: string; ids: string[] }>();
  for (const row of rows.values()) {
    const at = row.signedInAt.toISOString(), key = `${signInLabel(row)} ${at}`;
    const group = groups.get(key) ?? { words: `${signInLabel(row)}, since ${at.slice(0, 19).replace("T", " ")} UTC`, ids: [] };
    group.ids.push(row.commentId);
    groups.set(key, group);
  }
  return [HEADING, ...[...groups.values()].map(({ words, ids }) => `- ${words}: message ${ids.join(", ")}`)].join("\n");
}
