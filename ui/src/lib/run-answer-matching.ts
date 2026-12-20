import { relativizeInventedHostLinks } from "@paperclipai/shared/agent-invented-host-links";

/**
 * Pairs a run's saved comments with the native final messages they came from.
 * This is the thread's one matcher: a final that a comment carries is drawn
 * as that comment, and every other final of the turn is drawn once as prose.
 */

/** A completed native final message of the run. */
export interface RunFinalOccurrence {
  /** Stable key for the occurrence (the thread's message item id). */
  key: string;
  sourceEventId?: string | null;
  itemId?: string | null;
  text: string;
}

/** A comment the run wrote on the task, deleted ones included. */
export interface RunSavedComment {
  id: string;
  body: string;
  /** Final events the server recorded this comment as carrying. */
  sourceEventIds?: readonly string[];
  /** Native item ids the comment's reply key or receipt names. */
  itemIds?: readonly string[];
}

export interface RunAnswerMatches {
  /** Final occurrence key → the comment that carries it. */
  commentByFinal: Map<string, string>;
  /** Comment id → the final occurrence key it carries. */
  finalsByComment: Map<string, string[]>;
  /**
   * A comment has no recorded identity and no text to compare (a deleted
   * comment's body is blank). It may carry any final of the run, so no final
   * can be shown to be unsaved.
   */
  unknownCarrier: boolean;
}

/**
 * The text a final has once saved as a comment: made-up-host links rewritten
 * as the server rewrites an agent's comment, line endings as LF, no
 * whitespace at the ends.
 */
export function savedFormText(text: string, companyPrefix?: string | null): string {
  return exactText(relativizeInventedHostLinks(text, { companyPrefix: companyPrefix ?? null, ownOrigin: null }));
}

function exactText(text: string): string {
  return text.replace(/\r\n?/g, "\n").trim();
}

/** Runs of whitespace as one space: a looser comparison, used only after exact matches. */
function looseText(text: string): string {
  return text.trim().replace(/\s+/g, " ");
}

/**
 * The text holds every line of `part`, as whole lines in order (spacing
 * ignored). This is the server's `holdsWholeLines` rule for a reused comment
 * that carries a final answer within longer prose.
 */
function holdsWholeLines(text: string, part: string): boolean {
  const lines = (value: string) => value.split(/\r?\n/).map(line => line.trim().replace(/\s+/g, " ")).filter(Boolean).join("\n");
  const whole = lines(part);
  return whole.length > 0 && `\n${lines(text)}\n`.includes(`\n${whole}\n`);
}

/**
 * Pairs the comments and finals of ONE run, each at most once. A comment's
 * recorded identity is used first (a source event before a native item id);
 * then the saved form of the text pairs the rest, exact matches before
 * whitespace-insensitive ones, in order. Pass finals in transcript order and
 * comments in the order they were saved.
 */
export function matchRunAnswers(
  finals: readonly RunFinalOccurrence[],
  comments: readonly RunSavedComment[],
  companyPrefix?: string | null,
): RunAnswerMatches {
  const commentByFinal = new Map<string, string>();
  const finalsByComment = new Map<string, string[]>();
  const pair = (finalKey: string, commentId: string) => {
    commentByFinal.set(finalKey, commentId);
    finalsByComment.set(commentId, [finalKey]);
  };
  const open = (final: RunFinalOccurrence) => !commentByFinal.has(final.key);
  for (const comment of comments) {
    const events = new Set(comment.sourceEventIds ?? []);
    const items = new Set(comment.itemIds ?? []);
    const final = finals.find(candidate => open(candidate) && Boolean(candidate.sourceEventId) && events.has(candidate.sourceEventId!)) ??
      finals.find(candidate => open(candidate) && Boolean(candidate.itemId) && items.has(candidate.itemId!));
    if (final) pair(final.key, comment.id);
  }
  const exact = new Map(finals.map(final => [final.key, savedFormText(final.text, companyPrefix)]));
  for (const [form, text] of [[exactText, (key: string) => exact.get(key)!], [looseText, (key: string) => looseText(exact.get(key)!)]] as const) {
    for (const comment of comments) {
      if (finalsByComment.has(comment.id)) continue;
      // A comment is already in saved form.
      const body = form(comment.body);
      if (!body) continue;
      const final = finals.find(candidate => open(candidate) && text(candidate.key) === body);
      if (final) pair(final.key, comment.id);
    }
  }
  // A reused comment can hold a final within longer prose with no recorded
  // source. Pair it only when exactly one pending final and one pending
  // comment fit, so an ambiguous quote stays unsaved rather than stealing.
  for (const comment of comments) {
    if (finalsByComment.has(comment.id) || !exactText(comment.body)) continue;
    const held = finals.filter(final => open(final) &&
      holdsWholeLines(comment.body, savedFormText(final.text, companyPrefix)));
    if (held.length !== 1) continue;
    const final = held[0]!;
    const holders = comments.filter(other => !finalsByComment.has(other.id) && exactText(other.body) &&
      holdsWholeLines(other.body, savedFormText(final.text, companyPrefix)));
    if (holders.length === 1) pair(final.key, comment.id);
  }
  const unknownCarrier = comments.some(comment => !finalsByComment.has(comment.id) && !exactText(comment.body) &&
    !(comment.sourceEventIds?.length || comment.itemIds?.length));
  return { commentByFinal, finalsByComment, unknownCarrier };
}
