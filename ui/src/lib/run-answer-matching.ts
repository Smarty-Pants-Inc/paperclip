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
  /** Comment id → the final occurrence keys it carries. */
  finalsByComment: Map<string, string[]>;
}

/**
 * The text a final has once saved as a comment: made-up-host links rewritten
 * as the server rewrites an agent's comment, compared with runs of
 * whitespace as one space and none at the ends.
 */
export function savedFormText(text: string, companyPrefix?: string | null): string {
  return comparableText(relativizeInventedHostLinks(text, { companyPrefix: companyPrefix ?? null, ownOrigin: null }));
}

function comparableText(text: string): string {
  return text.trim().replace(/\s+/g, " ");
}

/**
 * Pairs the comments and finals of ONE run, each at most once. A comment's
 * recorded identity (source events, item ids) is used first; the saved form
 * of the text pairs the rest, in order. Pass finals in transcript order and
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
    finalsByComment.set(commentId, [...(finalsByComment.get(commentId) ?? []), finalKey]);
  };
  for (const comment of comments) {
    const events = new Set(comment.sourceEventIds ?? []);
    const items = new Set(comment.itemIds ?? []);
    if (events.size === 0 && items.size === 0) continue;
    for (const final of finals) {
      if (commentByFinal.has(final.key)) continue;
      if ((final.sourceEventId && events.has(final.sourceEventId)) || (final.itemId && items.has(final.itemId))) {
        pair(final.key, comment.id);
      }
    }
  }
  const texts = new Map(finals.map(final => [final.key, savedFormText(final.text, companyPrefix)]));
  for (const comment of comments) {
    if (finalsByComment.has(comment.id)) continue;
    // A comment is already in saved form.
    const body = comparableText(comment.body);
    if (!body) continue;
    const final = finals.find(candidate => !commentByFinal.has(candidate.key) && texts.get(candidate.key) === body);
    if (final) pair(final.key, comment.id);
  }
  return { commentByFinal, finalsByComment };
}
