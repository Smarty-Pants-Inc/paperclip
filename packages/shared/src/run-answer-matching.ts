import { relativizeInventedHostLinks } from "./agent-invented-host-links.js";

/**
 * Pairs a run's saved comments with the native final messages they came from.
 * The thread draws every saved comment once, hides a final that a comment
 * carries, and draws every other final once as prose. The server and the
 * thread call this one function, so they pair the same way.
 */

/** A completed native final message of the run. */
export interface RunFinalOccurrence {
  /** Stable key for the occurrence (the thread's message item id, or the event id). */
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

/** What saving does to agent text (issueService.addComment). */
export interface RunAnswerSaveForm {
  /** The task's company prefix, for rewriting made-up-host links. */
  companyPrefix?: string | null;
  /** The instance's own public origin, when known. */
  ownOrigin?: string | null;
  /** The server's redaction of its own user names, when available. */
  redact?: (text: string) => string;
}

/**
 * The text a final would have once saved as a comment: made-up-host links
 * rewritten as the server rewrites an agent's comment, line endings as LF,
 * and whitespace removed at both ends (the progress tool trims its note).
 */
export function savedFormText(text: string, form: RunAnswerSaveForm = {}): string {
  let result = relativizeInventedHostLinks(text.replace(/\r\n?/g, "\n"), {
    companyPrefix: form.companyPrefix ?? null,
    ownOrigin: form.ownOrigin ?? null,
  });
  if (form.redact) result = form.redact(result);
  return result.trim();
}

export interface RunAnswerMatches {
  /** Final occurrence key → the comment that carries it. */
  commentByFinal: Map<string, string>;
  /** Comment id → the final occurrence keys it carries. */
  finalsByComment: Map<string, string[]>;
}

/**
 * Pairs comments with finals of ONE run. A comment's recorded identity
 * (source events, item ids) is used first; the saved form of the text is
 * the fallback for the rest, one final per comment and one comment per
 * final, in order. Nothing else is ever vetoed.
 */
export function matchRunAnswers(
  finals: readonly RunFinalOccurrence[],
  comments: readonly RunSavedComment[],
  form: RunAnswerSaveForm = {},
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
  const texts = new Map(finals.map(final => [final.key, savedFormText(final.text, form)]));
  for (const comment of comments) {
    if (finalsByComment.has(comment.id)) continue;
    // The comment is already in saved form; only line endings and the ends differ.
    const body = comment.body.replace(/\r\n?/g, "\n").trim();
    if (!body) continue;
    const final = finals.find(candidate => !commentByFinal.has(candidate.key) && texts.get(candidate.key) === body);
    if (final) pair(final.key, comment.id);
  }
  return { commentByFinal, finalsByComment };
}
