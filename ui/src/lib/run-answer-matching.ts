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
  /** Steering slot (segment after the last steer before it) when known. */
  steeringSlot?: number;
}

/** A comment the run wrote on the task, deleted ones included. */
export interface RunSavedComment {
  id: string;
  body: string;
  /** Final events the server recorded this comment as carrying. */
  sourceEventIds?: readonly string[];
  /** Native item ids the comment's reply key or receipt names. */
  itemIds?: readonly string[];
  /** Steering slot (segment after the last steer before it) when known. */
  steeringSlot?: number;
  /** The server's separate read says this carrier was deleted. */
  deleted?: boolean;
  /** The server's separate read says this carrier row was masked or quarantined. */
  masked?: boolean;
  /** The server recorded a reuse decision assigning an existing comment to its final. */
  reused?: boolean;
}

export interface RunAnswerMatches {
  /** Final occurrence key → the comment that carries it. */
  commentByFinal: Map<string, string>;
  /** Final occurrence key → the comment that carries it by recorded source/held-final identity. */
  recordedCommentByFinal: Map<string, string>;
  /** Comment id → the final occurrence key it carries. */
  finalsByComment: Map<string, string[]>;
  /**
   * A comment has no recorded identity, no text to compare and no known
   * steering slot (a deleted comment's body is blank). It may carry any final
   * of the run, so no final can be shown to be unsaved.
   */
  unknownCarrier: boolean;
  /**
   * A deleted, masked or blank comment with no recorded identity may carry any
   * final only in its own heard steering slot. Finals in other slots are
   * independent and stay visible.
   */
  unknownCarrierSlots: ReadonlySet<number>;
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
 * that carries a final answer within longer prose. A saved comment must also
 * render the same link destinations as the final it carries: a link to a
 * different destination is a different answer, not a longer copy of this one.
 */
function holdsWholeLines(text: string, part: string, companyPrefix?: string | null, linkScope: "whole" | "span" = "whole"): boolean {
  const normalizeLine = (line: string) => line.trim().replace(/\s+/g, " ");
  const partLines = part.split(/\r?\n/).map(normalizeLine).filter(Boolean);
  if (partLines.length === 0) return false;
  const textLines = text.split(/\r?\n/).filter(line => line.trim());
  const destinations = (value: string) => {
    const normalized = exactText(relativizeInventedHostLinks(value, { companyPrefix: companyPrefix ?? null, ownOrigin: null }))
      .replace(/```[\s\S]*?```/g, " ").replace(/`[^`\n]*`/g, " ");
    const found: string[] = [];
    const pattern = /!?\[[^\]\n]*\]\(\s*(<[^>\n]*>|[^)\s]+)(?:\s+(?:"[^"]*"|'[^']*'|\([^)]*\)))?\s*\)|<([a-z][a-z0-9+.-]*:[^>\s]+)>|(https?:\/\/[^\s<>()[\]\"'`]+)|(?:^|\n)\s{0,3}\[[^\]\n]+\]:\s*(<[^>\n]*>|\S+)/gi;
    for (const match of normalized.matchAll(pattern)) {
      const raw = (match[1] ?? match[2] ?? match[3] ?? match[4] ?? "").trim().replace(/^<|>$/g, "");
      if (raw && !raw.startsWith("#")) found.push(raw);
    }
    return found;
  };
  // A combined comment carrying another answer's links is still the same
  // answer for this part: compare destinations of the matched answer span.
  // A comment holding only this final keeps the whole-comment link check so
  // appended prose with a different link does not join it.
  const expected = destinations(part);
  if (linkScope === "whole") {
    const actual = destinations(text);
    return expected.length === actual.length && expected.every((destination, index) => destination === actual[index]);
  }
  for (let start = 0; start + partLines.length <= textLines.length; start += 1) {
    if (!partLines.every((line, index) => normalizeLine(textLines[start + index]!) === line)) continue;
    const actual = destinations(textLines.slice(start, start + partLines.length).join("\n"));
    if (expected.length === actual.length && expected.every((destination, index) => destination === actual[index]))
      return true;
  }
  return false;
}

function wholeLineSpans(text: string, part: string): Array<{ start: number; end: number }> {
  const normalizeLine = (line: string) => line.trim().replace(/\s+/g, " ");
  const partLines = part.split(/\r?\n/).map(normalizeLine).filter(Boolean);
  if (partLines.length === 0) return [];
  const textLines = text.split(/\r?\n/).filter(line => line.trim());
  const spans: Array<{ start: number; end: number }> = [];
  for (let start = 0; start + partLines.length <= textLines.length; start += 1) {
    if (partLines.every((line, index) => normalizeLine(textLines[start + index]!) === line))
      spans.push({ start, end: start + partLines.length });
  }
  return spans;
}

function spansOverlap(a: { start: number; end: number }, b: { start: number; end: number }): boolean {
  return a.start < b.end && b.start < a.end;
}

function sameSteeringSlot(comment: RunSavedComment, final: RunFinalOccurrence): boolean {
  return comment.steeringSlot === undefined || final.steeringSlot === undefined
    || comment.steeringSlot === final.steeringSlot;
}

type WholeLineSpan = { start: number; end: number };

/**
 * Allocates ONE whole-line span per final in a combined comment, leaving room
 * for the others. A final whose text repeats on several lines may occupy only
 * one of those spans, so another final can still use the remaining lines.
 */
function allocateWholeLineSpans(
  candidates: readonly { key: string; required: boolean; spans: readonly WholeLineSpan[] }[],
): Map<string, WholeLineSpan> {
  const ordered = [...candidates].sort((a, b) =>
    a.spans.length - b.spans.length || Number(b.required) - Number(a.required));
  const requiredWeight = ordered.length + 1;
  let best = new Map<string, WholeLineSpan>();
  let bestScore = -1;
  let visited = 0;
  const visit = (index: number, taken: WholeLineSpan[], assigned: Map<string, WholeLineSpan>) => {
    if (visited++ > 10_000) return;
    if (index === ordered.length) {
      let required = 0;
      let open = 0;
      for (const [key] of assigned) {
        if (ordered.find(candidate => candidate.key === key)?.required) required += 1;
        else open += 1;
      }
      const score = required * requiredWeight + open;
      if (score > bestScore) {
        bestScore = score;
        best = new Map(assigned);
      }
      return;
    }
    const candidate = ordered[index]!;
    for (const span of candidate.spans) {
      if (taken.some(other => spansOverlap(span, other))) continue;
      assigned.set(candidate.key, span);
      visit(index + 1, [...taken, span], assigned);
      assigned.delete(candidate.key);
    }
    // Leave this final unassigned if no span remains; another allocation may fit it.
    visit(index + 1, taken, assigned);
  };
  visit(0, [], new Map());
  return best;
}

/**
 * Pairs the comments and finals of ONE run, each at most once. A comment's
 * recorded identity is used first (a source event before a native item id);
 * then the saved form of the text pairs the rest, exact matches before
 * whitespace-insensitive ones, in order. Pass finals in transcript order and
 * comments in the order they were saved.
 */
/** Whether an unpaired final in this steering slot may be carried by an unknown withdrawn comment. */
export function unknownCarrierCoversSlot(
  matches: Pick<RunAnswerMatches, "unknownCarrier" | "unknownCarrierSlots">,
  steeringSlot?: number,
): boolean {
  if (matches.unknownCarrier) return true;
  if (matches.unknownCarrierSlots.size === 0) return false;
  return steeringSlot === undefined || matches.unknownCarrierSlots.has(steeringSlot);
}

export function matchRunAnswers(
  finals: readonly RunFinalOccurrence[],
  comments: readonly RunSavedComment[],
  companyPrefix?: string | null,
): RunAnswerMatches {
  const commentByFinal = new Map<string, string>();
  const recordedCommentByFinal = new Map<string, string>();
  const finalsByComment = new Map<string, string[]>();
  const ownedByComment = new Map<string, string[]>();
  const pair = (finalKey: string, commentId: string) => {
    // Each final occurrence has at most one owning comment.
    if (commentByFinal.has(finalKey)) return;
    commentByFinal.set(finalKey, commentId);
    const owned = ownedByComment.get(commentId) ?? [];
    owned.push(finalKey);
    ownedByComment.set(commentId, owned);
  };
  const open = (final: RunFinalOccurrence) => !commentByFinal.has(final.key);
  for (const comment of comments) {
    const events = new Set(comment.sourceEventIds ?? []);
    const items = new Set(comment.itemIds ?? []);
    // A recorded source pairs a comment with its final only inside the same heard steering slot
    // when the decision reused an existing comment; an older cross-slot reuse decision must not
    // steal a final from another answer. A created comment's exact receipt stays authoritative.
    const recordedSlotMatches = (candidate: RunFinalOccurrence) => comment.reused !== true || sameSteeringSlot(comment, candidate);
    const byEvent = finals.filter(candidate => open(candidate) && recordedSlotMatches(candidate) &&
      Boolean(candidate.sourceEventId) && events.has(candidate.sourceEventId!));
    const recorded = byEvent.length > 0 ? byEvent
      : finals.filter(candidate => open(candidate) && recordedSlotMatches(candidate) &&
        Boolean(candidate.itemId) && items.has(candidate.itemId!));
    for (const final of recorded) {
      pair(final.key, comment.id);
      recordedCommentByFinal.set(final.key, comment.id);
    }
  }
  const exact = new Map(finals.map(final => [final.key, savedFormText(final.text, companyPrefix)]));
  const textOwned = new Set<string>();
  for (const [form, text] of [[exactText, (key: string) => exact.get(key)!], [looseText, (key: string) => looseText(exact.get(key)!)]] as const) {
    for (const comment of comments) {
      // Fork: a final that is the comment's whole body still owns it when the comment already carries
      // recorded finals whose lines all sit inside that body, so the saved body is drawn once (split reply).
      if (ownedByComment.has(comment.id) && !(ownedByComment.get(comment.id) ?? []).every(key => {
        const owned = finals.find(final => final.key === key);
        return owned !== undefined && holdsWholeLines(comment.body, savedFormText(owned.text, companyPrefix), companyPrefix, "span");
      })) continue;
      // A comment is already in saved form.
      const body = form(comment.body);
      if (!body) continue;
      const final = finals.find(candidate => open(candidate) && sameSteeringSlot(comment, candidate) &&
        text(candidate.key) === body);
      if (final) {
        pair(final.key, comment.id);
        textOwned.add(comment.id);
      }
    }
  }
  // A reused comment can hold several finals within longer prose, in order.
  // Pair each final only when exactly one comment holds it whole-line, so an
  // ambiguous quote stays unsaved rather than stealing; a comment owns every
  // final assigned to it and no final is paired twice.
  const heldByComment = new Map<string, string[]>();
  for (const comment of comments) {
    if (textOwned.has(comment.id) || !exactText(comment.body)) continue;
    const lineHeld = finals.filter(final => sameSteeringSlot(comment, final) &&
      holdsWholeLines(comment.body, savedFormText(final.text, companyPrefix), companyPrefix, "span"));
    const scope = lineHeld.length > 1 ? "span" : "whole";
    // A comment already owns its recorded finals. It may only own another final
    // by text when that final occupies a separate whole-line span, not a line
    // inside a final it already carries. Allocate one span per final so repeated
    // lines leave room for each answer that shares them.
    const candidates: { key: string; required: boolean; spans: readonly WholeLineSpan[] }[] = [];
    for (const key of ownedByComment.get(comment.id) ?? []) {
      const owned = finals.find(final => final.key === key);
      if (!owned) continue;
      const form = savedFormText(owned.text, companyPrefix);
      if (!holdsWholeLines(comment.body, form, companyPrefix, "span")) continue;
      const spans = wholeLineSpans(comment.body, form);
      if (spans.length) candidates.push({ key: owned.key, required: true, spans });
    }
    const eligible: RunFinalOccurrence[] = [];
    for (const final of finals) {
      if (!open(final) || !sameSteeringSlot(comment, final)) continue;
      const form = savedFormText(final.text, companyPrefix);
      if (!holdsWholeLines(comment.body, form, companyPrefix, scope)) continue;
      const spans = wholeLineSpans(comment.body, form);
      if (!spans.length) continue;
      eligible.push(final);
      candidates.push({ key: final.key, required: false, spans });
    }
    const assigned = allocateWholeLineSpans(candidates);
    const held = eligible.filter(final => assigned.has(final.key));
    if (held.length) heldByComment.set(comment.id, held.map(final => final.key));
  }
  for (const final of finals) {
    if (!open(final)) continue;
    const holders = [...heldByComment.entries()].filter(([, keys]) => keys.includes(final.key)).map(([id]) => id);
    if (holders.length === 1) pair(final.key, holders[0]!);
  }
  const order = new Map(finals.map((final, index) => [final.key, index]));
  for (const comment of comments) {
    const owned = ownedByComment.get(comment.id);
    if (!owned?.length) continue;
    finalsByComment.set(comment.id, [...owned].sort((a, b) => (order.get(a) ?? 0) - (order.get(b) ?? 0)));
  }
  const unknownCarrierSlots = new Set<number>();
  let unknownCarrier = false;
  for (const comment of comments) {
    if (finalsByComment.has(comment.id)) continue;
    if (!(comment.deleted || comment.masked || (!exactText(comment.body) &&
      !(comment.sourceEventIds?.length || comment.itemIds?.length)))) continue;
    if (comment.steeringSlot === undefined) unknownCarrier = true;
    else unknownCarrierSlots.add(comment.steeringSlot);
  }
  return { commentByFinal, recordedCommentByFinal, finalsByComment, unknownCarrier, unknownCarrierSlots };
}
