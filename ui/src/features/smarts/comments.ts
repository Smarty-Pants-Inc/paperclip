/**
 * The editor marks the words and asks a "provider" for everything else. The mark is part of the page and carries the
 * comment's id; what people and agents say is Paperclip's own (server/src/smarts/comments.ts).
 */
import { type BaseSelection, type CommentId, computed, signal, type Store, Subject, TextSelection, Y } from "smarts-editor";

import type { SmartComments, SmartThread } from "./smarts-api";

/** `writing`: only this person sees it, until they send it. */
export type Thread = Omit<SmartThread, "state" | "prefix" | "suffix" | "marked"> & { state: SmartThread["state"] | "writing" };

/** What the comments need from the server. Each of them throws with words for the person if it didn't work. */
export type CommentsApi = {
  begin: (comment: { thread: string; quote: string; line: string | null; text: string }) => Promise<void>;
  answer: (thread: string, text: string) => Promise<void>;
  ask: (thread: string, comment: string) => Promise<void>;
  resolve: (thread: string) => Promise<void>;
};

const DAY_MS = 24 * 60 * 60 * 1000;
/** A UUID that says when it was made (version 7). */
function newId(): string {
  const b = crypto.getRandomValues(new Uint8Array(16));
  new DataView(b.buffer).setUint32(0, Math.floor(Date.now() / 0x10000));
  new DataView(b.buffer).setUint16(4, Date.now() % 0x10000);
  b[6] = (b[6]! & 0x0f) | 0x70;
  b[8] = (b[8]! & 0x3f) | 0x80;
  return [...b].map(n => n.toString(16).padStart(2, "0")).join("").replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
}
const madeAt = (id: string) => (/^[0-9a-f]{8}-[0-9a-f]{4}-7/.test(id) ? parseInt(id.slice(0, 8) + id.slice(9, 13), 16) : 0);

const oneSpace = (s: string) => s.replace(/\s+/g, " ").trim();
/** Whether `there`, what stands before (or after) some words on the page, can be what `known` says of the finished text. */
const fits = (there: string, known: string, before: boolean) => {
  const [a, b] = [oneSpace(there), oneSpace(known)], n = Math.min(a.length, b.length);
  return before ? a.slice(a.length - n) === b.slice(b.length - n) : a.slice(0, n) === b.slice(0, n);
};

/** The text of every line on a page and of every cell of its tables, from its first to its last. */
function textsIn(page: Y.Doc): Y.Text[] {
  const blocks = page.getMap<Y.Map<unknown>>('blocks');
  const below = (block: Y.Map<unknown> | undefined): Y.Text[] => {
    const own = [...(block?.entries() ?? [])].filter(([key]) => key === 'prop:text' || /^prop:cells\..*\.text$/.test(key)).map(([, text]) => text);
    const children = block?.get('sys:children');
    return [...own.filter(text => text instanceof Y.Text), ...(children instanceof Y.Array ? (children.toArray() as string[]).flatMap(id => below(blocks.get(id))) : [])];
  };
  return below([...blocks.values()].find(block => block.get('sys:flavour') === 'affine:page'));
}

/** Every mark on a page: which comment, in which line, and where in it. `on`: it isn't resolved. */
function marksIn(page: Y.Doc) {
  return textsIn(page).flatMap(text => {
    let at = 0;
    return (text.toDelta() as { insert: unknown; attributes?: object }[]).flatMap(d => {
      const from = at, length = typeof d.insert === 'string' ? d.insert.length : 1;
      at += length;
      const words = typeof d.insert === 'string' ? d.insert : '';
      return Object.entries(d.attributes ?? {}).filter(([k]) => k.startsWith('comment-')).map(([key, on]) => ({ id: key.slice(8), key, on: on === true, text, from, length, words }));
    });
  });
}

/** Where the words of a comment without a mark are, if there is no doubt: only once with the same words before and after them. */
function placeIn(texts: Y.Text[], { quote, prefix, suffix }: SmartThread) {
  const places = texts.flatMap(text => {
    const line = text.toString(), found: { text: Y.Text; from: number; length: number }[] = [];
    for (let from = quote ? line.indexOf(quote) : -1; from >= 0; from = line.indexOf(quote, from + 1)) {
      if (fits(line.slice(0, from), prefix, true) && fits(line.slice(from + quote.length), suffix, false)) found.push({ text, from, length: quote.length });
    }
    return found;
  });
  return places.length === 1 ? places[0]! : null;
}

export class Comments {
  readonly threads$ = signal<Thread[]>([]);
  /** The agent that a question mark starts. */
  readonly asks$ = signal<string | null>(null);
  /** The thread the person is looking at. */
  readonly active$ = signal<CommentId | null>(null);
  readonly open$ = computed(() => this.threads$.value.filter(t => t.state !== "writing"));
  /** Called when a comment is started or its words are pressed: show the panel. */
  onShow: () => void = () => {};
  /** Called when a comment was wanted where there are no words, as on a picture. */
  onNoWords: () => void = () => {};

  private readonly writing = new Map<string, Thread>();
  private known: SmartComments = { threads: [], resolved: [], asks: null };
  /** Comments whose marks this page has seen. If one has none any more, its words were deleted: it isn't put on others. */
  private readonly seen = new Set<string>();
  private readonly arrived: Promise<void>;
  private hasArrived!: () => void;

  private readonly added = new Subject<{ id: CommentId; selections: BaseSelection[] }>();
  /** The editor listens for these. The marks are changed here instead: it only reaches the lines that are drawn. */
  private readonly never = new Subject<CommentId>();
  private readonly lit = new Subject<CommentId | null>();

  /** `mayMark`: this page writes the marks that nobody has made yet, as those of an agent's comments. One page does it for all. */
  constructor(private readonly store: Store, private readonly api: CommentsApi, private readonly mayMark: () => boolean) {
    this.arrived = new Promise(go => (this.hasArrived = go));
  }

  /** What the server has now. */
  take(now: SmartComments) {
    this.known = now;
    this.asks$.value = now.asks;
    for (const t of now.threads) this.writing.delete(t.id);
    this.show();
    this.hasArrived();
    this.lookAtMarks();
  }

  private show() {
    this.threads$.value = [...this.known.threads, ...this.writing.values()];
  }

  /** Brings the page's marks in line with the comments there are. */
  lookAtMarks() {
    const marks = marksIn(this.store.spaceDoc);
    for (const m of marks) this.seen.add(m.id);
    if (this.store.readonly || !this.mayMark()) return;
    const resolved = new Set(this.known.resolved), open = new Map(this.known.threads.map(t => [t.id, t]));
    for (const m of marks) {
      if (m.on && resolved.has(m.id)) this.mark(m, m.id, false);
      // Resolved, and then opened again.
      if (!m.on && open.has(m.id)) this.mark(m, m.id, true);
    }
    for (const t of open.values()) if (t.state === "placed" && !t.marked && !this.seen.has(t.id)) this.place(t);
  }

  /** Nobody has typed this, so nobody's Undo takes it back. `on`: null takes the mark away. */
  private mark({ text, from, length }: { text: Y.Text; from: number; length: number }, id: string, on: boolean | null) {
    this.store.spaceDoc.transact(() => text.format(from, length, { [`comment-${id}`]: on }), "comments");
  }

  /** Marks the words of a comment that has none, if there is no doubt which they are. Else it is in the list only, with its quote. */
  private place(t: SmartThread) {
    const place = placeIn(textsIn(this.store.spaceDoc), t);
    if (!place) return;
    this.seen.add(t.id);
    this.mark(place, t.id, true);
  }

  /**
   * For the restoring of an older version, which may be from before a comment was made. `now` is the page as it is, `next`
   * the copy that says the older text already; only the copy is changed, so that text and marks are saved together or not
   * at all. Every open comment is put back on its words, and one that was resolved since marks nothing. A comment whose
   * words are not in that version, or are there more than once, keeps its place in the list, with its quote.
   */
  putBack(now: Y.Doc, next: Y.Doc) {
    const before = marksIn(now).filter(m => m.on), texts = textsIn(next), marks = marksIn(next);
    const open = this.threads$.peek(), isOpen = new Set(open.map(t => t.id)), resolved = new Set(this.known.resolved);
    for (const m of marks) {
      if (isOpen.has(m.id) ? !m.on : !resolved.has(m.id) || m.on) m.text.format(m.from, m.length, { [m.key]: isOpen.has(m.id) ? true : resolved.has(m.id) ? false : null });
    }
    for (const t of open) {
      if (marks.some(m => m.id === t.id)) continue;
      const key = `comment-${t.id}`, pieces = before.filter(m => m.id === t.id);
      for (const { words, text } of pieces) {
        const lines = words ? texts.filter(l => l.toString().includes(words)) : [];
        const same = lines.filter(l => l.toString() === text.toString());
        const home = same.length === 1 ? same[0] : lines.length === 1 ? lines[0] : null;
        const at = home?.toString().indexOf(words) ?? -1;
        if (home && home.toString().indexOf(words, at + 1) < 0) home.format(at, words.length, { [key]: true });
      }
      // Its words were deleted, and this version has them again.
      const known = pieces.length || (t.state !== "placed" && t.state !== "gone") ? undefined : this.known.threads.find(k => k.id === t.id), place = known && placeIn(texts, known);
      // If only the quote is known of it, and not what stood beside it, the words may be others: then it has to be the whole line.
      if (place && (known?.prefix || known?.suffix || place.length === place.text.length)) place.text.format(place.from, place.length, { [key]: true });
    }
  }

  /** The selected words. For a whole block, such as a code block by its own button, all that it says. */
  private wordsIn(selections: BaseSelection[]): BaseSelection[] {
    return selections.flatMap(s => {
      if (s.is(TextSelection)) return [s];
      const length = this.store.getModelById(s.blockId)?.text?.length;
      return length ? [new TextSelection({ from: { blockId: s.blockId, index: 0, length }, to: null }) as unknown as BaseSelection] : [];
    });
  }

  private quoteOf(selections: BaseSelection[]) {
    const parts: string[] = [];
    for (const s of selections) {
      if (!s.is(TextSelection)) continue;
      for (const p of [s.from, s.to]) if (p) parts.push(this.store.getModelById(p.blockId)?.text?.toString().slice(p.index, p.index + p.length) ?? "");
    }
    return parts.join(" … ").trim();
  }

  addComment = (selected: BaseSelection[]) => {
    if (this.store.readonly) return;
    const selections = this.wordsIn(selected), quote = this.quoteOf(selections);
    if (!quote) return this.onNoWords();
    const id = newId();
    this.writing.set(id, { id, quote, state: "writing", comments: [] });
    this.added.next({ id, selections });
    this.seen.add(id);
    this.show();
    this.active$.value = id;
    this.onShow();
  };

  /** Sends what somebody wrote. Until it is saved, their words stay in the field. */
  async send(id: CommentId, text: string) {
    const mine = this.writing.get(id);
    if (!mine) return this.api.answer(id, text);
    // Somebody may have changed the words meanwhile.
    const marks = marksIn(this.store.spaceDoc).filter(m => m.id === id), lines = new Set(marks.map(m => m.text));
    const words = [...lines].map(l => marks.filter(m => m.text === l).map(m => m.words).join("")).join(" … ").trim();
    const line = lines.size === 1 ? marks[0]!.text.toString() : null;
    const once = line !== null && textsIn(this.store.spaceDoc).filter(text => text.toString() === line).length === 1;
    await this.api.begin({ thread: id, quote: (words || mine.quote).slice(0, 10_000), line: once ? line.slice(0, 20_000) : null, text });
  }

  ask = (id: CommentId, comment: string) => this.api.ask(id, comment);

  /** A comment started and left empty leaves nothing behind. */
  dropEmpty(except: CommentId | null = null) {
    for (const id of [...this.writing.keys()]) if (id !== except) this.deleteComment(id);
  }

  resolveComment = (id: CommentId) => (this.writing.has(id) ? Promise.resolve(this.deleteComment(id)) : this.api.resolve(id));
  /** Only one that isn't sent yet: what people have said stays. */
  deleteComment = (id: CommentId) => {
    if (!this.writing.delete(id)) return;
    for (const m of marksIn(this.store.spaceDoc)) if (m.id === id) this.mark(m, id, null);
    this.show();
  };

  highlightComment = (id: CommentId | null) => {
    this.lit.next(id);
    if (id === null) return;
    this.active$.value = id;
    this.onShow();
  };

  /**
   * The editor asks once, as it opens, and takes every mark away that isn't named here. Somebody else may be writing a
   * comment that nobody knows of yet: a mark of today stays, one that was left behind before goes.
   */
  getComments = async (type: "resolved" | "unresolved" | "all" = "all") => {
    await this.arrived;
    const open = this.threads$.peek().map(t => t.id), { resolved } = this.known;
    if (type === "resolved") return resolved;
    if (type === "unresolved") return open;
    const known = new Set([...open, ...resolved]);
    return [...known, ...marksIn(this.store.spaceDoc).map(m => m.id).filter(id => !known.has(id) && (this.store.readonly || madeAt(id) > Date.now() - DAY_MS))];
  };

  onCommentAdded = (cb: (id: CommentId, selections: BaseSelection[]) => void) => this.added.subscribe(e => cb(e.id, e.selections));
  onCommentResolved = (cb: (id: CommentId) => void) => this.never.subscribe(cb);
  onCommentDeleted = (cb: (id: CommentId) => void) => this.never.subscribe(cb);
  onCommentHighlighted = (cb: (id: CommentId | null) => void) => this.lit.subscribe(cb);
}
