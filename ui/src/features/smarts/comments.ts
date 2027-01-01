/**
 * The editor marks the words and asks a "provider" for everything else. Ours
 * keeps the threads in the document's root part, so they are live, saved and
 * attributed like the page, and never mix with the page's own history.
 */
import { type BaseSelection, type CommentId, computed, type InlineText, signal, type Store, Subject, TextSelection, Y } from "smarts-editor";

export type Reply = { id: string; by: string; name: string; at: number; text: string };
export type Thread = { id: string; quote: string; by: string; at: number; resolved: boolean; replies: Reply[] };

/** The text of every line on a page, from its first to its last. */
function textsIn(page: Y.Doc): Y.Text[] {
  const blocks = page.getMap<Y.Map<unknown>>('blocks');
  const below = (block: Y.Map<unknown> | undefined): Y.Text[] => {
    const text = block?.get('prop:text'), children = block?.get('sys:children');
    return [...(text instanceof Y.Text ? [text] : []), ...(children instanceof Y.Array ? (children.toArray() as string[]).flatMap(id => below(blocks.get(id))) : [])];
  };
  return below([...blocks.values()].find(block => block.get('sys:flavour') === 'affine:page'));
}

/** Every mark on a page: which comment, in which line, and where in it. */
function marksIn(page: Y.Doc) {
  return textsIn(page).flatMap(text => {
    let at = 0;
    return (text.toDelta() as { insert: unknown; attributes?: object }[]).flatMap(d => {
      const from = at, length = typeof d.insert === 'string' ? d.insert.length : 1;
      at += length;
      return Object.keys(d.attributes ?? {}).filter(k => k.startsWith('comment-')).map(key => ({ id: key.slice(8), key, text, from, length }));
    });
  });
}

export class Comments {
  readonly threads$ = signal<Thread[]>([]);
  /** The thread the person is looking at. */
  readonly active$ = signal<CommentId | null>(null);
  readonly open$ = computed(() => this.threads$.value.filter(t => !t.resolved && t.replies.length > 0));
  /** Called when a comment is started or its words are pressed: show the panel. */
  onShow: () => void = () => {};

  private readonly map: Y.Map<Y.Map<unknown>>;
  private readonly added = new Subject<{ id: CommentId; selections: BaseSelection[] }>();
  private readonly resolved = new Subject<CommentId>();
  private readonly deleted = new Subject<CommentId>();
  private readonly lit = new Subject<CommentId | null>();

  constructor(
    root: Y.Doc,
    private readonly store: Store,
    private readonly me: { id: string; name: string },
    /** Saves a comment and its mark in one message, or neither. */
    private readonly together: (change: () => void) => void,
  ) {
    this.map = root.getMap('comments');
    const read = () => {
      const before = new Map(this.threads$.peek().map(t => [t.id, t]));
      const now = [...this.map.entries()].map(([id, t]) => ({
        id,
        quote: String(t.get('quote') ?? ''),
        by: String(t.get('by') ?? ''),
        at: Number(t.get('at') ?? 0),
        resolved: t.get('resolved') === true,
        replies: ((t.get('replies') as Y.Array<Reply> | undefined)?.toArray() ?? []) as Reply[],
      }));
      this.threads$.value = now.sort((a, b) => a.at - b.at);
      // Someone else resolved or deleted a thread: the editor's marks follow.
      for (const [id, was] of before) {
        const is = now.find(t => t.id === id);
        if (!is) this.deleted.next(id);
        else if (is.resolved && !was.resolved) this.resolved.next(id);
      }
    };
    this.map.observeDeep(read);
    read();
  }

  /**
   * For the restoring of an older version, which may be from before a comment was made. `now` is the page as it is, `next`
   * the copy that says the older text already; only the copy is changed, so that text and marks are saved together or not
   * at all. Every open comment is put back on its words, and one that was resolved since marks nothing. A comment whose
   * words are not in that version, or are there more than once, keeps its place in the list, with its quote.
   */
  putBack(now: Y.Doc, next: Y.Doc) {
    const line = new Map(marksIn(now).map(m => [m.id, m.text.toString()]));
    const open = new Set(this.threads$.peek().filter(t => !t.resolved).map(t => t.id));
    const marks = marksIn(next), texts = textsIn(next);
    for (const m of marks) if (!open.has(m.id)) m.text.format(m.from, m.length, { [m.key]: null });
    for (const t of this.threads$.peek()) {
      if (t.resolved || !t.quote || marks.some(m => m.id === t.id)) continue;
      for (const words of t.quote.split(' … ')) {
        const lines = texts.filter(l => l.toString().includes(words));
        const same = lines.filter(l => l.toString() === line.get(t.id));
        const home = same.length === 1 ? same[0] : lines.length === 1 ? lines[0] : null;
        const at = home?.toString().indexOf(words) ?? -1;
        if (home && home.toString().indexOf(words, at + 1) < 0) home.format(at, words.length, { [`comment-${t.id}`]: true });
      }
    }
  }

  private quoteOf(selections: BaseSelection[]) {
    const parts: string[] = [];
    for (const s of selections) {
      if (!s.is(TextSelection)) continue;
      for (const p of [s.from, s.to]) if (p) parts.push(this.store.getModelById(p.blockId)?.text?.toString().slice(p.index, p.index + p.length) ?? '');
    }
    return parts.join(' … ').trim().slice(0, 160);
  }

  addComment = (selections: BaseSelection[]) => {
    const id = `c${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
    const t = new Y.Map<unknown>();
    t.set('quote', this.quoteOf(selections));
    t.set('by', this.me.id);
    t.set('at', Date.now());
    t.set('resolved', false);
    t.set('replies', new Y.Array());
    this.together(() => {
      this.map.set(id, t);
      this.added.next({ id, selections });
    });
    this.active$.value = id;
    this.onShow();
  };

  reply(id: CommentId, text: string) {
    const replies = this.map.get(id)?.get('replies') as Y.Array<Reply> | undefined;
    if (text.trim()) replies?.push([{ id: `${Date.now().toString(36)}`, by: this.me.id, name: this.me.name, at: Date.now(), text: text.trim() }]);
  }

  /** A comment started and left empty leaves nothing behind. */
  dropEmpty(except: CommentId | null = null) {
    for (const t of this.threads$.peek()) if (t.by === this.me.id && t.replies.length === 0 && t.id !== except) this.deleteComment(t.id);
  }

  resolveComment = (id: CommentId) => this.together(() => void this.map.get(id)?.set('resolved', true));
  deleteComment = (id: CommentId) => this.together(() => this.map.delete(id));

  highlightComment = (id: CommentId | null) => {
    this.lit.next(id);
    if (id === null) return;
    this.active$.value = id;
    this.onShow();
  };

  getComments = (type: 'resolved' | 'unresolved' | 'all' = 'all') =>
    this.threads$.peek().filter(t => type === 'all' || t.resolved === (type === 'resolved')).map(t => t.id);

  onCommentAdded = (cb: (id: CommentId, selections: BaseSelection[]) => void) => this.added.subscribe(e => cb(e.id, e.selections));
  onCommentResolved = (cb: (id: CommentId) => void) => this.resolved.subscribe(cb);
  onCommentDeleted = (cb: (id: CommentId) => void) => this.deleted.subscribe(cb);
  onCommentHighlighted = (cb: (id: CommentId | null) => void) => this.lit.subscribe(cb);
}
