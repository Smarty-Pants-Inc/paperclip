// Puts an old version of a page back, by as few changes as that takes: what is
// the same in both stays as it is, with whoever's cursor is in it. So what
// somebody writes at that very moment in a line that both have isn't lost
// either, and a large page doesn't grow by its whole content.
import { Y } from "smarts-editor";

const { AbstractType, applyUpdate, Array: YArray, Doc, encodeStateAsUpdate, Map: YMap, Text: YText } = Y;
type YArray<T> = Y.Array<T>;
type YMap<T> = Y.Map<T>;
type YText = Y.Text;
type Doc = Y.Doc;

type Block = YMap<unknown>;
const plain = (v: unknown) => (v instanceof AbstractType ? v.toJSON() : v);
const same = (a: unknown, b: unknown): boolean =>
  a === b || (typeof a === 'object' && typeof b === 'object' && !!a && !!b && Object.keys(a).length === Object.keys(b).length && Object.keys(a).every(k => k in b && same(a[k as never], b[k as never])));
const copy = (v: unknown) => (v instanceof AbstractType ? v.clone() : v);

/** How much two rows have in common at their start, and then at their end. */
function common(a: ArrayLike<unknown>, b: ArrayLike<unknown>, eq: (x: unknown, y: unknown) => boolean): [number, number] {
  const most = Math.min(a.length, b.length);
  let start = 0, end = 0;
  while (start < most && eq(a[start], b[start])) start++;
  while (end < most - start && eq(a[a.length - 1 - end], b[b.length - 1 - end])) end++;
  return [start, end];
}

function text(now: YText, old: YText) {
  const a = now.toString(), b = old.toString();
  let [start, end] = common(a, b, Object.is);
  // Never between the two halves of one letter.
  if (/[\ud800-\udbff]/.test(a[start - 1] ?? '')) start--;
  if (/[\udc00-\udfff]/.test(a[a.length - end] ?? '')) end--;
  if (a.length > start + end) now.delete(start, a.length - start - end);
  if (b.length > start + end) now.insert(start, b.slice(start, b.length - end), {});
  const marks = now.toDelta() as { attributes?: object }[], want = old.toDelta() as { insert: string; attributes?: object }[];
  if (same(marks, want)) return;
  const none = Object.fromEntries(marks.flatMap(d => Object.keys(d.attributes ?? {})).map(k => [k, null]));
  let at = 0;
  for (const d of want) {
    now.format(at, d.insert.length, { ...none, ...d.attributes });
    at += d.insert.length;
  }
}

function list(now: YArray<unknown>, old: YArray<unknown>) {
  const [start, end] = common(now.toJSON(), old.toJSON(), same);
  if (now.length > start + end) now.delete(start, now.length - start - end);
  if (old.length > start + end) now.insert(start, old.slice(start, old.length - end).map(copy));
}

function map(now: YMap<unknown>, old: YMap<unknown>) {
  for (const key of [...now.keys()]) if (!old.has(key)) now.delete(key);
  for (const [key, was] of old.entries()) {
    const is = now.get(key);
    if (is instanceof YText && was instanceof YText) text(is, was);
    else if (is instanceof YArray && was instanceof YArray) list(is, was);
    else if (is instanceof YMap && was instanceof YMap) map(is, was);
    else if (!same(plain(is), plain(was))) now.set(key, copy(was));
  }
}

const children = (b: Block) => (b.get('sys:children') as YArray<string>).toArray();
/** The page's own block, the note that holds its lines, and every block in there. */
function parts(doc: Doc) {
  const blocks = doc.getMap<Block>('blocks');
  const page = [...blocks.values()].find(b => b.get('sys:flavour') === 'affine:page');
  const note = page && children(page).map(id => blocks.get(id)).find(b => b?.get('sys:flavour') === 'affine:note');
  if (!page || !note) throw new Error('That version could not be read.');
  const within = (b: Block): string[] => children(b).flatMap(id => (blocks.has(id) ? [id, ...within(blocks.get(id)!)] : []));
  return { blocks, page, note, ids: new Set(within(note)) };
}

/** All that a part of a page says, with how its words are marked. */
const said = (v: unknown): unknown =>
  v instanceof YText ? v.toDelta() : v instanceof YArray ? v.toArray().map(said) : v instanceof YMap ? Object.fromEntries([...v.entries()].map(([k, one]) => [k, said(one)])) : v;

/** The one edit that makes `now` say what `old` says; null if it says that already. It is worked out on a copy, which `also` may change too. */
export function backTo(old: Doc, now: Doc, also: (next: Doc) => void): Uint8Array | null {
  const next = new Doc();
  applyUpdate(next, encodeStateAsUpdate(now));
  const was = parts(old), is = parts(next);
  let edit: Uint8Array | null = null;
  next.on("update", (made: Uint8Array) => (edit = made));
  next.transact(() => {
    for (const id of is.ids) if (!was.ids.has(id)) is.blocks.delete(id);
    for (const id of was.ids) {
      const b = is.blocks.get(id);
      if (b) map(b, was.blocks.get(id)!);
      else is.blocks.set(id, was.blocks.get(id)!.clone());
    }
    list(is.note.get('sys:children') as YArray<unknown>, was.note.get('sys:children') as YArray<unknown>);
    text(is.page.get('prop:title') as YText, was.page.get('prop:title') as YText);
    also(next);
  });
  // A mark that was taken off and put back is no change.
  return same(said(now.getMap("blocks")), said(next.getMap("blocks"))) ? null : edit;
}
