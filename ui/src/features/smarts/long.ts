/**
 * A long document is slow: the editor goes through all its lines for each new one. So the document says so in time, and
 * offers to put its second part into a document of its own on the same task.
 */
import { Y } from "smarts-editor";

import { type Block, children, parts } from "./restore";
import type { Smart } from "./smarts-api";

/** So many lines, pictures and rows. On a computer the Enter key takes most of a second then, two seconds at twice as many, and seven at 5,000. */
export const LONG = 1_000;
export const lengthOf = (page: Y.Doc) => page.getMap("blocks").size;

const isHeading = (b: Block) => b.get("sys:flavour") === "affine:paragraph" && /^h[1-6]$/.test(String(b.get("prop:type")));
const wordsOf = (b: Block) => String(b.get("prop:text") ?? "").trim();

export type Place = { id: string; heading: string };

/** Where the second part begins: at the heading that is nearest to the middle, or right there if there is none around it. */
export function middleOf(page: Y.Doc): Place | null {
  const { blocks, note, within } = parts(page);
  const top = children(note).filter(id => blocks.has(id));
  const all = top.reduce((n, id) => n + 1 + within(blocks.get(id)!).length, 0);
  let before = 0;
  const places = top.map(id => {
    const b = blocks.get(id)!, share = before / all;
    before += 1 + within(b).length;
    return { id, heading: isHeading(b) ? wordsOf(b) : "", off: Math.abs(share - 0.5) };
  }).slice(1).sort((a, b) => a.off - b.off);
  return places.find(p => p.heading && p.off < 0.3) ?? places[0] ?? null;
}

const nextTitle = (title: string) => {
  const [, name, n] = /^(.*), part (\d+)$/.exec(title) ?? [];
  return name ? `${name}, part ${Number(n) + 1}` : `${title || "Untitled"}, part 2`;
};
const addressOf = (smart: Smart) => `${location.origin}/${location.pathname.split("/")[1]}/issues/${smart.task.identifier}?smart=${smart.id}`;

/** A line that leads to the other part. */
function linkTo(page: Y.Doc, id: string, words: string, smart: Smart, title: string) {
  const text = new Y.Text(), line = new Y.Map<unknown>();
  text.applyDelta([{ insert: `${words} ` }, { insert: title, attributes: { link: addressOf(smart) } }]);
  for (const [k, v] of Object.entries({ "sys:id": id, "sys:flavour": "affine:paragraph", "sys:version": 1, "sys:children": new Y.Array(), "prop:type": "text", "prop:text": text, "prop:collapsed": false })) line.set(k, v);
  page.getMap("blocks").set(id, line);
}

/** The second part as it is now: its lines at the top, and every block in them. */
function secondOf(page: Y.Doc, place: Place) {
  const { blocks, note, within } = parts(page);
  const top = children(note), at = top.indexOf(place.id);
  if (at < 1) throw new Error("This part of the document has just been moved or deleted.");
  const moved = top.slice(at);
  const ids = moved.flatMap(id => (blocks.has(id) ? [id, ...within(blocks.get(id)!)] : []));
  return { blocks, note, at, moved, ids, says: JSON.stringify(ids.map(id => blocks.get(id)!.toJSON())) };
}

/** Puts the second part into the new document in place of what is there, with a line that leads back. Comments stay behind, in the first document's list. */
function fill(made: Y.Doc, second: ReturnType<typeof secondOf>, from: Smart, title: string) {
  const { blocks, note, ids } = parts(made);
  made.transact(() => {
    for (const id of ids) blocks.delete(id);
    for (const id of second.ids) {
      const b = second.blocks.get(id)!.clone();
      blocks.set(id, b);
      const text = b.get("prop:text");
      if (!(text instanceof Y.Text)) continue;
      const marks = new Set((text.toDelta() as { attributes?: object }[]).flatMap(d => Object.keys(d.attributes ?? {})).filter(k => k.startsWith("comment-")));
      if (marks.size) text.format(0, text.length, Object.fromEntries([...marks].map(k => [k, null])));
    }
    linkTo(made, `${second.moved[0]}-from`, "Continues from", from, title);
    const lines = note.get("sys:children") as Y.Array<string>;
    lines.delete(0, lines.length);
    lines.insert(0, [`${second.moved[0]}-from`, ...second.moved]);
  });
}

/** What the page (open-smart.ts) does for it. */
export type Splitting = {
  page: Y.Doc;
  smart: Smart;
  title: string;
  /** Makes the document and opens it as nobody sees it. `saved`: everything in it is stored. */
  make: (title: string) => Promise<{ smart: Smart; page: Y.Doc; saved: () => Promise<void>; close: () => void }>;
  /** Applies one edit to the page, as this person's. */
  apply: (edit: Uint8Array) => void;
};

/**
 * First the new document has the second part, and it is saved there; only then it goes from this one, in the same turn in
 * which both are seen to be the same. So whatever ends this halfway, no word is lost: at worst it stands in both.
 */
export async function split(place: Place, { page, smart, title, make, apply }: Splitting): Promise<string> {
  secondOf(page, place);
  const name = nextTitle(title);
  const made = await make(name);
  try {
    let copied = "";
    for (let round = 0; ; round++) {
      const second = secondOf(page, place);
      if (second.says === copied) break;
      if (round === 10) throw new Error("Somebody is writing in the second part. Try again when they have finished.");
      copied = second.says;
      fill(made.page, second, smart, title);
      await made.saved();
    }
    const next = new Y.Doc();
    Y.applyUpdate(next, Y.encodeStateAsUpdate(page));
    const second = secondOf(next, place);
    next.transact(() => {
      for (const id of second.ids) second.blocks.delete(id);
      linkTo(next, `${place.id}-on`, "Continues in", made.smart, name);
      const lines = second.note.get("sys:children") as Y.Array<string>;
      lines.delete(second.at, lines.length - second.at);
      lines.insert(second.at, [`${place.id}-on`]);
    });
    apply(Y.encodeStateAsUpdate(next, Y.encodeStateVector(page)));
    return name;
  } finally {
    made.close();
  }
}
