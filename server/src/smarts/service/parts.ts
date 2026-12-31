// The parts of a page, by name. What a save touches and what an agent's change
// depends on are said in the same names: if they have none in common, the
// change is the same as if it had been made after that save, and it needn't be
// made again (agent-thread.ts).
//
//   is:<line>        the line came, went or was put in anew, or its list was
//   has:<line>       anything of its own: words, marks, a tick, its kind
//   at:<line>        its entry in a list: it came, went or was dragged
//   after:<line>, before:<line>, first:<line>, last:<line>
//                    something was put right there: beside that line, or as the first or last in it
//   in:<line>        anything in its list: for whoever takes the whole away
//   grid:<table>     its rows or columns
//   cell:<table>/<row>:<column>
//   *                what has no name here. Every change depends on it, so that what nobody thought of
//                    leads to a new attempt, and never to a wrong merge.
import * as Y from "yjs";

import { type Block, blocks, children, flavour } from "../markdown/blocks.ts";

type Touch = (part: string) => void;
type Event = Y.YEvent<Y.AbstractType<unknown>>;

/** Tells of every part of the page that an edit touches, from here on. */
export function watch(page: Y.Doc, touched: Touch) {
  blocks(page).observeDeep((events) => { for (const e of events as unknown as Event[]) onPage(page, e, touched); });
}

/**
 * Not `e.keys`: that leaves out a key which one edit set and deleted again. Nobody sees that on the page, but
 * Yjs then drops what somebody else, who didn't have that edit yet, set there.
 */
const keysOf = (e: Event): string[] => (e instanceof Y.YMapEvent ? [...e.keysChanged].map(String) : []);

/** A table keeps its rows, columns and cells as properties with names such as "prop:cells.<row>:<column>.text". */
function inTable(id: string, prop: string, touch: Touch): boolean {
  const [, what, which] = prop.match(/^prop:(rows|columns|cells)\.(.*)\.[^.]*$/) ?? [];
  if (!what) return false;
  touch(what === "cells" ? `cell:${id}/${which}` : `grid:${id}`);
  return true;
}

function onPage(page: Y.Doc, e: Event, touch: Touch) {
  const [id, prop] = e.path.map(String);
  if (id === undefined) {
    for (const x of keysOf(e)) {
      touch(`is:${x}`);
      touch(`has:${x}`);
      const b = blocks(page).get(x);
      if (!b) continue;
      if (/^affine:(page|note|surface)$/.test(flavour(b))) touch("*"); // where everything else is
      for (const child of children(b) ?? []) touch(`at:${child}`);
    }
  } else if (prop === undefined) {
    for (const k of keysOf(e)) {
      if (inTable(id, k, touch)) continue;
      touch(`has:${id}`);
      if (!k.startsWith("sys:")) continue;
      touch(`is:${id}`);
      if (k === "sys:children") touch("*"); // another list, with whatever is in it
    }
  } else if (prop === "sys:children") inList(id, e as unknown as Y.YEvent<Y.Array<string>>, touch);
  else if (!inTable(id, prop, touch)) touch(`has:${id}`);
}

function inList(id: string, e: Y.YEvent<Y.Array<string>>, touch: Touch) {
  touch(`in:${id}`);
  const now = e.target.toArray();
  let i = 0;
  for (const d of e.changes.delta) {
    if (d.retain) i += d.retain;
    if (!Array.isArray(d.insert)) continue;
    touch(i > 0 ? `after:${now[i - 1]}` : `first:${id}`);
    for (const x of d.insert as string[]) touch(`at:${x}`);
    i += d.insert.length;
    touch(i < now.length ? `before:${now[i]}` : `last:${id}`);
  }
  for (const gone of e.changes.deleted) for (const x of gone.content.getContent()) touch(`at:${String(x)}`);
}

/** What the change itself touches, it depends on, whether or not anybody thought of it. Where it puts something, it says itself. */
export const isOwn = (part: string) => /^(is|has|at|grid|cell):/.test(part);

export const kidsOf = (b: Block) => children(b)?.toArray() ?? [];
