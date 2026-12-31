// What a whole text changes on the page it was made from. An agent reads a
// finished version as Markdown and sends all of it back, with a word changed
// somewhere. Here the two are compared, line by line, and what comes out says
// only what is different: these words, this cell, a line put in, taken away or
// moved. change.ts then makes that difference on the page as it is by now.
//
// Two lines are the same if they read the same as Markdown, however the page
// keeps them. So a picture that somebody put in stays that picture.
import { createHash } from "node:crypto";

import type * as Y from "yjs";

import { type Block, blocks, flavour } from "../markdown/blocks.ts";
import { fromMarkdown, type Options, written } from "../markdown/index.ts";
import { type Snapshot, type Source, sources, tail } from "../markdown/source.ts";
import { axis } from "../markdown/table.ts";
import { pairs } from "../pairs.ts";

export type Line = {
  id: string;
  parent: string;
  /** Null for a line of the page itself. */
  above: Line | null;
  at: number;
  siblings: Line[];
  kids: Line[];
  now: Snapshot;
  text: string;
  /** The line with everything in it. */
  whole: string;
};
type Runs = Extract<Snapshot, { runs: unknown }>["runs"];
type Grid = Extract<Snapshot, { kind: "affine:table" }>["rows"];

/** Where a line goes: after the first of `after` that is there, else before the first of `before`, else as the first in `parent`. Null: the page itself. */
export type Place = { parent: string | null; after: () => Iterable<string>; before: () => Iterable<string> };
export type Step =
  | { do: "say"; line: Line; to: Block }
  | { do: "cell"; table: Line; row: string; column: string; was: Runs; to: Y.Text | null }
  | { do: "row"; table: Line; id: string; after: string | null; cells: { column: string; to: Y.Text | null }[] }
  | { do: "no row"; table: Line; id: string; was: string }
  | { do: "add"; block: Block; id: string; place: Place }
  | { do: "move"; line: Line; place: Place }
  | { do: "remove"; line: Line };

export type Plan = {
  steps: Step[];
  /** Null: as it was. */
  title: { was: string; to: string } | null;
  /** How each line of the new text was written, and what stands between them. */
  sources: Map<string, Omit<Source, "seen">>;
  trailing: string;
  /** What each of those lines says when it's written like that. A line that somebody has changed since is written anew from that. */
  seen: Map<string, Snapshot>;
  /** The columns of the tables it changes something in. */
  columns: Map<string, string[]>;
  /** Lines of the old page that are moved, by id: they aren't gone with what they were in. */
  moved: Set<string>;
};

/** Everything a page says in words, in lines with what is inside them. */
export function linesOf(page: Y.Doc, options: Options): Line[] {
  const top: Line[] = [];
  const all = new Map<string, Line>();
  for (const { id, parent, now, text } of written(page, options)) {
    const above = all.get(parent) ?? null;
    const siblings = above?.kids ?? top;
    const line: Line = { id, parent, above, at: siblings.length, siblings, kids: [], now, text, whole: "" };
    siblings.push(line);
    all.set(id, line);
  }
  // What is the same gets the same short name: the lines themselves would be there again for each line they are in.
  const finish = (line: Line): string => {
    const all = JSON.stringify([line.now.kind === "affine:list" ? "item" : "line", line.text, line.kids.map(finish)]);
    return (line.whole = all.length <= 64 ? all : createHash("sha256").update(all).digest("base64"));
  };
  top.forEach(finish);
  return top;
}

export const titleOf = (page: Y.Doc) => {
  const top = [...blocks(page).values()].find((b) => flavour(b) === "affine:page");
  return String(top?.get("prop:title") ?? "");
};

/** The same words, whatever number the editor has given an item since. */
export const said = (now: Snapshot) => JSON.stringify("order" in now ? { ...now, order: null } : now);

function wordsOf(now: Snapshot): string {
  switch (now.kind) {
    case "affine:paragraph":
    case "affine:list": return now.runs.map((r) => r.insert).join("");
    case "affine:table": return now.rows.map((row) => row.map((cell) => cell.map((r) => r.insert).join("")).join(" ")).join("\n");
    case "affine:image": return now.caption;
    case "affine:divider": return "";
    default: return now.body;
  }
}

/** What makes two lines the same line with other words: from 0, not at all, to 1. */
function alike(a: Line, b: Line): number {
  if (!sameForm(a, b)) return 0;
  if (a.text === b.text) return 1;
  const x = wordsOf(a.now).split(/\s+/).filter(Boolean), y = wordsOf(b.now).split(/\s+/).filter(Boolean);
  if (!x.length || !y.length) return x.length === y.length ? 0.5 : 0.05;
  const have = new Map<string, number>();
  for (const w of x) have.set(w, (have.get(w) ?? 0) + 1);
  let both = 0;
  for (const w of y) {
    const n = have.get(w) ?? 0;
    if (n > 0) (both += 1), have.set(w, n - 1);
  }
  return (2 * both) / (x.length + y.length);
}

/** The editor can't make a table of a paragraph where it stands. A picture that was only given other words stays that picture. */
const sameForm = (a: Line, b: Line) => a.now.kind === b.now.kind || (a.now.kind === "affine:image" && pictureIn(b.text) !== null && pictureIn(a.text)?.[2] === pictureIn(b.text)?.[2]);
export const pictureIn = (markdown: string) => markdown.match(/^!\[((?:\\.|[^\]\\])*)\]\(([^)\s]*)\)$/);

/** `page`: as the agent has read it. `text`: what it makes of it. */
export function compare(page: Y.Doc, text: string, title: string, options: Options, whole = false): Plan {
  const made = fromMarkdown(text, title, undefined, whole).page;
  const before = linesOf(page, options), after = linesOf(made, options);
  /** Which line of the old page each line of the new text is. */
  const is = new Map<Line, Line>();
  const taken = new Set<Line>();
  const match = (a: Line, b: Line) => (is.set(b, a), taken.add(a));
  const beside = (a: Line[], b: Line[]) => {
    for (const [i, j] of pairs(a, b, (l) => l.whole, alike)) {
      match(a[i], b[j]);
      if (a[i].whole === b[j].whole) sameInside(a[i], b[j]);
      else beside(a[i].kids, b[j].kids);
    }
  };
  const sameInside = (a: Line, b: Line) => a.kids.forEach((kid, i) => (match(kid, b.kids[i]), sameInside(kid, b.kids[i])));
  beside(before, after);
  // What is left may have been moved: the same line somewhere else. First with everything in it, then by its own words.
  const moved = new Set<Line>();
  const left = (lines: Line[], has: (l: Line) => boolean): Line[] => lines.flatMap((l) => [...(has(l) ? [] : [l]), ...left(l.kids, has)]);
  for (const key of [(l: Line) => l.whole, (l: Line) => JSON.stringify([l.now.kind, l.text])]) {
    const old = new Map<string, Line[]>();
    for (const l of left(before, (x) => taken.has(x))) if (/[\p{L}\p{N}]/u.test(l.text)) old.set(key(l), [...(old.get(key(l)) ?? []), l]);
    for (const b of left(after, (x) => is.has(x))) {
      if (is.has(b)) continue;
      const a = old.get(key(b))?.find((x) => !taken.has(x));
      if (!a) continue;
      match(a, b);
      moved.add(a);
      if (a.whole === b.whole && a.kids.every((k) => !taken.has(k))) sameInside(a, b);
      else beside(a.kids.filter((k) => !taken.has(k)), b.kids.filter((k) => !is.has(k)));
    }
  }

  const steps: Step[] = [];
  const idOf = (l: Line) => is.get(l)?.id ?? l.id;
  const theirs = blocks(made);
  const put = (lines: Line[], parent: string | null) => {
    lines.forEach((b, i) => {
      const a = is.get(b);
      const place: Place = {
        parent,
        *after() { for (let k = i - 1; k >= 0; k--) yield idOf(lines[k]); },
        *before() { for (let k = i + 1; k < lines.length; k++) { const old = is.get(lines[k]); if (old && !moved.has(old)) yield old.id; } },
      };
      if (!a) steps.push({ do: "add", block: theirs.get(b.id)!, id: b.id, place });
      else {
        // Out of another list, or past a line that stays: it goes to its new place.
        if (moved.has(a)) steps.push({ do: "move", line: a, place });
        if (a.text !== b.text) steps.push(...differences(a, b, theirs.get(b.id)!, page, made));
      }
      put(b.kids, idOf(b));
    });
  };
  put(after, null);
  const drop = (lines: Line[]) => {
    for (const l of lines) {
      if (taken.has(l)) drop(l.kids);
      else {
        steps.push({ do: "remove", line: l });
        // What was in it and stays has been moved out already.
      }
    }
  };
  drop(before);

  const ids = new Map<string, string>();
  const collect = (lines: Line[]) => { for (const l of lines) { ids.set(l.id, idOf(l)); collect(l.kids); } };
  collect(after);
  const kept: Plan["sources"] = new Map(), seen: Plan["seen"] = new Map();
  // A line that reads the same is kept as it is, whatever the converter would have made of it.
  const look = (lines: Line[]) => { for (const l of lines) { const a = is.get(l); seen.set(idOf(l), a && (a.text === l.text || a.now.kind !== l.now.kind) ? pictureAs(a, l) : l.now); look(l.kids); } };
  look(after);
  const columns = new Map(steps.flatMap((s) => ("table" in s ? [[s.table.id, axis(blocks(page).get(s.table.id)!, "columns")] as [string, string[]]] : [])));
  for (const [id, { seen: _seen, ...source }] of sources(made).entries()) {
    kept.set(ids.get(id) ?? id, { ...source, previous: source.previous && (ids.get(source.previous) ?? source.previous), parent: ids.get(source.parent) ?? "" });
  }
  const was = titleOf(page);
  return { steps, title: was === title ? null : { was, to: title }, sources: kept, trailing: tail(made).get("trailing") ?? "", seen, columns, moved: new Set([...moved].map((l) => l.id)) };
}

/** What a kept line says: itself, or, of a picture that got other words, those. */
const pictureAs = (a: Line, b: Line): Snapshot => (a.now.kind === "affine:image" && a.text !== b.text ? { ...a.now, caption: pictureIn(b.text)![1].replace(/\\(.)/g, "$1") } : a.now);

/** The same line, written differently. */
function differences(a: Line, b: Line, to: Block, page: Y.Doc, made: Y.Doc): Step[] {
  if (a.now.kind !== "affine:table" || b.now.kind !== "affine:table") return JSON.stringify(a.now) === JSON.stringify(b.now) ? [] : [{ do: "say", line: a, to }];
  const old = blocks(page).get(a.id)!, next = blocks(made).get(b.id)!;
  const columns = axis(old, "columns"), theirColumns = axis(next, "columns");
  // Another number of columns: the table is written anew, all of it.
  if (columns.length !== theirColumns.length || !a.now.rows.length) return [{ do: "say", line: a, to }];
  const rows = axis(old, "rows"), theirRows = axis(next, "rows");
  /** A row may be written with fewer cells than the table has columns. */
  const cell = (row: number, column: number) => (next.get(`prop:cells.${theirRows[row]}:${theirColumns[column]}.text`) as Y.Text | undefined) ?? null;
  const x = a.now.rows, y = b.now.rows;
  const steps: Step[] = [];
  const words = (grid: Grid) => grid.map((row, i) => ({ i, whole: JSON.stringify(row), words: row.map((c) => c.map((r) => r.insert).join("")) }));
  const same = new Map<number, number>([[0, 0]]); // the head stays the head
  const count = (p: { words: string[] }, q: { words: string[] }) => p.words.filter((w, i) => w && w === q.words[i]).length / columns.length || (p.words[0] === q.words[0] ? 0.1 : 0);
  for (const [i, j] of pairs(words(x).slice(1), words(y).slice(1), (r) => r.whole, count)) same.set(j + 1, i + 1);
  let last: string | null = null;
  y.forEach((row, j) => {
    const i = same.get(j);
    if (i === undefined) {
      const id = crypto.randomUUID();
      steps.push({ do: "row", table: a, id, after: last, cells: columns.map((column, c) => ({ column, to: cell(j, c) })) });
      last = id;
      return;
    }
    row.forEach((runs, c) => {
      if (JSON.stringify(runs) !== JSON.stringify(x[i][c])) steps.push({ do: "cell", table: a, row: rows[i], column: columns[c], was: x[i][c], to: cell(j, c) });
    });
    last = rows[i];
  });
  const stays = new Set(same.values());
  rows.forEach((id, i) => { if (!stays.has(i)) steps.push({ do: "no row", table: a, id, was: JSON.stringify(x[i]) }); });
  return steps;
}
