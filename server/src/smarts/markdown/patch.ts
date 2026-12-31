import { same } from "../pairs.ts";
import { parse } from "./parse.ts";
import { type Escape, end, escapeLess, escapeText, type Inline, joined, type Marks, type Node, type Runs, runsIn, start, type Written } from "./text.ts";

/** The words of a block's source, and what they stand in: "list listItem paragraph". Null if it's more than one line of words. */
function leafOf(markdown: string): { nodes: Inline[]; path: string } | null {
  const path: string[] = [];
  let all: Node[] = parse(markdown).children;
  for (;;) {
    const [node] = all;
    if (!node || all.length > 1) return null;
    path.push(node.type === "list" ? `list ${node.ordered}` : node.type === "listItem" ? `item ${node.checked ?? ""}` : node.type === "heading" ? `heading ${node.depth}` : node.type);
    if (node.type === "paragraph" || node.type === "heading") return { nodes: node.children, path: path.join(" ") };
    if (node.type !== "list" && node.type !== "listItem" && node.type !== "blockquote") return null;
    all = node.children;
  }
}

/** Whether this source stands in the same `path` and says these words, with nothing left as it was written but `literals`. */
export function reads(markdown: string, path: string, runs: Runs, literals: string[] = []): boolean {
  if (markdown.length > 20_000) return false;
  const leaf = leafOf(markdown);
  if (!leaf) return !runs.length;
  if (leaf.path !== path) return false;
  const left: string[] = [];
  const now = joined(runsIn(leaf.nodes, markdown, left).filter(run => run.insert));
  return left.every(literal => literals.includes(literal)) && JSON.stringify(now) === JSON.stringify(runs);
}

/** Where each letter of a line stands in its source, or -1 where that can't be said, and what it belongs to. */
function lettersOf(nodes: Inline[], markdown: string) {
  const at: number[] = [], part: number[] = [], marks: string[] = [];
  let parts = 0;
  for (const run of partsIn(nodes, markdown)) {
    const n = parts++;
    marks.push(JSON.stringify(joined([{ insert: "x", attributes: run.attributes }])[0]!.attributes));
    let i = run.from;
    for (const letter of run.insert) for (let half = 0; half < letter.length; half++) {
      const next = letter[half]!;
      if (i >= 0) {
        // Between two lines the source may have spaces, or a quote's ">". A backslash may stand before a letter.
        if (at.length && run.insert[at.length - part.indexOf(n) - 1] === "\n") while (/[ \t>]/.test(markdown[i] ?? "") && markdown[i] !== next) i++;
        if (next === "\n") while (/[ \t\\\r]/.test(markdown[i] ?? "")) i++;
        if (markdown[i] !== next && markdown[i] === "\\" && markdown[i + 1] === next) i++;
        if (markdown[i] !== next) i = -1;
      }
      at.push(i);
      part.push(n);
      if (i >= 0) i++;
    }
  }
  return { at, part, marks };
}

/** The runs of a line with the place of each in the source. */
function* partsIn(nodes: Inline[], markdown: string): Generator<{ insert: string; attributes: Marks; from: number }> {
  const places: Written[] = [];
  runsIn(nodes, markdown, [], places);
  for (const { run, node } of places) {
    const from = start(node);
    const code = node.type === "inlineCode" ? markdown.slice(from, end(node)).indexOf(run.insert) : 0;
    yield { ...run, from: node.type === "break" || code < 0 ? -1 : from + code };
  }
}

/**
 * The same line with other words: only these are written anew, and the rest of its source stays as it is, however that
 * was written. Null if that isn't possible: then all of the line is.
 */
export function patched(raw: string, was: Runs, now: Runs, literals: string[] = []): string | null {
  if (raw.length > 20_000) return null;
  const leaf = leafOf(raw);
  if (!leaf) return null;
  const text = (runs: Runs) => runs.map(run => run.insert).join("");
  const words = (runs: Runs): string[] => text(runs).match(/\s+|[^\s]+/g) ?? [];
  const { at, part, marks } = lettersOf(leaf.nodes, raw);
  const before = words(was), after = words(now);
  if (at.length !== text(was).length) return null;
  const marksAt = (index: number) => {
    let left = index;
    for (const run of now) if ((left -= run.insert.length) < 0) return JSON.stringify(run.attributes);
    return null;
  };

  const changes: { from: number; to: number; words: string }[] = [];
  let i = 0, j = 0, here = 0, there = 0;
  for (const [x, y] of [...same(before, after), [before.length, after.length]] as [number, number][]) {
    let gone = before.slice(i, x).join(""), come = after.slice(j, y).join("");
    if (gone || come) {
      // Of a word that got a letter more only that letter is new.
      let head = 0, tail = 0;
      while (head < gone.length && head < come.length && gone[head] === come[head]) head++;
      while (tail < gone.length - head && tail < come.length - head && gone.at(-1 - tail) === come.at(-1 - tail)) tail++;
      const p = here + head, q = here + gone.length - tail;
      const mark = come.length > head + tail ? marksAt(there + head) : null;
      gone = gone.slice(head, gone.length - tail);
      come = come.slice(head, come.length - tail);
      if (come.includes("\n")) return null;
      const fits = (letter: number) => letter >= 0 && letter < at.length && at[letter]! >= 0 && (mark === null || marks[part[letter]!] === mark);
      if (gone) {
        if (!fits(p) || at[q - 1]! < 0 || part[p] !== part[q - 1]) return null;
        changes.push({ from: at[p]!, to: at[q - 1]! + 1, words: come });
      } else if (fits(p - 1)) changes.push({ from: at[p - 1]! + 1, to: at[p - 1]! + 1, words: come });
      else if (fits(p)) changes.push({ from: at[p]!, to: at[p]!, words: come });
      else return null;
    }
    here += before.slice(i, x + 1).join("").length;
    there += after.slice(j, y + 1).join("").length;
    i = x + 1;
    j = y + 1;
  }
  for (const escape of [(plain: string) => plain, escapeLess, escapeText] satisfies Escape[]) {
    let next = raw;
    for (const change of [...changes].reverse()) next = next.slice(0, change.from) + escape(change.words) + next.slice(change.to);
    if (reads(next, leaf.path, now, literals)) return next;
  }
  return null;
}
