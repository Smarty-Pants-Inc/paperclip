import type * as Y from "yjs";
import { flavour, idOf, isBlank, outline } from "./blocks.ts";
import { type Options, snapshot, sources, tail, type Snapshot, type Source } from "./source.ts";
import { patched, reads } from "./patch.ts";
import { writeTable } from "./table.ts";
import { escapeText, prose, words, type Runs } from "./text.ts";

const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
const hang = (s: string, indent: string) => s.replace(/(\r\n?|\n)(?=[^\r\n])/g, "$1" + indent);

function code(body: string, language: string | null, indent: string, source?: Source) {
  const original = source?.seen.kind === "affine:code" ? source : undefined;
  const opening = /^(`{3,}|~{3,})([^\r\n]*)/.exec(original?.raw ?? "");
  const char = opening?.[1]?.[0] ?? "`";
  const sameLanguage = original && original.seen.language === language;
  const info = opening && sameLanguage ? opening[2] : language ?? "";
  const newline = original?.raw.match(/\r\n?|\n/)?.[0] ?? "\n";
  let length = opening?.[1]?.length ?? 3;
  for (const match of body.matchAll(/^ {0,3}(`+|~+)[ \t]*$/gm)) {
    if (match[1]![0] === char) length = Math.max(length, match[1]!.length + 1);
  }
  const fence = char.repeat(length);
  const lines = body ? body.replace(/\r\n?|\n/g, newline) + newline : "";
  return hang(fence + info + newline + lines + fence, indent);
}

const wordsIn = (runs: Runs, literals: string[] = [], before: string, path: string, finish?: (text: string) => string) =>
  words(runs, literals, text => reads(before + text, path, runs, literals), finish);

/** `below`: how far in the lines under the first one stood, if it's still in its place. */
function render(now: Snapshot, indent: string, source: Source | undefined, options: Options, below?: string): string {
  const old = source?.seen;
  switch (now.kind) {
    case "affine:divider": return "---";
    case "smarty:source": return now.body;
    case "affine:code": return code(now.body, now.language, indent, source);
    case "affine:table":
      return writeTable(now.rows, indent, source && old?.kind === now.kind ? { raw: source.raw, rows: old.rows, ranges: source.ranges } : undefined, source?.literals);
    case "affine:image": return "![" + escapeText(now.caption) + "](" + (options.picture?.(now.key) || encodeURIComponent(now.key)) + ")";
    case "affine:list": {
      const sameType = old?.kind === now.kind && old.type === now.type;
      const marker = sameType && old.order === now.order && source?.prefix.match(/^([-+*]|\d+[.)])[ \t]+/)?.[0];
      const prefix = marker || (now.type === "numbered" ? String(now.order ?? 1) + ". " : "- ");
      const box = now.type === "todo" ? now.checked ? "[x] " : "[ ] " : "";
      return prefix + box + hang(wordsIn(now.runs, source?.literals, now.type === "numbered" ? "1. " : now.type === "todo" ? "- [ ] " : "- ", now.type === "numbered" ? "list true item  paragraph" : "list false item " + (now.type === "todo" ? "false" : "") + " paragraph", prose), below ?? indent + " ".repeat(prefix.length));
    }
    case "affine:paragraph": {
      if (now.type === "quote") return "> " + wordsIn(now.runs, source?.literals, "", "paragraph", prose).replace(/\r\n?|\n/g, "\n" + indent + "> ");
      if (/^h[1-6]$/.test(now.type)) {
        const text = wordsIn(now.runs, source?.literals, "# ", "heading 1");
        const prefix = old?.kind === now.kind && old.type === now.type && source?.prefix;
        return (prefix || "#".repeat(Number(now.type[1])) + " ") + text.replace(/\r\n?|\n/g, " ");
      }
      return hang(wordsIn(now.runs, source?.literals, "", "paragraph", prose), below ?? indent);
    }
    default: return hang(now.body, indent);
  }
}

/** The marker of an item to do, and its box. */
const BOX = /^([-+*]|\d+[.)])([ \t]+)\[[ xX]\]/;

/** Only change indentation when a block actually moves into/out of a list. */
function reindent(raw: string, from: number, to: string) {
  return raw.replace(/(\r\n?|\n)([ \t]*)(?=\S)/g,
    (_, newline, spaces) => newline + to + spaces.slice(from));
}

/** A line of the same kind that only says something else, or was ticked: the rest of its source stays as it was. */
function changed(now: Snapshot, source: Source): string | null {
  const { seen: old, raw, literals } = source;
  if (!("runs" in now) || !("runs" in old) || !now.runs || !old.runs || now.kind !== old.kind || now.type !== old.type || now.order !== old.order) return null;
  if (now.checked !== old.checked && !BOX.test(raw)) return null;
  const ticked = now.checked === old.checked ? raw : raw.replace(BOX, (_, mark, space) => mark + space + (now.checked ? "[x]" : "[ ]"));
  return same(now.runs, old.runs) ? ticked : patched(ticked, old.runs, now.runs, literals);
}

/** One block as Markdown, without what is inside it. `gap`: what stands between it and the one before. */
export type Written = { id: string; parent: string; now: Snapshot; gap: string; text: string };

export function* written(page: Y.Doc, options: Options = {}): Generator<Written> {
  const saved = sources(page);
  const columns = new Map<string, number>();
  let previous: string | null = null;
  let wasList = false;
  for (const { block, parent } of outline(page)) {
    if (isBlank(block)) continue;
    const id = idOf(block);
    const parentId = idOf(parent);
    const source = saved.get(id);
    const now = snapshot(block, options);
    const list = now.kind === "affine:list";
    const depth = columns.get(parentId) ?? 0;
    const sameLevel = source && (source.parent === parentId || source.column === depth);
    const adjacent = sameLevel && source.previous === previous;
    // A top-level bullet indented two spaces can become the previous
    // bullet's child after a paste. Ordered lists starting at 2 or later
    // cannot interrupt a paragraph without a blank line.
    const indent = " ".repeat(sameLevel && (!list || adjacent || (previous && saved.has(previous))) ? source.column : depth);
    const tight = list && wasList && now.type !== "numbered";

    // Whitespace belongs to an edge, not a block. A new edge needs enough
    // separation to stop its neighbours from becoming a single paragraph.
    let gap = previous ? (tight ? "\n" : "\n\n") + indent : indent;
    if (adjacent || (previous && !list && sameLevel && source.previous && /(?:\r?\n)[ \t]*\r?\n/.test(source.before))) {
      gap = source.before;
    }
    let text: string;
    const raw = source ? same(now, source.seen) ? source.raw : changed(now, source) : null;
    if (raw !== null) {
      text = sameLevel ? raw : reindent(raw, source!.column, indent);
    } else {
      text = render(now, indent, source, options, sameLevel ? source.raw.match(/(?:\r\n?|\n)([ \t]*)(?=\S)/)?.[1] : undefined);
    }
    yield { id, parent: parentId, now, gap, text };
    const marker = list ? text.match(/^([-+*]|\d+[.)])[ \t]*/)?.[0].length ?? 2 : 0;
    columns.set(id, indent.length + (list && source?.indent || marker));
    previous = id;
    wasList = flavour(block) === "affine:list";
  }
}

export function toMarkdown(page: Y.Doc, options: Options = {}): string {
  let out = "";
  for (const { gap, text } of written(page, options)) out += gap + text;
  // A page that was never a text ends like a file.
  return out + (tail(page).get("trailing") ?? (out ? "\n" : ""));
}
