import * as Y from "yjs";
import type { Block } from "./blocks.ts";
import { patched, reads } from "./patch.ts";
import { end, richText, runsOf, start, words, type Node } from "./text.ts";

type Table = Extract<Node, { type: "table" }>;
type Row = ReturnType<typeof runsOf>[];
type Grid = Row[];

// Valid, evenly spaced fractional-index keys. A 'c' integer has three
// base-62 digits; BlockSuite can insert between any two of these keys.
function order(index: number) {
  const digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
  if (index >= 62 ** 3) throw new RangeError("Table is too large");
  return "c" + digits[Math.floor(index / 3844)] + digits[Math.floor(index / 62) % 62] + digits[index % 62];
}

/** The editor's native table uses flat properties, not a database and not
 * an array of strings. Each cell is independently editable rich text. */
export function tableProps(table: Table, source: string, literals: string[]) {
  const props: Record<string, unknown> = {};
  const width = table.children.reduce((max, row) => Math.max(max, row.children.length), 0);
  for (let j = 0; j < width; j++) {
    props[`columns.c${j}.columnId`] = "c" + j;
    props[`columns.c${j}.order`] = order(j);
  }
  table.children.forEach((row, i) => {
    props[`rows.r${i}.rowId`] = "r" + i;
    props[`rows.r${i}.order`] = order(i);
    row.children.forEach((cell, j) => {
      props[`cells.r${i}:c${j}.text`] = richText(cell.children, source, literals);
    });
  });
  return props;
}

export function axis(block: Block, name: string) {
  const keys: { id: string; order: string }[] = [];
  const prefix = "prop:" + name + ".";
  for (const [key, value] of block) {
    if (key.startsWith(prefix) && key.endsWith(".order")) {
      keys.push({ id: key.slice(prefix.length, -6), order: String(value) });
    }
  }
  return keys.sort((a, b) => a.order < b.order ? -1 : a.order > b.order ? 1 : 0).map(k => k.id);
}

export function grid(block: Block): Grid {
  const rows = axis(block, "rows");
  const columns = axis(block, "columns");
  if (rows.length * columns.length > 100_000) throw new RangeError("Table is too large");
  return rows.map(row => columns.map(column => {
    const text = block.get(`prop:cells.${row}:${column}.text`);
    return text instanceof Y.Text ? runsOf(text) : [];
  }));
}

export type Ranges = ([number, number] | null)[][];

export function cellRanges(table: Table): Ranges {
  return table.children.map(row => row.children.map(cell => {
    const first = cell.children[0];
    const last = cell.children.at(-1);
    return first && last ? [start(first) - start(row), end(last) - start(row)] : null;
  }));
}

export function writeTable(rows: Grid, indent: string, original?: { raw: string; rows: Grid; ranges?: Ranges }, literals: string[] = []) {
  const lines = original?.raw.split(/\r\n?|\n/) ?? [];
  const separator = original?.raw.match(/\r\n?|\n/)?.[0] ?? "\n";
  const width = rows[0]?.length;
  if (!width) return "";
  const sameWidth = original?.rows[0]?.length === width;
  const row = (values: string[]) => "| " + values.join(" | ") + " |";
  const inCell = (text: string) => text.replace(/(?<!\\)\|/g, "\\|").replace(/\r?\n/g, "<br>");
  const format = (cell: Row[number], old?: Row[number], raw?: string) =>
    inCell((old && raw !== undefined ? patched(raw, old, cell, literals) : null) ?? words(cell, literals, text => reads(text, "paragraph", cell, literals)));
  const result = rows.map((cells, i) => {
    const old = original?.rows[i];
    let line = lines[i ? i + 1 : 0];
    if (sameWidth && old && line !== undefined) {
      // Patch from the end so that earlier offsets do not move. Preserve
      // ragged rows, escaped pipes, emphasis spelling and alignment.
      const padding = i ? line.length - line.trimStart().length : 0;
      let complete = true;
      for (let j = cells.length - 1; j >= 0; j--) {
        if (JSON.stringify(old[j]) === JSON.stringify(cells[j])) continue;
        const range = original?.ranges?.[i]?.[j];
        if (!range) { complete = false; break; }
        line = line.slice(0, padding + range[0]) + format(cells[j]!, old[j], line.slice(padding + range[0], padding + range[1])) + line.slice(padding + range[1]);
      }
      if (complete) return line;
    }
    return (i ? indent : "") + row(cells.map(cell => format(cell)));
  });
  result.splice(1, 0, sameWidth ? lines[1]! : indent + row(rows[0]!.map(() => "---")));
  return result.join(separator);
}
