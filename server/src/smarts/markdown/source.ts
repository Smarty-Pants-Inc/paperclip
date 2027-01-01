import type * as Y from "yjs";
import { flavour, textOf, type Block } from "./blocks.ts";
import { language } from "./languages.ts";
import { grid, type Ranges } from "./table.ts";
import { runsOf } from "./text.ts";

/** What the converter can't know itself: a picture's address, and the Markdown of a block it has no form for, such as a database. */
export type Options = { picture?: (key: string) => string; other?: (block: Block) => string };

/** Only observable Markdown, never folding, comments, layout, or Yjs ids. */
export function snapshot(block: Block, options: Options = {}) {
  const kind = flavour(block);
  const type = String(block.get("prop:type") ?? "");
  switch (kind) {
    case "affine:paragraph":
    case "affine:list":
      return {
        kind, type, runs: runsOf(textOf(block)),
        checked: type === "todo" && !!block.get("prop:checked"),
        order: type === "numbered" ? block.get("prop:order") ?? null : null,
      };
    case "affine:code":
      return { kind, language: language(block.get("prop:language")), body: textOf(block).toString() };
    case "affine:table": return { kind, rows: grid(block) };
    case "affine:image":
      return { kind, caption: String(block.get("prop:caption") ?? ""), key: String(block.get("prop:sourceId") ?? "") };
    case "affine:divider": return { kind };
    case "smarty:source": return { kind, body: textOf(block).toString() };
    default: return { kind: "other" as const, flavour: kind, body: options.other?.(block) ?? "" };
  }
}

export type Snapshot = ReturnType<typeof snapshot>;
export interface Source {
  before: string;
  raw: string;
  parent: string;
  previous: string | null;
  column: number;
  indent: number;
  prefix: string;
  seen: Snapshot;
  ranges?: Ranges;
  /** What stands in its words as it was written (text.ts, richText). */
  literals?: string[];
}

// Keep this separate from props: BlockSuite can freely replace props, and
// a pasted copy must never claim the original's inter-block whitespace.
export const sources = (page: Y.Doc) => page.getMap<Source>("markdown:sources");
export const tail = (page: Y.Doc) => page.getMap<string>("markdown:layout");
