// Blocks that people can put on a page and that Markdown has no form for, such
// as a board or a card of a website: as the nearest thing Markdown can say. One
// direction only. Everything else is the converter's (../markdown).
import * as Y from "yjs";

type Delta = { insert: string; attributes?: Record<string, unknown> }[];
type Column = { id: string; name: string; type: string; data?: { options?: { id: string; value: string }[] } };

type Block = Y.Map<unknown>;
const get = (b: Block, key: string) => b.get(`prop:${key}`);
const plain = (v: unknown): unknown => (v instanceof Y.AbstractType ? v.toJSON() : v);

/** Characters that would turn plain words into Markdown. */
const escape = (s: string) => s.replace(/([\\`*_[\]])/g, "\\$1");

function inline(text: unknown): string {
  if (!(text instanceof Y.Text)) return typeof text === "string" ? escape(text) : "";
  let out = "";
  for (const { insert, attributes: a = {} } of text.toDelta() as Delta) {
    if (typeof insert !== "string") continue;
    if (a.latex) { out += `$${String(a.latex)}$`; continue; }
    if (a.reference) { out += `[[${String((a.reference as { pageId?: string }).pageId ?? "")}]]`; continue; }
    if (a.code) { out += `\`${insert}\``; continue; }
    // Marks must hug the words: "**bold **" is not bold in Markdown.
    const [, pre, body, post] = insert.match(/^(\s*)([\s\S]*?)(\s*)$/)!;
    if (!body) { out += insert; continue; }
    let s = escape(body);
    if (a.bold) s = `**${s}**`;
    if (a.italic) s = `*${s}*`;
    if (a.strike) s = `~~${s}~~`;
    if (a.link) s = `[${s}](${String(a.link)})`;
    out += pre + s + post;
  }
  return out;
}

const cellText = (s: string) => s.replace(/\|/g, "\\|").replace(/\n+/g, "<br>").trim();

function table(rows: string[][]): string {
  if (!rows.length) return "";
  const line = (r: string[]) => `| ${r.map(cellText).join(" | ")} |`;
  return [line(rows[0]), `| ${rows[0].map(() => "---").join(" | ")} |`, ...rows.slice(1).map(line)].join("\n");
}

/** `picture`: the address of a picture, by the editor's name for it. */
type Options = { picture: (key: string) => string };

/** This block with everything in it. */
export function blockToMarkdown(blocks: Y.Map<Block>, block: Block, { picture }: Options): string {
  const kids = (b: Block) => ((plain(b.get("sys:children")) as string[] | undefined) ?? []).map((id) => blocks.get(id)).filter((c) => !!c);

  const database = (b: Block): string => {
    const columns = (plain(get(b, "columns")) as Column[] | undefined) ?? [];
    const cells = (plain(get(b, "cells")) as Record<string, Record<string, { value: unknown }>> | undefined) ?? {};
    const show = (c: Column, v: unknown): string => {
      if (v === undefined || v === null || v === "") return "";
      const option = (id: unknown) => c.data?.options?.find((o) => o.id === id)?.value ?? "";
      if (c.type === "select") return escape(option(v));
      if (c.type === "multi-select") return (v as string[]).map(option).filter(Boolean).map(escape).join(", ");
      if (c.type === "date") return new Date(Number(v)).toISOString().slice(0, 10);
      if (c.type === "checkbox") return v ? "yes" : "no";
      if (c.type === "progress") return `${String(v)}%`;
      if (Array.isArray(v)) return escape((v as { insert?: string }[]).map((d) => d.insert ?? "").join(""));
      if (typeof v === "object") return escape(JSON.stringify(v));
      return escape(String(v));
    };
    const named = columns.filter((c) => c.type !== "title");
    const rows = kids(b).map((r) => [inline(get(r, "text")), ...named.map((c) => show(c, cells[r.get("sys:id") as string]?.[c.id]?.value))]);
    const title = inline(get(b, "title"));
    const first = columns.find((c) => c.type === "title")?.name ?? "Name";
    return `${title ? `**${title}**\n\n` : ""}${table([[first, ...named.map((c) => escape(c.name))], ...rows])}`;
  };

  // A simple table keeps its cells by "row:column" keys, ordered by fractional index.
  const simpleTable = (b: Block): string => {
    const flat = new Map<string, unknown>();
    for (const [k, v] of b.entries()) if (/^prop:(rows|columns|cells)\./.test(k)) flat.set(k.slice(5), v);
    const ordered = (kind: "rows" | "columns") =>
      [...flat].filter(([k]) => k.startsWith(`${kind}.`) && k.endsWith(".order")).sort(([, x], [, y]) => (String(x) < String(y) ? -1 : 1)).map(([k]) => k.split(".")[1]);
    const cols = ordered("columns");
    return table(ordered("rows").map((r) => cols.map((c) => inline(flat.get(`cells.${r}:${c}.text`)))));
  };

  type Item = { text: string; list: boolean };
  /** Each block with what is inside it. */
  function* items(list: Block[], indent: string): Generator<Item> {
    let n = 0;
    for (const b of list) {
      const flavour = String(b.get("sys:flavour"));
      const type = String(get(b, "type") ?? "text");
      const text = inline(get(b, "text"));
      const pad = (s: string) => s.split("\n").map((l) => (l ? indent + l : l)).join("\n");
      const item = (s: string, isList = false): Item => ({ text: s, list: isList });
      if (flavour === "affine:list") {
        n = type === "numbered" ? n + 1 : 0;
        const mark = type === "numbered" ? `${n}.` : type === "todo" ? `- [${get(b, "checked") ? "x" : " "}]` : "-";
        const below = render(kids(b), `${indent}${type === "numbered" ? "   " : "  "}`);
        yield item([`${indent}${mark} ${text}`, ...below].join("\n"), true);
        continue;
      }
      n = 0;
      if (flavour === "affine:paragraph") {
        const h = type.match(/^h([1-6])$/);
        if (h) yield item(pad(`${"#".repeat(Number(h[1]))} ${text}`));
        else if (type === "quote") yield item(pad(text.split("\n").map((l) => `> ${l}`).join("\n")));
        else if (text) yield item(pad(`${text}`));
        for (const s of render(kids(b), indent)) yield item(s);
      } else if (flavour === "affine:code") {
        const code = String(get(b, "text") ?? "");
        const fence = code.includes("```") ? "````" : "```";
        yield item(pad(`${fence}${String(get(b, "language") ?? "")}\n${code}\n${fence}`));
      } else if (flavour === "affine:divider") yield item(pad(`---`));
      else if (flavour === "affine:database") yield item(pad(database(b)));
      else if (flavour === "affine:table") yield item(pad(simpleTable(b)));
      else if (flavour === "affine:callout") yield item(render(kids(b), indent).join("\n\n").split("\n").map((l) => (l ? `${indent}> ${l.slice(indent.length)}` : `${indent}>`)).join("\n"));
      else if (flavour === "affine:latex") yield item(pad(`$$\n${String(get(b, "latex") ?? "")}\n$$`));
      else if (flavour === "affine:image") yield item(pad(`![${String(get(b, "caption") ?? "image")}](${picture(String(get(b, "sourceId") ?? ""))})`));
      else if (flavour === "affine:bookmark" || flavour.startsWith("affine:embed-")) yield item(pad(`[${escape(String(get(b, "title") ?? get(b, "url") ?? flavour))}](${String(get(b, "url") ?? "")})`));
      else for (const s of render(kids(b), indent)) yield item(s);
    }
  }
  /** Items of one list stay together; everything else is a paragraph of its own. */
  const render = (list: Block[], indent: string): string[] => {
    const joined: string[] = [];
    let before = false;
    for (const o of items(list, indent)) {
      if (o.list && before) joined[joined.length - 1] += `\n${o.text}`;
      else joined.push(o.text);
      before = o.list;
    }
    return joined;
  };

  return render([block], "").join("\n\n");
}
