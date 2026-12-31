import * as Y from "yjs";
import { addBlock, children, idOf, newSmart, type Block } from "./blocks.ts";
import { language } from "./languages.ts";
import { parse } from "./parse.ts";
import { expensive, headerLength } from "./size.ts";
import { snapshot, sources, tail } from "./source.ts";
import { cellRanges, tableProps, type Ranges } from "./table.ts";
import { end, richText, start, type Node } from "./text.ts";

/** Import one Smart. The caller stores both Yjs parts (root and page). `whole`: all of it as one block of source text, which has room where a page of many lines has none. */
export function fromMarkdown(markdown: string, title: string, documentId?: string, whole = false) {
  const { root, page, note } = newSmart(title, documentId);
  const header = headerLength(markdown);
  const body = markdown.slice(header);
  let offset = 0;
  let previous: string | null = null;
  let lineStart = 0;
  /** What stays as it was written in the block that is being read. */
  let literals: string[] = [];
  const keep = (parent: Block, block: Block, from: number, to: number, prefix = "", indent = 0, ranges?: Ranges) => {
    const before = markdown.slice(offset, from);
    const newline = Math.max(before.lastIndexOf("\n"), before.lastIndexOf("\r"));
    if (newline >= 0) lineStart = offset + newline + 1;
    const column = from - lineStart;
    sources(page).set(idOf(block), {
      before, raw: markdown.slice(from, to), prefix, previous,
      parent: idOf(parent), column, indent, seen: snapshot(block), ranges, ...(literals.length ? { literals } : {}),
    });
    literals = [];
    offset = to;
    previous = idOf(block);
  };

  function literal(parent: Block, kind: string, from: number, to: number) {
    const text = new Y.Text(markdown.slice(from, to));
    keep(parent, addBlock(page, parent, "smarty:source", { kind, text }), from, to);
  }

  function visit(node: Node, parent: Block, numbered = false) {
    const from = header + start(node);
    const to = header + end(node);
    const add = (kind: string, props: Record<string, unknown>) => addBlock(page, parent, kind, props);
    const raw = markdown.slice(from, to);
    switch (node.type) {
      case "list":
        for (const item of node.children) visit(item, parent, !!node.ordered);
        return;
      case "listItem": {
        const first = node.children[0];
        const paragraph = first?.type === "paragraph" ? first : null;
        const marker = /^([-+*]|\d+[.)])([ \t]{0,4})/.exec(raw)!;
        const type = node.checked != null ? "todo" : numbered ? "numbered" : "bulleted";
        const item = add("affine:list", {
          type, checked: !!node.checked, collapsed: false,
          order: type === "numbered" ? Number.parseInt(marker[1]!, 10) : null,
          text: richText(paragraph?.children ?? [], body, literals),
        });
        // An item may begin with indented code: its spaces belong to that.
        const split = paragraph ? header + start(paragraph) : Math.min(from + marker[0].length, first ? header + start(first) : Infinity);
        keep(parent, item, from, paragraph ? header + end(paragraph) : split,
          markdown.slice(from, split), marker[1]!.length + (marker[2]!.length || 1));
        for (const child of node.children.slice(paragraph ? 1 : 0)) visit(child, item);
        return;
      }
      case "paragraph":
      case "heading": {
        const only = node.children.length === 1 ? node.children[0] : null;
        if (node.type === "paragraph" && (only?.type === "image" || only?.type === "imageReference")) {
          // An arbitrary URL is not a Smart file key. Never retrieve it on open.
          return literal(parent, "image", from, to);
        }
        const type = node.type === "heading" ? "h" + node.depth : "text";
        const prefix = node.type === "heading" ? /^#{1,6}[ \t]*/.exec(raw)?.[0] : "";
        const text = richText(node.children, body, literals);
        return keep(parent, add("affine:paragraph", { type, text, collapsed: false }), from, to, prefix);
      }
      case "code":
        return keep(parent, add("affine:code", {
          language: language(node.lang), text: new Y.Text(node.value), caption: "", wrap: false,
        }), from, to);
      case "thematicBreak": return keep(parent, add("affine:divider", {}), from, to);
      case "table": {
        const width = node.children.reduce((n, row) => Math.max(n, row.children.length), 0);
        if (width * node.children.length > 100_000) return literal(parent, "table", from, to);
        return keep(parent, add("affine:table", tableProps(node, body, literals)), from, to, "", 0, cellRanges(node));
      }
      case "blockquote": {
        const [first] = node.children;
        if (node.children.length !== 1 || first?.type !== "paragraph") break;
        const text = richText(first.children, body, literals);
        return keep(parent, add("affine:paragraph", { type: "quote", text, collapsed: false }), from, to);
      }
    }
    literal(parent, node.type, from, to);
  }

  page.transact(() => {
    if (header && !whole) literal(note, "header", 0, header);
    let nodes: Node[] | undefined;
    if (!whole && !expensive(body)) {
      try { nodes = parse(body).children; }
      catch (error) {
        if (!(error instanceof RangeError)) throw error;
      }
    }
    if (!nodes) literal(note, "markdown", whole ? 0 : header, markdown.length);
    else for (let i = 0; i < nodes.length; i++) {
      const node = nodes[i]!;
      // A move or paste can put a paragraph before the file header. Only
      // recognise displaced headers at block boundaries, never in a fence.
      const at = start(node);
      if (node.type === "thematicBreak" && /^---[ \t]*\r?\n[\w.-]+:/.test(body.slice(at, at + 256))) {
        const length = headerLength(body.slice(at));
        if (length) {
          let last = i;
          while (nodes[last + 1] && end(nodes[last + 1]!) <= at + length) last++;
          if (end(nodes[last]!) === at + length) {
            literal(note, "header", header + at, header + at + length);
            i = last;
            continue;
          }
        }
      }
      visit(node, note);
    }
    if (!children(note).length) {
      const empty = addBlock(page, note, "affine:paragraph", { type: "text", text: new Y.Text(), collapsed: false });
      keep(note, empty, 0, 0);
    }
    tail(page).set("trailing", markdown.slice(offset));
  });
  return { root, page };
}
