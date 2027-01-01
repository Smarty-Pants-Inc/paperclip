import * as Y from "yjs";
import type { fromMarkdown } from "mdast-util-from-markdown";

type Content = ReturnType<typeof fromMarkdown>["children"][number];
export type Inline = Extract<Content, { type: "paragraph" }>["children"][number];
export type Node = Content | Inline | Extract<Content, { type: "list" }>["children"][number];
export const start = (node: { position?: Node["position"] }) => node.position!.start.offset!;
export const end = (node: { position?: Node["position"] }) => node.position!.end.offset!;
export type Marks = { bold?: boolean; italic?: boolean; strike?: boolean; code?: boolean; link?: string };
type Run = { insert: string; attributes: Marks };

/** An address without a scheme leads somewhere on this server; of the others only those that Paperclip itself makes a link of. */
const isLink = (url: string) => /^(?:https?|mailto|agent|project|user|skill|routine):/i.test(url) || !/^[a-z][a-z\d+.-]*:/i.test(url);

/** `literals` collects what is kept as it was written: a line break in HTML, a footnote's mark, a picture among words. */
export function richText(nodes: Inline[], source: string, literals: string[] = []) {
  const text = new Y.Text();
  text.applyDelta(runsIn(nodes, source, literals));
  return text;
}

export type Written = { run: Run; node: Inline };
/** `places`: which part of the source each run was read from. */
export function runsIn(nodes: Inline[], source: string, literals: string[], places?: Written[]) {
  const runs: Run[] = [];
  function visit(node: Inline, marks: Marks) {
    const append = (insert: string, attributes = marks) => {
      const run = { insert, attributes };
      runs.push(run);
      places?.push({ run, node });
    };
    switch (node.type) {
      case "text": return append(node.value);
      case "break": return append("\n");
      case "inlineCode": return append(node.value, { ...marks, code: true });
      case "strong": return node.children.forEach(child => visit(child, { ...marks, bold: true }));
      case "emphasis": return node.children.forEach(child => visit(child, { ...marks, italic: true }));
      case "delete": return node.children.forEach(child => visit(child, { ...marks, strike: true }));
      case "link":
        if (isLink(node.url)) {
          return node.children.forEach(child => visit(child, { ...marks, link: node.url }));
        }
    }
    // No remote fetch or HTML evaluation. Inline constructs without an
    // equivalent mark stay visible, including the brackets of references.
    const literal = source.slice(start(node), end(node));
    literals.push(literal);
    return append(literal);
  }
  nodes.forEach(node => visit(node, {}));
  return runs;
}

// Normalise the order of marks and coalesce runs divided by comments etc.
export type Runs = Run[];
export const runsOf = (text: Y.Text): Run[] => joined(text.toDelta());
export function joined(runs: { insert: unknown; attributes?: Record<string, unknown> }[]): Run[] {
  const result: Run[] = [];
  for (const { insert, attributes = {} } of runs) {
    if (typeof insert !== "string") throw new Error("Unsupported inline embed");
    const { bold, italic, strike, code, link } = attributes;
    const marks = { bold: !!bold, italic: !!italic, strike: !!strike, code: !!code, link: link ? String(link) : undefined };
    const last = result.at(-1);
    if (last && JSON.stringify(last.attributes) === JSON.stringify(marks)) last.insert += insert;
    else result.push({ insert, attributes: marks });
  }
  return result;
}

export type Escape = (words: string) => string;
export const escapeText: Escape = words => words.replace(/([\\`*_\[\]~<&])/g, "\\$1");
/** Only what nearly always means something. A name such as some_file_name stays as it is. */
export const escapeLess: Escape = words => words.replace(/\\(?=[!-/:-@[-`{-~])|[`*]|(?<![\p{L}\p{N}])_|_(?![\p{L}\p{N}])|<(?=[a-z/!?])|&(?=#?\w+;)|\[(?=[ xX]\])/giu, "\\$&");

/**
 * Words as Markdown, with no more backslashes than they need: with none if that `reads` the same, else with few, else with all.
 * `literals`: what stood in this line as it was written before somebody changed another word of it, and still does.
 */
export function words(runs: Run[], literals: string[], reads: (markdown: string) => boolean, finish: Escape = text => text): string {
  const any = literals.length ? new RegExp("(" + [...new Set(literals)].sort((a, b) => b.length - a.length).map(l => l.replace(/[\\^$.*+?()[\]{}|/-]/g, "\\$&")).join("|") + ")") : null;
  const around = (escape: Escape): Escape => any ? text => text.split(any).map((part, i) => i % 2 ? part : escape(part)).join("") : escape;
  const asItIs = inline(runs, text => text, true), less = inline(runs, around(escapeLess), true);
  return [asItIs, less, finish(less)].find(reads) ?? finish(inline(runs, around(escapeText)));
}

function codeSpan(value: string) {
  let length = 1;
  for (const match of value.matchAll(/`+/g)) length = Math.max(length, match[0].length + 1);
  const fence = "`".repeat(length);
  const pad = /^`|`$/.test(value) || (/^ .* $/.test(value) && value.trim()) ? " " : "";
  return fence + pad + value + pad + fence;
}

// Keep outer marks open across changes of inner marks. Wrapping each
// run independently would put four stars between bold text and bold code.
/** `bare`: an address that is its own words stays as it is, as people write it. */
function inline(runs: Run[], escape: Escape, bare = false, depth = 0): string {
  const mark = (["link", "italic", "bold", "strike"] as const)[depth];
  if (!mark) return runs.map(run => run.attributes.code ? codeSpan(run.insert) : escape(run.insert)).join("");

  let result = "";
  for (let i = 0; i < runs.length;) {
    const value = runs[i]!.attributes[mark];
    let j = i + 1;
    while (j < runs.length && runs[j]!.attributes[mark] === value) j++;
    const content = inline(runs.slice(i, j), escape, bare, depth + 1);
    i = j;
    const body = content.trim();
    if (!value || !body) {
      result += content;
      continue;
    }
    const left = content.slice(0, content.length - content.trimStart().length);
    const right = content.slice(content.trimEnd().length);
    if (mark === "link") {
      const url = String(value).replace(/[<>\\\n]/g, encodeURIComponent);
      if (bare && /^https?:/.test(url) && runs.slice(i - 1, i)[0]?.insert === url) result += url;
      else result += left + "[" + body + "](" + (/[\s()]/.test(url) || !url ? "<" + url + ">" : url) + ")" + right;
    } else {
      const token = mark === "bold" ? "**" : mark === "italic" ? "*" : "~~";
      result += left + token + body + token + right;
    }
  }
  return result;
}

/** Do not turn the second half of a split paragraph into a heading, fence,
 * list, quote, setext underline or table. */
export function prose(text: string) {
  return text.replace(/^([ \t]*)(#{1,6}(?=\s|$)|[-+](?=\s|$)|>|\||={1,}[ \t]*$|-{2,}[ \t]*$)/gm, "$1\\$2")
    .replace(/^([ \t]*\d+)([.)])(?=\s|$)/gm, "$1\\$2");
}
