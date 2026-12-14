import { fromMarkdown } from "mdast-util-from-markdown";

/**
 * The exporter (`mdast-util-to-markdown`) writes text the person typed or
 * pasted so that it renders literally: it escapes `*`, `_`, `` ` ``, `[`, a
 * backslash before punctuation and other Markdown characters, and may write a
 * character as a numeric reference (`&#x20;`). Where the stored text is the
 * agent's prompt, those escapes change a pasted command (`2**8` becomes
 * `2\*\*8`).
 *
 * This helper returns the characters the person entered: inside text nodes
 * only, it removes each backslash escape of ASCII punctuation and decodes each
 * hexadecimal character reference. Formatting the person chose (bold, links,
 * code, lists and other nodes) is written as syntax, not as text, so it stays
 * as exported. Code spans, code blocks, raw HTML and link destinations stay
 * byte-identical. A table cell's `\|` keeps its escape, because there the `|`
 * would end the cell; outside a table the exporter never escapes `|`.
 */

interface PositionedNode {
  type: string;
  position?: { start: { offset?: number }; end: { offset?: number } };
  children?: PositionedNode[];
}

const TEXT_ESCAPE_RE = /\\([!-/:-@[-`{-~])|&#x([0-9A-Fa-f]{1,6});/g;

function textRanges(node: PositionedNode, ranges: Array<[number, number]>): Array<[number, number]> {
  if (node.type === "text") {
    const start = node.position?.start.offset, end = node.position?.end.offset;
    if (typeof start === "number" && typeof end === "number") ranges.push([start, end]);
    return ranges;
  }
  for (const child of node.children ?? []) textRanges(child, ranges);
  return ranges;
}

function literal(text: string): string {
  // One left-to-right pass: `\\` is consumed before the character after it,
  // so a typed backslash before punctuation (`\\\*`) comes back as `\*`.
  return text.replace(TEXT_ESCAPE_RE, (match: string, escaped: string | undefined, hex: string | undefined) => {
    if (escaped !== undefined) return escaped === "|" ? match : escaped;
    const code = Number.parseInt(hex!, 16);
    return code > 0 && code <= 0x10ffff ? String.fromCodePoint(code) : match;
  });
}

export function unescapeLiteralText(markdown: string): string {
  if (!markdown.includes("\\") && !markdown.includes("&#x")) return markdown;
  let ranges: Array<[number, number]>;
  try {
    ranges = textRanges(fromMarkdown(markdown) as PositionedNode, []);
  } catch {
    // Never rewrite text the parser could not place.
    return markdown;
  }
  let result = "";
  let cursor = 0;
  for (const [start, end] of ranges) {
    if (start < cursor) continue;
    result += markdown.slice(cursor, start) + literal(markdown.slice(start, end));
    cursor = end;
  }
  return result + markdown.slice(cursor);
}
