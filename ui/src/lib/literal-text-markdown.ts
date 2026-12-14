import { fromMarkdown } from "mdast-util-from-markdown";
import { parseMentionChipHref } from "./mention-chips";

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
  url?: string;
  value?: string;
  position?: { start: { offset?: number }; end: { offset?: number } };
  children?: PositionedNode[];
}

const TEXT_ESCAPE_RE = /\\([!-/:-@[-`{-~])|&#x([0-9A-Fa-f]{1,6});/g;

// A text range, or a link that is the person's own URL text (with that text).
type TextRange = [start: number, end: number, url: string | null];

function textRanges(node: PositionedNode, ranges: TextRange[]): TextRange[] {
  const start = node.position?.start.offset, end = node.position?.end.offset;
  if (node.type === "text") {
    if (typeof start === "number" && typeof end === "number") ranges.push([start, end, null]);
    return ranges;
  }
  // The editor links a typed or pasted URL and writes it as `<url>` or
  // `[url](url)`. It is the person's text, so it goes back as the URL alone.
  const label = node.children?.length === 1 && node.children[0]!.type === "text" ? node.children[0]!.value : undefined;
  if (node.type === "link" && typeof start === "number" && typeof end === "number" && label !== undefined
    && node.url !== undefined && (node.url === label || node.url === `mailto:${label}`)) {
    ranges.push([start, end, label]);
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
  if (!markdown.includes("\\") && !markdown.includes("&#x") && !markdown.includes("<") && !markdown.includes("](")) return markdown;
  let ranges: TextRange[];
  try {
    ranges = textRanges(fromMarkdown(markdown) as PositionedNode, []);
  } catch {
    // Never rewrite text the parser could not place.
    return markdown;
  }
  let result = "";
  let cursor = 0;
  for (const [start, end, url] of ranges) {
    if (start < cursor) continue;
    result += markdown.slice(cursor, start) + (url ?? literal(markdown.slice(start, end)));
    cursor = end;
  }
  return result + markdown.slice(cursor);
}

/** Source ranges of images (attachments) and of links whose target is a mention or reference chip. */
function chipRanges(node: PositionedNode, ranges: Array<[number, number]>): Array<[number, number]> {
  if (node.type === "image" || (node.type === "link" && node.url && parseMentionChipHref(node.url))) {
    const start = node.position?.start.offset, end = node.position?.end.offset;
    if (typeof start === "number" && typeof end === "number") ranges.push([start, end]);
    return ranges;
  }
  for (const child of node.children ?? []) chipRanges(child, ranges);
  return ranges;
}

// `|` is not here: an escaped pipe keeps its backslash on the way out (in a
// table cell it must). A table needs a delimiter row, which is broken instead.
const ALWAYS_ESCAPED = new Set(["\\", "`", "*", "[", "]", "<", ">", "~", "=", "!"]);
const DELIMITER_ROW_RE = /^[ \t]*\|?[ \t]*:?-+:?[ \t]*(?:\|[ \t]*:?-+:?[ \t]*)*\|?[ \t]*$/;

/** Markdown that the editor reads back as exactly these characters. */
function escapeLiteral(text: string, lineStart: boolean): string {
  let result = "";
  let atLineStart = lineStart;
  // Escape the first `-` of a line that could be a table delimiter row.
  const lineAt = (start: number) => { const end = text.indexOf("\n", start); return text.slice(start, end < 0 ? undefined : end); };
  const delimiterLike = (line: string) => line.includes("|") && DELIMITER_ROW_RE.test(line);
  let breakDelimiter = lineStart && delimiterLike(lineAt(0));
  for (let i = 0; i < text.length; i += 1) {
    const char = text[i]!;
    if (char === "\n") {
      result += char;
      atLineStart = true;
      breakDelimiter = delimiterLike(lineAt(i + 1));
      continue;
    }
    if (breakDelimiter && char === "-") {
      result += "\\-";
      breakDelimiter = false;
      atLineStart = false;
      continue;
    }
    if (atLineStart && (char === " " || char === "\t")) {
      // Leading spaces would indent the line as code or be dropped.
      result += char === " " ? "&#x20;" : "&#x9;";
      atLineStart = false;
      continue;
    }
    const prev = text[i - 1] ?? "", next = text[i + 1] ?? "";
    if (ALWAYS_ESCAPED.has(char)) result += `\\${char}`;
    else if (char === "_" && !(/[\p{L}\p{N}]/u.test(prev) && /[\p{L}\p{N}]/u.test(next))) result += "\\_";
    else if (char === "&" && /^&(?:#[0-9]+|#[xX][0-9A-Fa-f]+|[A-Za-z][A-Za-z0-9]*);/.test(text.slice(i))) result += "\\&";
    else if (atLineStart && (char === "#" || char === "+" || char === "-")) result += `\\${char}`;
    else if ((char === "." || char === ")") && /^\d+$/.test(lineDigitsBefore(text, i))) result += `\\${char}`;
    else result += char;
    atLineStart = false;
  }
  return result;
}

/** The digits between the line start and `index`, or "" if anything else is there. */
function lineDigitsBefore(text: string, index: number): string {
  let start = index;
  while (start > 0 && /\d/.test(text[start - 1]!)) start -= 1;
  return start === index || (start > 0 && text[start - 1] !== "\n") ? "" : text.slice(start, index);
}

/**
 * Inverse of `unescapeLiteralText` for loading a saved message back into the
 * editor (a queued message edit): the editor shows the saved characters, and
 * sending it again gives back the same bytes. Mention and reference chips stay
 * links and attachments stay images, so they load as they were.
 */
export function escapeLiteralTextForEditor(value: string): string {
  let ranges: Array<[number, number]> = [];
  try {
    ranges = chipRanges(fromMarkdown(value) as PositionedNode, []);
  } catch {
    ranges = [];
  }
  let result = "";
  let cursor = 0;
  for (const [start, end] of ranges) {
    if (start < cursor) continue;
    result += escapeLiteral(value.slice(cursor, start), cursor === 0 || value[cursor - 1] === "\n") + value.slice(start, end);
    cursor = end;
  }
  return result + escapeLiteral(value.slice(cursor), cursor === 0 || value[cursor - 1] === "\n");
}
