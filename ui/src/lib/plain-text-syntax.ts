import { isUuidLike } from "@paperclipai/shared";
import { parseDocumentAnnotationHash } from "./document-annotation-hash";
import { parseIssueReferenceFromHref } from "./issue-reference";
import { parseMentionChipHref } from "./mention-chips";

/**
 * The stored syntax of plain text (a chat message is an agent's prompt). The
 * text is shown as typed; only mention chips, document links, `[label](href)`,
 * and images, `![alt](src)`, have a syntax. The plain-text editor and the plain
 * message bubble both read text with `plainTextLines`, so the box, the bubble
 * and the agent's bytes agree.
 */

export type PlainTextSegment =
  | { kind: "text"; text: string }
  | { kind: "mention"; label: string; href: string }
  | { kind: "document"; label: string; href: string }
  | { kind: "image"; alt: string; src: string; title: string | undefined };

// The composer escapes brackets in filenames. Keep the escapes for byte-for-byte serialization.
const NODE_SYNTAX = /(!?)\[((?:\\.|[^\]\\\n])*)\]\(([^()\s]+)(?: "([^"\n]*)")?\)/g;

export function imageSyntax(alt: string, src: string, title: string | undefined) {
  return `![${alt}](${src}${title !== undefined ? ` "${title}"` : ""})`;
}

/** Saved document links can use the task UUID instead of a human-readable identifier. */
export function parsePlainMentionHref(href: string) {
  const id = /^\/(?:[^/?#]+\/)?issues\/([^/?#]+)#document-/.exec(href)?.[1];
  return id && isUuidLike(id) ? { kind: "issue" as const, identifier: id } : parseMentionChipHref(href);
}

export function mentionSyntax(label: string, href: string) {
  return `[${label}](${href})`;
}

/**
 * Whether `href` is a document link: the same document hash parser Markdown
 * uses, on this task (`#document-plan`) or another issue's document.
 */
export function isPlainDocumentHref(href: string): boolean {
  const hashAt = href.indexOf("#");
  if (hashAt < 0 || !parseDocumentAnnotationHash(href.slice(hashAt))) return false;
  return href.startsWith("#") || Boolean(parseIssueReferenceFromHref(href));
}

/** The ranges of a line that are inline code (a backtick run up to the next run of the same length). */
function inlineCodeRanges(line: string): Array<[number, number]> {
  const ranges: Array<[number, number]> = [];
  const runs = [...line.matchAll(/`+/g)];
  for (let i = 0; i < runs.length; i++) {
    const open = runs[i]!;
    const close = runs.slice(i + 1).find((run) => run[0].length === open[0].length);
    if (!close) continue;
    ranges.push([open.index ?? 0, (close.index ?? 0) + close[0].length]);
    i = runs.indexOf(close);
  }
  return ranges;
}

/**
 * The segments of each line of `text`: text, a chip for internal mention
 * syntax, an image for image syntax. Code (a fenced block or an inline code
 * span) stays text, and syntax becomes a chip or image only when writing it
 * back gives the same bytes. Joining every segment's syntax, lines by "\n",
 * gives `text` back.
 */
export function plainTextLines(text: string): PlainTextSegment[][] {
  const lines: PlainTextSegment[][] = [];
  let fence: string | null = null;
  for (const line of text.split("\n")) {
    const segments: PlainTextSegment[] = [];
    lines.push(segments);
    const marker = /^ {0,3}(`{3,}|~{3,})/.exec(line)?.[1];
    if (fence !== null || marker) {
      if (fence === null) fence = marker!;
      else if (marker && marker[0] === fence[0] && marker.length >= fence.length && line.trim() === marker) fence = null;
      if (line) segments.push({ kind: "text", text: line });
      continue;
    }
    const code = inlineCodeRanges(line);
    let last = 0;
    for (const match of line.matchAll(NODE_SYNTAX)) {
      const [whole, bang, label, href, title] = match;
      const image = bang === "!";
      const document = !image && isPlainDocumentHref(href);
      if (!image && (!label || title !== undefined || (!document && !parsePlainMentionHref(href)))) continue;
      const start = match.index ?? 0;
      if (start < last || code.some(([from, to]) => start < to && start + whole.length > from)) continue;
      if ((image ? imageSyntax(label, href, title) : mentionSyntax(label, href)) !== whole) continue;
      if (start > last) segments.push({ kind: "text", text: line.slice(last, start) });
      segments.push(image
        ? { kind: "image", alt: label, src: href, title }
        : document ? { kind: "document", label, href } : { kind: "mention", label, href });
      last = start + whole.length;
    }
    if (last < line.length) segments.push({ kind: "text", text: line.slice(last) });
  }
  return lines;
}

/** A web address in plain text; trailing sentence punctuation is not part of it. */
const URL_PATTERN = /\bhttps?:\/\/[^\s<>"'`]+/g;

/** Split a text segment into text and web addresses, for clickable links in a shown message. */
export function plainTextLinks(text: string): Array<{ text: string; url?: string }> {
  const parts: Array<{ text: string; url?: string }> = [];
  let last = 0;
  for (const match of text.matchAll(URL_PATTERN)) {
    let url = match[0];
    // Drop trailing punctuation, and a closing bracket that has no opening one in the address.
    for (;;) {
      const end = url.at(-1)!;
      if (/[.,;:!?]/.test(end)) url = url.slice(0, -1);
      else if (end === ")" && (url.match(/\(/g)?.length ?? 0) < (url.match(/\)/g)?.length ?? 0)) url = url.slice(0, -1);
      else if (end === "]" && (url.match(/\[/g)?.length ?? 0) < (url.match(/\]/g)?.length ?? 0)) url = url.slice(0, -1);
      else break;
    }
    const start = match.index ?? 0;
    if (url.length <= "https://".length) continue;
    if (start > last) parts.push({ text: text.slice(last, start) });
    parts.push({ text: url, url });
    last = start + url.length;
  }
  if (last < text.length) parts.push({ text: text.slice(last) });
  return parts;
}
