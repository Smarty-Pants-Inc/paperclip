import { parseMarkdown } from "chat";
import { logger } from "../middleware/logger.js";

// Parsing is synchronous: large/unknown inputs remain byte-for-byte stored text.
export const AGENT_MARKDOWN_MAX_CHARS = 4096;
let warned = false;

interface MarkdownNode {
  type: string;
  position?: { start: { offset?: number }; end: { offset?: number } };
  children?: MarkdownNode[];
}

/** Agent-input projection only: never write this text back to Markdown storage or the page. */
export function agentCommentBody(comment: {
  body: string;
  bodyFormat?: string | null;
  truncated?: boolean;
  authorType?: string | null;
  authorAgentId?: string | null;
  authorUserId?: string | null;
}): string {
  const { body } = comment;
  if (comment.bodyFormat !== "board_markdown" || comment.truncated || body.length > AGENT_MARKDOWN_MAX_CHARS
    || comment.authorAgentId || (comment.authorType ?? (comment.authorUserId ? "user" : null)) !== "user" || !body.includes("\\")) return body;
  try {
    return decodeEditorMarkdown(body);
  } catch {
    if (!warned) {
      warned = true;
      logger.warn("Board Markdown projection failed; using stored body (further warnings suppressed)");
    }
    return body;
  }
}

function decodeEditorMarkdown(body: string): string {
  // CommonMark 0.31.2 §2.4 (read 2026-12-06): only ASCII punctuation is escapable;
  // escapes are literal in code, autolinks and raw HTML. The server's existing
  // Markdown parser supplies source offsets, including nested/indented/fenced code.
  // Keep source slices, not rendered text: real formatting and entities must survive.
  const protectedRanges: Array<[number, number]> = [];
  const htmlTags: Array<{ start: number; end: number; name: string; closing: boolean; selfClosing: boolean }> = [];
  const blankLines = Array.from(body.matchAll(/(?:\r?\n)[\t ]*(?:\r?\n)/g), match =>
    [match.index, match.index + match[0].length] as const);
  const protectBlock = (start: number, end: number) => {
    // Locate boundaries once per node in log time, not a full-body scan per URL.
    let low = 0, high = blankLines.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (blankLines[middle]![1] <= start) low = middle + 1; else high = middle;
    }
    const blockStart = low ? blankLines[low - 1]![1] : 0;
    low = 0; high = blankLines.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (blankLines[middle]![0] < end) low = middle + 1; else high = middle;
    }
    protectedRanges.push([blockStart, blankLines[low]?.[0] ?? body.length]);
  };
  const pending: Array<{ node: MarkdownNode; offset: number; parentStart: number; parentEnd: number }> = [
    { node: parseMarkdown(body), offset: 0, parentStart: 0, parentEnd: body.length },
  ];
  while (pending.length) {
    const { node, offset, parentStart, parentEnd } = pending.pop()!;
    const start = node.position?.start.offset === undefined ? undefined : node.position.start.offset + offset;
    const end = node.position?.end.offset === undefined ? undefined : node.position.end.offset + offset;
    if (node.type === "table" || (node.type === "link" && (start === undefined || end === undefined
      || (body[start] !== "[" && body[start] !== "<")))) {
      // GFM tables and bare autolinks can split/consume CommonMark code and
      // resource syntax. Some generated autolinks even lack positions. Keep
      // their adjoining nonblank block literal, using the positioned parent
      // when needed, so none of the former parser's literal spans are lost.
      protectBlock(start ?? parentStart, end ?? parentEnd);
      // Still visit table cells: raw HTML elements can open here and close
      // beyond the block, and their complete contents must remain literal.
      if (node.type === "link") continue;
    }
    if (start !== undefined && end !== undefined && (node.type === "code" || node.type === "inlineCode" || node.type === "html"
      || node.type === "definition" || (node.type === "link" && body[start] !== "["))) {
      protectedRanges.push([start, end]);
      if (node.type === "html") {
        const source = body.slice(start, end);
        // The parser already recognized HTML. Read only its name; validating
        // attributes again with overlapping whitespace repeats was quadratic.
        const tag = /^<(\/?)([a-z][\w:-]*)[\s/>]/i.exec(source);
        if (tag) htmlTags.push({ start, end, name: tag[2]!.toLowerCase(), closing: tag[1] === "/", selfClosing: /\/\s*>$/.test(source) });
      }
    } else {
      if (start !== undefined && end !== undefined && (node.type === "link" || node.type === "image")) {
        // chat exposes mdast positions, not micromark destination/title tokens.
        // A link's label children end before its closing bracket and resource.
        // Images flatten their labels to alt text; reparse without the leading
        // ! (a space keeps offsets) to recover label positions with the same parser.
        const label = node.type === "image"
          ? parseMarkdown(` ${body.slice(start + 1, end)}`).children[0]
          : undefined;
        const link = node.type === "image" && label?.type === "paragraph" && label.children.length === 1
          && label.children[0]?.type === "link" && label.children[0].position?.end.offset === end - start
          ? label.children[0] : node.type === "link" ? node : undefined;
        const labelEnd = link?.children?.at(-1)?.position?.end.offset;
        // Unrepresentable/empty labels stay wholly literal rather than risk
        // unescaping a destination. Reference suffixes are conservatively kept too.
        protectedRanges.push([labelEnd === undefined ? start : labelEnd + (node.type === "image" ? start : offset), end]);
        // Image alt text can itself contain links/images with literal resources.
        if (node.type === "image" && link?.children) {
          for (const child of link.children) pending.push({ node: child, offset: start, parentStart: start, parentEnd: end });
        }
      }
      if (node.children) for (const child of node.children) pending.push({ node: child, offset,
        parentStart: start ?? parentStart, parentEnd: end ?? parentEnd });
    }
  }
  // mdast exposes inline HTML tags as separate nodes. Preserve the contents
  // of matched raw elements too, not only their opening/closing tags.
  const openTags: typeof htmlTags = [];
  const voidTags = new Set(["area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"]);
  for (const tag of htmlTags.sort((a, b) => a.start - b.start)) {
    if (!tag.closing) {
      if (!tag.selfClosing && !voidTags.has(tag.name)) openTags.push(tag);
      continue;
    }
    for (let index = openTags.length - 1; index >= 0; index--) {
      if (openTags[index]!.name !== tag.name) continue;
      protectedRanges.push([openTags[index]!.start, tag.end]);
      openTags.length = index;
      break;
    }
  }
  protectedRanges.sort((a, b) => a[0] - b[0] || b[1] - a[1]);
  const entities = new Map<string, boolean>();
  const unescape = (text: string) => text.replace(/\\([\x21-\x2f\x3a-\x40\x5b-\x60\x7b-\x7e])/g, (escape, punctuation: string, index: number) => {
    if (punctuation === "&") {
      const entity = /^&(?:#[0-9]{1,7}|#[xX][0-9a-fA-F]{1,6}|[a-zA-Z][a-zA-Z0-9]{0,31});/.exec(text.slice(index + 1))?.[0];
      if (entity && !entities.has(entity)) {
        const node = parseMarkdown(entity).children[0];
        entities.set(entity, node?.type === "paragraph" && node.children[0]?.type === "text" && node.children[0].value !== entity);
      }
      // CommonMark §2.4: an escaped ampersand disables entity interpretation.
      // Keep that distinction in the source-like agent input, not rendered HTML.
      if (entity && entities.get(entity)) return escape;
    }
    return punctuation;
  });
  let result = "", offset = 0;
  for (const [start, end] of protectedRanges) {
    if (end <= offset) continue; // Nested HTML/code ranges were already kept.
    result += unescape(body.slice(offset, Math.max(offset, start))) + body.slice(Math.max(offset, start), end);
    offset = end;
  }
  return result + unescape(body.slice(offset));
}

/** Latest document author is the last editor, not the document's creator. */
export function agentDocumentBody(document: {
  body: string; format: string; bodyFormat?: string | null; truncated?: boolean;
  updatedByUserId?: string | null; updatedByAgentId?: string | null;
}): string {
  return document.format === "markdown" ? agentCommentBody({ body: document.body, bodyFormat: document.bodyFormat, truncated: document.truncated,
    authorUserId: document.updatedByUserId, authorAgentId: document.updatedByAgentId }) : document.body;
}

/** A historical revision has its own immutable author attribution. */
export function agentDocumentRevisionBody(revision: {
  body: string; format: string; bodyFormat?: string | null;
  createdByUserId?: string | null; createdByAgentId?: string | null; createdByRunId?: string | null;
}): string {
  return revision.format === "markdown" && !revision.createdByRunId ? agentCommentBody({ body: revision.body, bodyFormat: revision.bodyFormat,
    authorUserId: revision.createdByUserId, authorAgentId: revision.createdByAgentId }) : revision.body;
}
