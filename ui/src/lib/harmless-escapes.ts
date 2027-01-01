import { fromMarkdown, type Options } from "mdast-util-from-markdown";
import remarkGfm from "remark-gfm";

// Use the same extensions as MarkdownBody, including literal links and tables.
const gfm: { micromarkExtensions?: Options["extensions"]; fromMarkdownExtensions?: Options["mdastExtensions"] } = {};
(remarkGfm as (this: { data: () => typeof gfm }) => void).call({ data: () => gfm });

function parse(markdown: string) {
  return fromMarkdown(markdown, { extensions: gfm.micromarkExtensions, mdastExtensions: gfm.fromMarkdownExtensions });
}

function shape(document: ReturnType<typeof parse>) {
  return JSON.stringify(document, (key, value) => {
    if (key === "position") return undefined;
    // Lexical puts bold inside a link. GFM puts it outside a bare address.
    if (value?.type === "link" && value.children.length === 1 && value.children[0].type === "strong") {
      const [bold] = value.children;
      return { ...bold, children: [{ ...value, children: bold.children }] };
    }
    return value;
  });
}

const POSSIBLE_EXPORT = /\\|\]\(|<(?:https?:|[^<>\s]+@)/i;
type Change = { start: number; end: number; value: string };
type Node = ReturnType<typeof parse>["children"][number];

function cleanBlock(source: string): string {
  const original = parse(source);
  const changes: Change[] = [];

  function visit(node: Node) {
    const start = node.position?.start.offset;
    const end = node.position?.end.offset;
    if (start === undefined || end === undefined) return;
    if (node.type === "link") {
      // Use the decoded label. Never edit a destination in place.
      if (node.title != null || node.children.length !== 1 || !"[<".includes(source[start]!)) return;
      const [child] = node.children;
      const bold = child?.type === "strong" && child.children.length === 1;
      const label = bold ? child.children[0] : child;
      // On reopen the editor parses inline formatting *before* detecting
      // URLs. GFM alone would accept a~b~c, but the editor links to abc.
      // Keep the exporter's explicit link for possible inline markup.
      if (label?.type !== "text" || /[~*_`[\]\\]|==/.test(label.value)) return;
      if ([label.value, "mailto:" + label.value, "http://" + label.value].includes(node.url)) {
        changes.push({ start, end, value: bold ? `**${label.value}**` : label.value });
      }
    } else if (node.type === "text") {
      // Consume backslashes in pairs. Leave _ and = to the existing rules
      // for word boundaries and editor-only highlights, even on partial retries.
      for (const m of source.slice(start, end).matchAll(/\\([!-/:-@[-`{-~])/g)) {
        if (m[1] === "\\" || m[1] === "=" || m[1] === "_") continue;
        const at = start + m.index;
        // Don't spend the bounded comparison budget on entity references.
        if (m[1] === "&" && /^&(?:[a-z][a-z0-9]{1,31}|#\d{1,7}|#x[\da-f]{1,6});/i.test(source.slice(at + 1, at + 35))) continue;
        changes.push({ start: at, end: at + 1, value: "" });
      }
    } else if ("children" in node) {
      node.children.forEach(visit);
    }
  }
  original.children.forEach(visit);
  if (!changes.length) return source;

  // Compare the entire surrounding block, not just the label: punctuation
  // beside a link can change where it ends or prevent it from linking at all.
  const expected = shape(original);
  let result = source;
  let attempts = 16;
  function tryRange(first: number, last: number) {
    if (attempts-- <= 0) return;
    const end = changes[last - 1]!.end;
    let candidate = result.slice(0, changes[first]!.start);
    for (let i = first; i < last; i++) {
      const change = changes[i]!;
      candidate += change.value + result.slice(change.end, i + 1 < last ? changes[i + 1]!.start : end);
    }
    candidate += result.slice(end);
    if (shape(parse(candidate)) === expected) {
      result = candidate;
    } else if (last - first > 1) {
      // Isolate a meaningful escape (e.g. &copy;) without one parse per
      // character in hostile input. Work right to left so offsets stay valid.
      const middle = Math.floor((first + last) / 2);
      tryRange(middle, last);
      tryRange(first, middle);
    }
  }
  tryRange(0, changes.length);
  return result;
}

/** Per editor, reuse unchanged blocks from the previous export, never a global history of answers. */
export function createExportCleaner() {
  let previous = new Map<string, string>();
  return (markdown: string) => {
    const next = new Map<string, string>();
    function clean(block: string) {
      if (block.length > 5000 || !POSSIBLE_EXPORT.test(block)) return block;
      const result = previous.get(block) ?? next.get(block) ?? cleanBlock(block);
      next.set(block, result);
      return result;
    }
    try {
      if (!POSSIBLE_EXPORT.test(markdown)) return markdown;
      // Only separate complete top-level blocks at blank lines. Reference
      // definitions (including footnotes) can give links meaning across blocks.
      let result = "";
      let start = 0;
      if (markdown.includes("\n\n")) {
        // Lines starting with letters cannot open fences, lists, HTML blocks,
        // definitions or tables across a blank line. In ordinary prose only
        // parse the paragraph that changed, not the whole answer on every key.
        if (!/^[^a-zA-Z\n]/m.test(markdown)) return markdown.split("\n\n").map(clean).join("\n\n");
        if (markdown.includes("]:")) return clean(markdown);
        for (const node of fromMarkdown(markdown).children) {
          const end = node.position?.end.offset;
          if (end !== undefined && markdown.startsWith("\n\n", end)) {
            result += clean(markdown.slice(start, end)) + "\n\n";
            start = end + 2;
          }
        }
      }
      result += clean(markdown.slice(start));
      return result;
    } catch {
      return markdown;
    } finally {
      previous = next;
    }
  };
}
