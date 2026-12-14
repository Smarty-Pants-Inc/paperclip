import { $createImageNode, $isImageNode, createRootEditorSubscription$, realmPlugin } from "@mdxeditor/editor";
import { $createLinkNode, $isLinkNode } from "@lexical/link";
import {
  $createRangeSelectionFromDom,
  $createLineBreakNode,
  $createParagraphNode,
  $createTextNode,
  $getNodeByKey,
  $getRoot,
  $getSelection,
  $isElementNode,
  $isLineBreakNode,
  $isNodeSelection,
  $isRangeSelection,
  $isTextNode,
  $setSelection,
  COMMAND_PRIORITY_CRITICAL,
  COPY_COMMAND,
  CUT_COMMAND,
  FORMAT_TEXT_COMMAND,
  getDOMSelection,
  INSERT_PARAGRAPH_COMMAND,
  PASTE_COMMAND,
  mergeRegister,
  type LexicalEditor,
  type LexicalNode,
  type RangeSelection,
} from "lexical";
import { copyTextToClipboard } from "./clipboard";
import { parseMentionChipHref } from "./mention-chips";

/**
 * Plain-text mode for a field whose text is sent as typed (a chat message is
 * an agent's prompt). The editor content is the text itself: nothing is
 * imported or exported as Markdown, so nothing is escaped or unescaped. Only
 * mention chips, `[label](href)`, and images, `![alt](src)`, have a stored
 * syntax, written and read here.
 */

/** Update tag of a load, which is not an edit by the person. */
export const PLAIN_TEXT_LOAD_TAG = "paperclip-plain-text-load";

const NODE_SYNTAX = /(!?)\[([^\]\n]*)\]\(([^()\s]+)(?: "([^"\n]*)")?\)/g;

function imageSyntax(alt: string, src: string, title: string | undefined) {
  return `![${alt}](${src}${title !== undefined ? ` "${title}"` : ""})`;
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
 * Inline nodes for `text`: text, a line break per newline, a chip for internal
 * mention syntax, an image for image syntax. Code (a fenced block or an inline
 * code span) stays text, and syntax becomes a node only when writing the node
 * back gives the same bytes.
 */
function $plainTextNodes(text: string): LexicalNode[] {
  const nodes: LexicalNode[] = [];
  let fence: string | null = null;
  for (const [index, line] of text.split("\n").entries()) {
    if (index > 0) nodes.push($createLineBreakNode());
    const marker = /^ {0,3}(`{3,}|~{3,})/.exec(line)?.[1];
    if (fence !== null || marker) {
      if (fence === null) fence = marker!;
      else if (marker && marker[0] === fence[0] && marker.length >= fence.length && line.trim() === marker) fence = null;
      if (line) nodes.push($createTextNode(line));
      continue;
    }
    const code = inlineCodeRanges(line);
    let last = 0;
    for (const match of line.matchAll(NODE_SYNTAX)) {
      const [whole, bang, label, href, title] = match;
      const image = bang === "!";
      if (!image && (!label || title !== undefined || !parseMentionChipHref(href))) continue;
      const start = match.index ?? 0;
      if (start < last || code.some(([from, to]) => start < to && start + whole.length > from)) continue;
      if ((image ? imageSyntax(label, href, title) : `[${label}](${href})`) !== whole) continue;
      if (start > last) nodes.push($createTextNode(line.slice(last, start)));
      nodes.push(image
        ? $createImageNode({ src: href, altText: label, title })
        : $createLinkNode(href).append($createTextNode(label)));
      last = start + whole.length;
    }
    if (last < line.length) nodes.push($createTextNode(line.slice(last)));
  }
  return nodes;
}

/** Replace the editor content with `text`: one paragraph of text and line breaks, chips and images for their syntax. */
export function $loadPlainText(text: string) {
  const root = $getRoot();
  root.clear();
  root.append($createParagraphNode().append(...$plainTextNodes(text)));
}

/** Insert `text` at the selection as typed; internal mention syntax becomes a chip and image syntax an image. */
function $insertPlainText(selection: RangeSelection, text: string) {
  const nodes = $plainTextNodes(text);
  if (nodes.some((node) => $isLinkNode(node) || $isImageNode(node))) selection.insertNodes(nodes);
  else selection.insertRawText(text);
}

function inlineText(node: LexicalNode): string {
  if ($isLineBreakNode(node)) return "\n";
  if ($isLinkNode(node)) {
    const label = node.getTextContent();
    const url = node.getURL();
    return parseMentionChipHref(url) ? `[${label}](${url})` : label;
  }
  if ($isImageNode(node)) return imageSyntax(node.getAltText(), node.getSrc(), node.getTitle());
  if ($isElementNode(node)) return node.getChildren().map(inlineText).join("");
  return node.getTextContent();
}

/** The selected text, with the stored syntax of each chip or image it touches. */
function $selectedPlainText(selection: RangeSelection): string {
  const [start, end] = selection.isBackward() ? [selection.focus, selection.anchor] : [selection.anchor, selection.focus];
  const written = new Set<string>();
  let text = "";
  for (const node of selection.getNodes()) {
    const parent = node.getParent();
    const holder = $isLinkNode(node) ? node : $isLinkNode(parent) ? parent : null;
    if (holder) {
      if (!written.has(holder.getKey())) text += inlineText(holder);
      written.add(holder.getKey());
      continue;
    }
    if ($isTextNode(node)) {
      const content = node.getTextContent();
      const from = node.is(start.getNode()) ? start.offset : 0;
      const to = node.is(end.getNode()) ? end.offset : content.length;
      text += content.slice(from, to);
    } else if (!$isElementNode(node)) {
      text += inlineText(node);
    }
  }
  return text;
}

/**
 * The selection the person sees. A keyboard command can run before the
 * editor has read a selection the person just made with Shift+arrow keys, so
 * the browser's selection is read again first.
 */
function $visibleSelection(editor: LexicalEditor): RangeSelection | null {
  // A clicked image or chip is a node selection; the browser has no range for it.
  if ($isNodeSelection($getSelection())) return null;
  const fromDom = $createRangeSelectionFromDom(getDOMSelection(window), editor);
  if (fromDom) $setSelection(fromDom);
  const selection = $getSelection();
  return $isRangeSelection(selection) ? selection : null;
}

function copySelection(editor: LexicalEditor, event: ClipboardEvent | KeyboardEvent | null, cut: boolean): boolean {
  const current = $getSelection();
  if ($isNodeSelection(current)) {
    // A clicked image or chip: its stored syntax goes on the clipboard, and a
    // cut removes it only once the clipboard holds that syntax.
    const nodes = current.getNodes();
    if (nodes.length === 0) return false;
    const text = nodes.map((node) => {
      const parent = node.getParent();
      return inlineText($isLinkNode(parent) ? parent : node);
    }).join("");
    if (event instanceof ClipboardEvent && event.clipboardData) {
      event.clipboardData.setData("text/plain", text);
      event.preventDefault();
      if (cut) for (const node of nodes) node.remove();
      return true;
    }
    // Ctrl+C or Ctrl+X on a node selection arrives as the key event itself.
    // Copied: a cut removes the node. Refused: the node stays, which is how
    // the reader sees that the cut did not happen.
    event?.preventDefault();
    const keys = nodes.map((node) => node.getKey());
    const removeCutNodes = () => {
      if (cut) editor.update(() => { for (const key of keys) $getNodeByKey(key)?.remove(); });
    };
    const keepNodes = (error: unknown) => console.warn("Copy to the clipboard failed; the selection is kept.", error);
    void copyTextToClipboard(text).then(removeCutNodes, keepNodes);
    return true;
  }
  if (!(event instanceof ClipboardEvent) || !event.clipboardData) return false;
  const selection = $visibleSelection(editor);
  if (!selection || selection.isCollapsed()) return false;
  event.clipboardData.setData("text/plain", $selectedPlainText(selection));
  event.preventDefault();
  if (cut) selection.removeText();
  return true;
}

/**
 * Text of Lexical's own clipboard data (copied from another editor, for
 * example a New task description), read as it is drawn there: its Markdown.
 * Every node needs an explicit converter below (a table through its mdast
 * node); if any node has none, null is returned and the paste takes the
 * clipboard's plain-text flavour as it is, so a node is never dropped or
 * renumbered silently. Text is copied as it is, never escaped.
 */
function $lexicalClipboardText(data: DataTransfer): string | null {
  const json = data.getData("application/x-lexical-editor");
  if (!json) return null;
  try {
    const payload = JSON.parse(json) as { nodes?: unknown };
    if (!Array.isArray(payload.nodes)) return null;
    return serializedBlocksText(payload.nodes as SerializedNodeJson[]);
  } catch {
    return null;
  }
}

interface SerializedNodeJson {
  type?: string;
  text?: string;
  format?: number;
  children?: SerializedNodeJson[];
  code?: string;
  language?: string;
  meta?: string;
  tag?: string;
  listType?: string;
  start?: number;
  checked?: boolean;
  url?: string;
  src?: string;
  altText?: string;
  title?: string;
  mdastNode?: MdastJson;
}

interface MdastJson {
  type?: string;
  value?: string;
  url?: string;
  alt?: string | null;
  title?: string | null;
  align?: Array<string | null>;
  children?: MdastJson[];
}

/** A node with no converter: the whole paste takes the plain-text flavour. */
class Unconvertible extends Error {}

const INLINE_TYPES = new Set(["text", "tab", "linebreak", "link", "autolink", "mention-aware-link", "image"]);

function serializedInlineText(node: SerializedNodeJson): string {
  switch (node.type) {
    case "linebreak": return "\n";
    case "tab": return "\t";
    case "text": {
      const text = node.text ?? "";
      const format = node.format ?? 0;
      // Bold 1, italic 2, strikethrough 4, code 16: written as their Markdown markers.
      if (format & 16) return `\`${text}\``;
      const marker = `${format & 1 ? "**" : ""}${format & 2 ? "*" : ""}${format & 4 ? "~~" : ""}`;
      return marker ? `${marker}${text}${[...marker].reverse().join("")}` : text;
    }
    case "link":
    case "autolink":
    case "mention-aware-link": return `[${(node.children ?? []).map(serializedInlineText).join("")}](${node.url ?? ""})`;
    case "image": return imageSyntax(node.altText ?? "", node.src ?? "", node.title);
    default: throw new Unconvertible(node.type);
  }
}

/** Markdown of a table cell's mdast content. */
function mdastInlineText(node: MdastJson): string {
  const children = () => (node.children ?? []).map(mdastInlineText).join("");
  switch (node.type) {
    case "text": return (node.value ?? "").replaceAll("|", "\\|");
    case "inlineCode": return `\`${(node.value ?? "").replaceAll("|", "\\|")}\``;
    case "strong": return `**${children()}**`;
    case "emphasis": return `*${children()}*`;
    case "delete": return `~~${children()}~~`;
    case "link": return `[${children()}](${node.url ?? ""})`;
    case "image": return imageSyntax(node.alt ?? "", node.url ?? "", node.title ?? undefined);
    case "break": return " ";
    default: throw new Unconvertible(node.type);
  }
}

function mdastTableText(table: MdastJson): string {
  if (table.type !== "table") throw new Unconvertible(table.type);
  const rows = (table.children ?? []).map((row) => {
    if (row.type !== "tableRow") throw new Unconvertible(row.type);
    return `| ${(row.children ?? []).map((cell) => (cell.children ?? []).map(mdastInlineText).join("")).join(" | ")} |`;
  });
  const columns = table.children?.[0]?.children?.length ?? 0;
  const delimiter = `| ${Array.from({ length: columns }, (_, index) => {
    const align = table.align?.[index];
    return align === "left" ? ":---" : align === "right" ? "---:" : align === "center" ? ":---:" : "---";
  }).join(" | ")} |`;
  return [rows[0] ?? "", delimiter, ...rows.slice(1)].join("\n");
}

/** A list: only items with their own content get a marker and a number. */
function serializedListText(list: SerializedNodeJson): string {
  let number = list.start ?? 1;
  return (list.children ?? []).map((item) => {
    if (item.type !== "listitem") throw new Unconvertible(item.type);
    // The item's own text, then its blocks (a nested list, a code block),
    // each converted at its own depth and indented under the item.
    const children = item.children ?? [];
    const inline = children.filter((child) => INLINE_TYPES.has(child.type ?? "")).map(serializedInlineText).join("");
    const blocks = children.filter((child) => !INLINE_TYPES.has(child.type ?? ""))
      .map((child) => (child.type === "list" ? serializedListText(child) : serializedBlockText(child)).replace(/^/gm, "   "));
    const lines: string[] = [];
    // An item holding only a nested list is its wrapper: no marker, no number.
    if (inline || children.some((child) => !INLINE_TYPES.has(child.type ?? "") && child.type !== "list")) {
      const marker = list.listType === "number" ? `${number++}. ` : list.listType === "check" ? `- [${item.checked ? "x" : " "}] ` : "- ";
      lines.push(marker + inline);
    }
    lines.push(...blocks);
    return lines.join("\n");
  }).join("\n");
}

function serializedBlockText(node: SerializedNodeJson): string {
  const inline = () => (node.children ?? []).map(serializedInlineText).join("");
  switch (node.type) {
    case "paragraph": return inline();
    case "codeblock": {
      // A fence one backtick longer than the longest backtick run inside.
      const code = node.code ?? "";
      const fence = "`".repeat(Math.max(3, ...[...code.matchAll(/`+/g)].map((run) => run[0].length + 1)));
      return `${fence}${node.language ?? ""}${node.meta ? ` ${node.meta}` : ""}\n${code}\n${fence}`;
    }
    case "heading": return `${"#".repeat(Number(node.tag?.slice(1)) || 1)} ${inline()}`;
    case "quote": return inline().split("\n").map((line) => `> ${line}`).join("\n");
    case "list": return serializedListText(node);
    case "horizontalrule": return "---";
    case "table": return mdastTableText(node.mdastNode ?? {});
    default:
      if (INLINE_TYPES.has(node.type ?? "")) return serializedInlineText(node);
      throw new Unconvertible(node.type);
  }
}

function serializedBlocksText(nodes: SerializedNodeJson[]): string {
  let text = "";
  nodes.forEach((node, index) => {
    const block = !INLINE_TYPES.has(node.type ?? "");
    text += (block && index > 0 ? "\n\n" : "") + serializedBlockText(node);
  });
  return text;
}

/** Markdown markers that Ctrl+B and Ctrl+I type around the selection. */
const FORMAT_MARKERS: Partial<Record<string, string>> = { bold: "**", italic: "*" };

/** The editor content as text: lines of each paragraph, paragraphs joined by one newline. */
export function $readPlainText(): string {
  return $getRoot().getChildren().map(inlineText).join("\n");
}

export function loadPlainText(editor: LexicalEditor, text: string) {
  editor.update(() => $loadPlainText(text), { tag: PLAIN_TEXT_LOAD_TAG, discrete: true });
}

export function readPlainText(editor: LexicalEditor): string {
  return editor.getEditorState().read($readPlainText);
}

export interface PlainTextEditorParams {
  /** Called once the editor exists; the caller loads its current text. */
  onEditor: (editor: LexicalEditor | null) => void;
  /** Called after an edit by the person (not after a load) with the editor's text. */
  onText: (text: string) => void;
}

export const plainTextEditorPlugin = realmPlugin<PlainTextEditorParams>({
  init(realm, params) {
    realm.pub(createRootEditorSubscription$, [
      (editor) => {
        params?.onEditor(editor);
        const unregister = mergeRegister(
          // Formatting has no plain-text form: Ctrl+B and Ctrl+I type the Markdown
          // markers around the selection, or both markers with the caret between
          // them; pressed again just before the closing marker, the caret steps
          // past it. The other formats do nothing.
          editor.registerCommand(FORMAT_TEXT_COMMAND, (format) => {
            const marker = FORMAT_MARKERS[format];
            const selection = $visibleSelection(editor);
            if (!marker || !selection) return true;
            if (selection.isCollapsed()) {
              // Pressed again just before the closing marker: step past it.
              const at = selection.anchor;
              const after = at.type === "text" ? at.getNode().getTextContent().slice(at.offset) : "";
              // Italic's `*` is not the first star of a bold `**`.
              if (after.startsWith(marker) && !(marker === "*" && after.startsWith("**"))) {
                at.getNode().select(at.offset + marker.length, at.offset + marker.length);
                return true;
              }
              selection.insertText(marker + marker);
              const caret = selection.anchor;
              if (caret.type === "text") caret.getNode().select(caret.offset - marker.length, caret.offset - marker.length);
              return true;
            }
            $insertPlainText(selection, marker + $selectedPlainText(selection) + marker);
            return true;
          }, COMMAND_PRIORITY_CRITICAL),
          // Paste inserts the plain-text flavour as it is (line endings made
          // `\n`); chip and image syntax become a chip or an image. Files go elsewhere.
          editor.registerCommand(PASTE_COMMAND, (event) => {
            const data = event instanceof ClipboardEvent ? event.clipboardData : null;
            if (!data || Array.from(data.types).includes("Files")) return false;
            const selection = $visibleSelection(editor);
            if (!selection) return false;
            $insertPlainText(selection, $lexicalClipboardText(data) || data.getData("text/plain").replace(/\r\n?/g, "\n"));
            event.preventDefault();
            return true;
          }, COMMAND_PRIORITY_CRITICAL),
          // Copy and cut carry the stored syntax of chips and images, so a moved one stays one.
          editor.registerCommand(COPY_COMMAND, (event) => copySelection(editor, event, false), COMMAND_PRIORITY_CRITICAL),
          editor.registerCommand(CUT_COMMAND, (event) => copySelection(editor, event, true), COMMAND_PRIORITY_CRITICAL),
          // A new line is a line break, as in the stored text, not a paragraph.
          editor.registerCommand(INSERT_PARAGRAPH_COMMAND, () => {
            const selection = $getSelection();
            if (!$isRangeSelection(selection)) return false;
            selection.insertLineBreak();
            return true;
          }, COMMAND_PRIORITY_CRITICAL),
          editor.registerUpdateListener(({ editorState, prevEditorState, tags }) => {
            if (tags.has(PLAIN_TEXT_LOAD_TAG) || editorState === prevEditorState) return;
            params?.onText(editorState.read($readPlainText));
          }),
        );
        return () => {
          unregister();
          params?.onEditor(null);
        };
      },
    ]);
  },
});
