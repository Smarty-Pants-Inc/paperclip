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
  type BaseSelection,
  type LexicalEditor,
  type LexicalNode,
  type RangeSelection,
} from "lexical";
import { copyTextToClipboard } from "./clipboard";
import { parseMentionChipHref } from "./mention-chips";
import { rememberRealmClass, richClipboardMarkdown } from "./rich-clipboard-markdown";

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
  // Inside a code block or an inline code span of the text already there,
  // everything pasted is text.
  if ($isInsideCode(selection)) {
    selection.insertRawText(text);
    return;
  }
  const nodes = $plainTextNodes(text);
  if (nodes.some((node) => $isLinkNode(node) || $isImageNode(node))) selection.insertNodes(nodes);
  else selection.insertRawText(text);
}

/** The editor's text before the start of `selection`. */
function $textBeforeSelection(selection: RangeSelection): string {
  const point = selection.isBackward() ? selection.focus : selection.anchor;
  const target = point.getNode();
  const lines: string[] = [];
  for (const block of $getRoot().getChildren()) {
    let text = "";
    const children = $isElementNode(block) ? block.getChildren() : [block];
    if (block.is(target)) {
      lines.push(children.slice(0, point.offset).map(inlineText).join(""));
      return lines.join("\n");
    }
    for (const child of children) {
      if (child.is(target)) return [...lines, text + child.getTextContent().slice(0, point.offset)].join("\n");
      if ($isElementNode(child) && target.getParents().some((parent) => parent.is(child))) {
        // Inside a chip: everything before it counts, the chip does not.
        return [...lines, text].join("\n");
      }
      text += inlineText(child);
    }
    lines.push(text);
  }
  return lines.join("\n");
}

/** Whether `selection` starts inside a fenced block or an open inline code span. */
function $isInsideCode(selection: RangeSelection): boolean {
  let fence: string | null = null;
  const lines = $textBeforeSelection(selection).split("\n");
  for (const line of lines.slice(0, -1)) {
    const marker = /^ {0,3}(`{3,}|~{3,})/.exec(line)?.[1];
    if (fence === null && marker) fence = marker;
    else if (fence !== null && marker && marker[0] === fence[0] && marker.length >= fence.length && line.trim() === marker) fence = null;
  }
  if (fence !== null) return true;
  // On the current line: a backtick run with no matching run after it is open.
  const current = lines.at(-1) ?? "";
  const runs = [...current.matchAll(/`+/g)];
  for (let i = 0; i < runs.length; i++) {
    const close = runs.slice(i + 1).find((run) => run[0].length === runs[i]![0].length);
    if (!close) return true;
    i = runs.indexOf(close);
  }
  return false;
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
 * The text a paste inserts. Lexical's own clipboard data copied from the rich
 * editor (for example a New task description) is written as its Markdown by
 * MDXEditor's own export (see `rich-clipboard-markdown.ts`); otherwise the
 * plain-text flavour is taken as it is. Null when rich content cannot be
 * written faithfully: the paste is refused, because its plain-text flavour
 * leaves out tables and code blocks.
 */
function pastedText(data: DataTransfer): string | null {
  const json = data.getData("application/x-lexical-editor");
  if (!json) return data.getData("text/plain").replace(/\r\n?/g, "\n");
  try {
    const payload = JSON.parse(json) as { nodes?: unknown };
    return Array.isArray(payload.nodes) ? richClipboardMarkdown(payload.nodes) : null;
  } catch {
    return null;
  }
}

/** Removes the selected nodes and returns a caret where they were. */
function $selectionInPlaceOf(selection: BaseSelection): RangeSelection | null {
  const nodes = selection.getNodes();
  const first = nodes[0];
  if (!first) return null;
  const caret = first.selectPrevious();
  for (const node of nodes) node.remove();
  return $isRangeSelection(caret) ? caret : null;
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

/** The caret as an offset in the text, while the person is in the editor; null otherwise. */
export function readPlainCaret(editor: LexicalEditor): number | null {
  const root = editor.getRootElement();
  if (!root || !root.contains(document.activeElement)) return null;
  return editor.getEditorState().read(() => {
    const selection = $getSelection();
    return $isRangeSelection(selection) ? $textBeforeSelection(selection).length : null;
  });
}

/** Put the caret at `offset` in the text; inside a chip or image, after it. */
export function $selectPlainOffset(offset: number) {
  let left = offset;
  for (const [index, block] of $getRoot().getChildren().entries()) {
    if (index > 0) left -= 1;
    if (!$isElementNode(block)) continue;
    const children = block.getChildren();
    if (left <= 0) return void block.select(0, 0);
    for (const [at, child] of children.entries()) {
      const size = inlineText(child).length;
      if (left <= size) {
        if ($isTextNode(child)) return void child.select(left, left);
        return void block.select(at + 1, at + 1);
      }
      left -= size;
    }
    if (left === 0) return void block.selectEnd();
  }
  $getRoot().selectEnd();
}

/**
 * Where a caret at `before` in `old` belongs in `next`, the text after a load.
 * `at`: where the owner inserted text into `old`, when it knows. At that point
 * the caret stays with the text it touches: inserted text that begins with a
 * line break was added after the text before it.
 */
export function movedPlainOffset(old: string, next: string, before: number, at?: number): number {
  const added = next.length - old.length;
  if (at !== undefined && added >= 0 && next.startsWith(old.slice(0, at)) && next.endsWith(old.slice(at))) {
    return before < at || (before === at && next[at] === "\n") ? before : before + added;
  }
  // Otherwise the unchanged text before the caret, else the unchanged text after it;
  // where both are unchanged, a caret at the start of a line stays with that line.
  const min = Math.min(old.length, next.length);
  let prefix = 0;
  while (prefix < min && old[prefix] === next[prefix]) prefix++;
  let suffix = 0;
  while (suffix < min && old[old.length - 1 - suffix] === next[next.length - 1 - suffix]) suffix++;
  const fromStart = before <= prefix, fromEnd = old.length - before <= suffix;
  if (fromEnd && (!fromStart || before === 0 || old[before - 1] === "\n")) return next.length - (old.length - before);
  if (fromStart) return before;
  return Math.max(prefix, next.length - suffix);
}

export interface PlainTextEditorParams {
  /** Called once the editor exists; the caller loads its current text. */
  onEditor: (editor: LexicalEditor | null) => void;
  /** Called after an edit by the person (not after a load) with the editor's text. */
  onText: (text: string) => void;
  /** Called when a paste of rich content is refused because it cannot be kept exactly. */
  onPasteRefused?: () => void;
}

export const plainTextEditorPlugin = realmPlugin<PlainTextEditorParams>({
  init(realm, params) {
    rememberRealmClass(realm);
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
          // `\n`), or rich content as its Markdown; chip and image syntax
          // become a chip or an image. Pasted over a selected image or chip,
          // the text replaces it. Files go elsewhere.
          editor.registerCommand(PASTE_COMMAND, (event) => {
            const data = event instanceof ClipboardEvent ? event.clipboardData : null;
            if (!data || Array.from(data.types).includes("Files")) return false;
            // Validate first: a refused paste leaves the selection and content as they are.
            const text = pastedText(data);
            if (text === null) {
              event.preventDefault();
              params?.onPasteRefused?.();
              return true;
            }
            const current = $getSelection();
            const selection = $isNodeSelection(current) ? $selectionInPlaceOf(current) : $visibleSelection(editor);
            if (!selection) return false;
            event.preventDefault();
            $insertPlainText(selection, text);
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
