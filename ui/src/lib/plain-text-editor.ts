import { $createImageNode, $isImageNode, createRootEditorSubscription$, realmPlugin } from "@mdxeditor/editor";
import { $createLinkNode, $isLinkNode } from "@lexical/link";
import {
  $createLineBreakNode,
  $createParagraphNode,
  $createTextNode,
  $getRoot,
  $getSelection,
  $isElementNode,
  $isLineBreakNode,
  $isRangeSelection,
  COMMAND_PRIORITY_CRITICAL,
  FORMAT_TEXT_COMMAND,
  INSERT_PARAGRAPH_COMMAND,
  mergeRegister,
  type ElementNode,
  type LexicalEditor,
  type LexicalNode,
} from "lexical";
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

function appendLine(paragraph: ElementNode, line: string) {
  let last = 0;
  for (const match of line.matchAll(NODE_SYNTAX)) {
    const [whole, bang, label, href, title] = match;
    const image = bang === "!";
    if (!image && (!label || title !== undefined || !parseMentionChipHref(href))) continue;
    const start = match.index ?? 0;
    if (start > last) paragraph.append($createTextNode(line.slice(last, start)));
    paragraph.append(image
      ? $createImageNode({ src: href, altText: label, title })
      : $createLinkNode(href).append($createTextNode(label)));
    last = start + whole.length;
  }
  if (last < line.length) paragraph.append($createTextNode(line.slice(last)));
}

/** Replace the editor content with `text`: one paragraph, a line break per newline, chips and images for their syntax. */
export function $loadPlainText(text: string) {
  const root = $getRoot();
  root.clear();
  const paragraph = $createParagraphNode();
  for (const [index, line] of text.split("\n").entries()) {
    if (index > 0) paragraph.append($createLineBreakNode());
    appendLine(paragraph, line);
  }
  root.append(paragraph);
}

function inlineText(node: LexicalNode): string {
  if ($isLineBreakNode(node)) return "\n";
  if ($isLinkNode(node)) {
    const label = node.getTextContent();
    const url = node.getURL();
    return parseMentionChipHref(url) ? `[${label}](${url})` : label;
  }
  if ($isImageNode(node)) {
    const title = node.getTitle();
    return `![${node.getAltText()}](${node.getSrc()}${title ? ` "${title}"` : ""})`;
  }
  if ($isElementNode(node)) return node.getChildren().map(inlineText).join("");
  return node.getTextContent();
}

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
          // Formatting has no plain-text form: Ctrl+B and Ctrl+I do nothing.
          editor.registerCommand(FORMAT_TEXT_COMMAND, () => true, COMMAND_PRIORITY_CRITICAL),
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
