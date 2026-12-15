import { createRootEditorSubscription$, realmPlugin } from "@mdxeditor/editor";
import { $createParagraphNode, $getRoot, $getSelection, $isElementNode, $isParagraphNode, $isRangeSelection, type LexicalEditor, type TextNode } from "lexical";
import type { MutableRefObject } from "react";

/** Hands the rich editor's Lexical instance to its owner. */
export const lexicalHandlePlugin = realmPlugin<{ handle: MutableRefObject<LexicalEditor | null> }>({
  init(realm, params) {
    realm.pub(createRootEditorSubscription$, (editor) => {
      if (params) params.handle.current = editor;
      return () => { if (params?.handle.current === editor) params.handle.current = null; };
    });
  },
});

/** `atStart`: the caret begins a text node, so at a boundary it stays on the later side.
 * `emptyLine`: the caret is on an empty paragraph, which the stored markdown does not keep. */
export interface Caret { text: string; before: number; atStart: boolean; emptyLine: boolean }

const textOf = (nodes: TextNode[]) => nodes.map(node => node.getTextContent()).join("");

/** The text and how much of it is before the caret, while the person is in the editor. */
export function readCaret(editor: LexicalEditor): Caret | null {
  const root = editor.getRootElement();
  if (!root || !root.contains(document.activeElement)) return null;
  return editor.getEditorState().read(() => {
    const selection = $getSelection();
    if (!$isRangeSelection(selection)) return null;
    const { focus } = selection;
    const nodes = $getRoot().getAllTextNodes();
    const point = focus.getNode();
    const child = $isElementNode(point) ? point.getChildAtIndex(focus.offset) : null;
    let index = nodes.findIndex(node => node.is(point) || (child !== null && (child.is(node) || ($isElementNode(child) && child.isParentOf(node)))));
    const offset = index >= 0 && nodes[index].is(point) ? focus.offset : 0;
    const atStart = index >= 0 && offset === 0;
    const emptyLine = $isParagraphNode(point) && point.getTextContentSize() === 0;
    if (index < 0) index = nodes.filter(node => node.isBefore(point)).length;
    return { text: textOf(nodes), before: textOf(nodes.slice(0, index)).length + offset, atStart, emptyLine };
  });
}

/** Put the caret back with the text around it after the editor's content was replaced. Text
 * added above the caret (a returned message) or below it leaves the caret where it was. */
export function $restoreCaret({ text, before, atStart, emptyLine }: Caret) {
  const nodes = $getRoot().getAllTextNodes();
  const next = textOf(nodes);
  let suffix = 0;
  while (suffix < Math.min(text.length, next.length) && text[text.length - 1 - suffix] === next[next.length - 1 - suffix]) suffix++;
  let prefix = 0;
  while (prefix < Math.min(text.length, next.length) - suffix && text[prefix] === next[prefix]) prefix++;
  const afterSame = before >= text.length - suffix, beforeSame = before <= prefix;
  // Exactly where text was added, the caret stays with the text it touches.
  const fromEnd = afterSame && (!beforeSame || atStart);
  let left = fromEnd ? next.length - (text.length - before) : beforeSame ? before : next.length - suffix;
  for (let i = 0; i < nodes.length; i++) {
    const size = nodes[i].getTextContentSize();
    if (left < size || (left === size && !(atStart && i + 1 < nodes.length))) {
      nodes[i].select(left, left);
      if (emptyLine) {
        const line = $createParagraphNode();
        nodes[i].getTopLevelElementOrThrow().insertAfter(line);
        line.select();
      }
      return;
    }
    left -= size;
  }
  $getRoot().selectEnd();
}
