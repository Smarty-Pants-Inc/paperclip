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

/** The text node and offset at a position in the joined text; at a node boundary, the later node if `later`. */
function $pointAt(nodes: TextNode[], position: number, later: boolean): [TextNode, number] | null {
  let left = position;
  for (let i = 0; i < nodes.length; i++) {
    const size = nodes[i].getTextContentSize();
    if (left < size || (left === size && !(later && i + 1 < nodes.length))) return [nodes[i], left];
    left -= size;
  }
  return null;
}

/** Put the caret back with the text around it after the editor's content was replaced. Text
 * added above the caret (a returned message) or below it leaves the caret where it was. */
export function $restoreCaret({ text, before, atStart, emptyLine }: Caret) {
  const root = $getRoot(), nodes = root.getAllTextNodes(), next = textOf(nodes);
  const min = Math.min(text.length, next.length);
  let prefix = 0;
  while (prefix < min && text[prefix] === next[prefix]) prefix++;
  let suffix = 0;
  while (suffix < min && text[text.length - 1 - suffix] === next[next.length - 1 - suffix]) suffix++;
  const after = text.length - before;
  // Where the caret is now if the text before it, or the text after it, is unchanged.
  const fromStart = before <= prefix ? before : null;
  const fromEnd = after <= suffix ? next.length - after : null;
  if (emptyLine) {
    // Stored markdown keeps no empty line: put one back beside the unchanged text it touched.
    const line = $createParagraphNode();
    const following = after > 0 && fromEnd !== null ? $pointAt(nodes, fromEnd, true) : null;
    const preceding = !following && before > 0 && (fromStart ?? fromEnd) !== null ? $pointAt(nodes, (fromStart ?? fromEnd)!, false) : null;
    if (following) following[0].getTopLevelElementOrThrow().insertBefore(line);
    else if (preceding) preceding[0].getTopLevelElementOrThrow().insertAfter(line);
    else root.append(line);
    line.select();
    return;
  }
  // Both fit where text was added between them: stay with the text the caret touched.
  const position = fromStart !== null && fromEnd !== null ? (atStart ? fromEnd : fromStart)
    : fromStart ?? fromEnd ?? Math.max(0, next.length - suffix);
  const point = $pointAt(nodes, position, atStart);
  if (point) point[0].select(point[1], point[1]);
  else root.selectEnd();
}
