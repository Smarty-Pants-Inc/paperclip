import { createRootEditorSubscription$, realmPlugin } from "@mdxeditor/editor";
import { $createParagraphNode, $getRoot, $getSelection, $isElementNode, $isRangeSelection, type ElementNode, type LexicalEditor, type LexicalNode, type TextNode } from "lexical";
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

/** The caret as its top-level block (paragraph, list, quote...) and the text offset in it.
 * Returned messages and appended text arrive as whole blocks, so blocks are what move. */
export interface Caret { blocks: string[]; block: number; offset: number }

const textOf = (node: LexicalNode) => $isElementNode(node) ? node.getAllTextNodes().map(text => text.getTextContent()).join("") : node.getTextContent();

/** Where the caret is, while the person is in the editor. */
export function readCaret(editor: LexicalEditor): Caret | null {
  const element = editor.getRootElement();
  if (!element || !element.contains(document.activeElement)) return null;
  return editor.getEditorState().read(() => {
    const selection = $getSelection();
    if (!$isRangeSelection(selection)) return null;
    const root = $getRoot(), children = root.getChildren(), { focus } = selection;
    let point: LexicalNode = focus.getNode(), offset = focus.offset;
    if (point.is(root)) {
      // Between blocks: the start of the next one, else the end of the last.
      const next = children[offset] ?? null;
      if (!next && !children.length) return null;
      point = next ?? children[children.length - 1];
      offset = next ? 0 : $isElementNode(point) ? point.getChildrenSize() : point.getTextContentSize();
    }
    const top = point.getTopLevelElement();
    if (!top) return null;
    const nodes = $isElementNode(top) ? top.getAllTextNodes() : [];
    let before = 0;
    if ($isElementNode(point)) {
      const child = point.getChildAtIndex(offset);
      for (const node of nodes) {
        if (child ? child.is(node) || ($isElementNode(child) && child.isParentOf(node)) : !node.isBefore(point)) break;
        before += node.getTextContentSize();
      }
    } else {
      for (const node of nodes) {
        if (node.is(point)) break;
        before += node.getTextContentSize();
      }
      before += offset;
    }
    return { blocks: children.map(textOf), block: top.getIndexWithinParent(), offset: before };
  });
}

function $selectIn(block: LexicalNode, offset: number) {
  if (!$isElementNode(block)) return void block.selectNext();
  let left = offset;
  const nodes = block.getAllTextNodes();
  for (const node of nodes) {
    const size = node.getTextContentSize();
    if (left <= size) return void node.select(left, left);
    left -= size;
  }
  if (nodes.length) nodes[nodes.length - 1].select(); else block.selectEnd();
}

/** Put the caret back in its own block after the editor's content was replaced. */
export function $restoreCaret({ blocks, block, offset }: Caret) {
  const root = $getRoot(), children = root.getChildren(), next = children.map(textOf);
  // Stored markdown keeps no empty paragraph: match without it, then put one back.
  const emptyLine = blocks[block] === "";
  const old = emptyLine ? blocks.filter((_, i) => i !== block) : blocks;
  const min = Math.min(old.length, next.length);
  let prefix = 0;
  while (prefix < min && old[prefix] === next[prefix]) prefix++;
  let suffix = 0;
  while (suffix < min && old[old.length - 1 - suffix] === next[next.length - 1 - suffix]) suffix++;
  // The new index of an unchanged old block; the earlier copy where both sides match.
  const moved = (i: number) => i >= 0 && i < old.length
    ? i < prefix ? i : i >= old.length - suffix ? next.length - (old.length - i) : null : null;
  if (emptyLine) {
    const line = $createParagraphNode();
    const following = moved(block), preceding = moved(block - 1);
    if (following !== null) children[following].insertBefore(line);
    else if (preceding !== null) children[preceding].insertAfter(line);
    else root.append(line);
    line.select();
    return;
  }
  const index = moved(block);
  if (index !== null) return $selectIn(children[index], offset);
  // The caret's own block changed: the end of the changed part.
  const last = children[Math.max(0, next.length - suffix - 1)] as ElementNode | undefined;
  if (last) $selectIn(last, Number.MAX_SAFE_INTEGER); else root.selectEnd();
}
