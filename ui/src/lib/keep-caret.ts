import { createRootEditorSubscription$, realmPlugin } from "@mdxeditor/editor";
import { $createParagraphNode, $getRoot, $getSelection, $isElementNode, $isParagraphNode, $isRangeSelection, $isTextNode, type LexicalEditor, type LexicalNode } from "lexical";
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

/** The caret as its top-level block (paragraph, list, quote...), the child path from that block
 * to the caret's node, and the offset there. Returned messages arrive as whole blocks, and an
 * unchanged block imports to the same structure, so the path finds the same place again. */
export interface Caret { blocks: string[]; block: number; path: number[]; offset: number; text: boolean; textOffset: number; emptyLine: boolean }

const textOf = (node: LexicalNode) => $isElementNode(node) ? node.getAllTextNodes().map(text => text.getTextContent()).join("") : node.getTextContent();

/** Top-level blocks in markdown: runs of non-blank lines, a fenced code block counting as one. */
export function blocksIn(markdown: string): number {
  let count = 0, fence = false, open = false;
  for (const line of markdown.split("\n")) {
    if (/^\s*(```|~~~)/.test(line)) fence = !fence;
    if (!fence && !line.trim()) { open = false; continue; }
    if (!open) { count++; open = true; }
  }
  return count;
}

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
      if (!children.length) return null;
      point = children[offset] ?? children[children.length - 1];
      offset = children[offset] ? 0 : $isElementNode(point) ? point.getChildrenSize() : point.getTextContentSize();
    }
    const top = point.getTopLevelElement();
    if (!top) return null;
    const path: number[] = [];
    for (let node: LexicalNode = point; !node.is(top); node = node.getParentOrThrow()) path.unshift(node.getIndexWithinParent());
    // A text offset in the block, for when the path no longer fits.
    let textOffset = 0;
    const child = $isElementNode(point) ? point.getChildAtIndex(offset) : null;
    for (const node of $isElementNode(top) ? top.getAllTextNodes() : []) {
      if (node.is(point)) { textOffset += offset; break; }
      if (child && (child.is(node) || ($isElementNode(child) && child.isParentOf(node)))) break;
      if (!node.isBefore(point)) break;
      textOffset += node.getTextContentSize();
    }
    return {
      blocks: children.map(textOf), block: top.getIndexWithinParent(), path, offset, text: $isTextNode(point), textOffset,
      emptyLine: $isParagraphNode(top) && top.getTextContentSize() === 0,
    };
  });
}

function $selectAt(block: LexicalNode, caret: Caret) {
  let node: LexicalNode | null = block;
  for (const index of caret.path) node = $isElementNode(node) ? node.getChildAtIndex(index) : null;
  if (caret.text && $isTextNode(node)) {
    const at = Math.min(caret.offset, node.getTextContentSize());
    return void node.select(at, at);
  }
  if (!caret.text && $isElementNode(node)) {
    const at = Math.min(caret.offset, node.getChildrenSize());
    return void node.select(at, at);
  }
  // The structure differs: the same text offset in the block.
  let left = caret.textOffset;
  const nodes = $isElementNode(block) ? block.getAllTextNodes() : [];
  for (const text of nodes) {
    const size = text.getTextContentSize();
    if (left <= size) return void text.select(left, left);
    left -= size;
  }
  if ($isElementNode(block)) block.selectEnd(); else block.selectNext();
}

/** Put the caret back in its own block after the editor's content was replaced. `above` is
 * how many of the old blocks stay above the inserted text, when the owner knows it. */
export function $restoreCaret(caret: Caret, above?: number) {
  const { blocks, block, emptyLine } = caret;
  const root = $getRoot(), children = root.getChildren();
  // Empty paragraphs are not stored (and an import may add one): match the others only.
  const oldAt = blocks.flatMap((text, i) => text ? [i] : []), old = oldAt.map(i => blocks[i]);
  const newAt = children.flatMap((child, i) => textOf(child) ? [i] : []), next = newAt.map(i => textOf(children[i]));
  const min = Math.min(old.length, next.length);
  let prefix = 0;
  while (prefix < min && old[prefix] === next[prefix]) prefix++;
  let suffix = 0;
  while (suffix < min && old[old.length - 1 - suffix] === next[next.length - 1 - suffix]) suffix++;
  // The new block of an unchanged old one: by the owner's insertion point when it fits,
  // else from the start, else from the end (the earlier copy where both sides match).
  const moved = (i: number) => {
    if (i < 0 || i >= old.length) return null;
    if (above !== undefined) {
      const at = i < above ? i : i + next.length - old.length;
      if (next[at] === old[i]) return children[newAt[at]];
    }
    const at = i < prefix ? i : i >= old.length - suffix ? next.length - (old.length - i) : null;
    return at === null ? null : children[newAt[at]];
  };
  if (emptyLine) {
    const line = $createParagraphNode();
    const after = oldAt.findIndex(i => i > block);
    const following = after < 0 ? null : moved(after), preceding = moved((after < 0 ? old.length : after) - 1);
    if (following) following.insertBefore(line);
    else if (preceding) preceding.insertAfter(line);
    else root.append(line);
    line.select();
    return;
  }
  const own = moved(oldAt.indexOf(block));
  if (own) return $selectAt(own, caret);
  // The caret's own block changed: the end of the changed part.
  const last = children[newAt[Math.max(0, next.length - suffix - 1)] ?? children.length - 1];
  if ($isElementNode(last)) last.selectEnd(); else root.selectEnd();
}
