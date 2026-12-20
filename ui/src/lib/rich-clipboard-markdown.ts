import * as mdxeditor from "@mdxeditor/editor";
import { exportVisitors$, usedLexicalNodes$, type RealmPlugin } from "@mdxeditor/editor";
import { $generateNodesFromSerializedNodes, $insertDataTransferForRichText } from "@lexical/clipboard";
import {
  $createParagraphNode,
  $getRoot,
  $isDecoratorNode,
  $isElementNode,
  createEditor,
  type Klass,
  type LexicalNode,
  type LexicalNodeReplacement,
  type SerializedLexicalNode,
} from "lexical";
import { markdownEditorPlugins } from "./markdown-editor-plugins";
import { MentionAwareLinkNode, mentionAwareLinkNodeReplacement } from "./mention-aware-link-node";

/**
 * Markdown for Lexical's structured clipboard data copied from the rich
 * editor (for example a New task description), written by MDXEditor's own
 * export path: the same nodes, visitors and Markdown options as the rich
 * editor, in a headless editor. Text is written as it is, without escapes.
 *
 * Returns null when a node is not one the rich editor knows, the export
 * fails, or the result does not hold every source text unchanged; the paste
 * is then refused rather than inserted with something missing.
 */

interface RealmLike {
  getValue<T>(cell: unknown): T;
}
type RealmConstructor = new () => RealmLike;

let realmConstructor: RealmConstructor | null = null;
let reportedMissingExport = false;

/** The plain-text plugin passes the realm class it runs in (MDXEditor's own). */
export function rememberRealmClass(realm: object) {
  realmConstructor ??= realm.constructor as RealmConstructor;
}

/** The rich editor's plugins (the same list `MarkdownEditor` uses), with MDXEditor's core. */
function richPlugins(corePlugin: NonNullable<UntypedExports["corePlugin"]>): RealmPlugin[] {
  return [
    // MDXEditor's own core with its default Markdown options, as `MarkdownEditor` mounts it.
    corePlugin({ suppressHtmlProcessing: true, toMarkdownOptions: { listItemIndent: "one" }, initialMarkdown: "" }),
    ...markdownEditorPlugins({ submitKeyRef: { current: "mod-enter" } }),
  ];
}

/**
 * Runtime exports of @mdxeditor/editor 4.2.3 that its type declarations leave
 * out. If an upgrade removes one, the paste is refused and this is logged once.
 */
interface UntypedExports {
  corePlugin?: (params: Record<string, unknown>) => RealmPlugin;
  exportMarkdownFromLexical?: ExportMarkdown;
  toMarkdownExtensions$?: unknown;
  toMarkdownOptions$?: unknown;
}

type ExportMarkdown = (options: {
  root: ReturnType<typeof $getRoot>;
  visitors: unknown[];
  toMarkdownExtensions: unknown[];
  toMarkdownOptions: Record<string, unknown>;
  jsxComponentDescriptors: unknown[];
  jsxIsAvailable: boolean;
}) => string;

interface SerializedJson {
  type?: string;
  text?: string;
  code?: string;
  children?: SerializedJson[];
  mdastNode?: MdastJson;
}
interface MdastJson {
  type?: string;
  value?: string;
  children?: MdastJson[];
}

interface SourceParts {
  /** Text runs and code bodies outside tables. */
  texts: string[];
  /** Text runs inside table cells, where the export writes `|` as `\|`. */
  cellTexts: string[];
  /** For each table row, in order, its number of cells. */
  rowCells: number[];
  /** For each line break with text before it, that text: the export must end a line there. */
  textsBeforeBreaks: string[];
  /** Line breaks at the end of the selection, after its last text, however deep. */
  trailingBreaks: number;
}

/** The source's text runs, code bodies and table shape, to check the result against. */
function sourceParts(nodes: SerializedJson[]): SourceParts {
  const parts: SourceParts = { texts: [], cellTexts: [], rowCells: [], textsBeforeBreaks: [], trailingBreaks: 0 };
  const leaves: SerializedJson[] = [];
  const mdast = (node: MdastJson) => {
    if (node.type === "tableRow") parts.rowCells.push(node.children?.length ?? 0);
    if (node.value) parts.cellTexts.push(node.value);
    node.children?.forEach(mdast);
  };
  const walk = (node: SerializedJson) => {
    if (!node.children?.length) leaves.push(node);
    node.children?.forEach((child, index, siblings) => {
      const before = siblings[index - 1] && lastText(siblings[index - 1]!);
      if (child.type === "linebreak" && before) parts.textsBeforeBreaks.push(before);
    });
    if (node.text) parts.texts.push(node.text);
    if (node.code) parts.texts.push(node.code);
    if (node.mdastNode) mdast(node.mdastNode);
    node.children?.forEach(walk);
  };
  nodes.forEach(walk);
  // The selection's own last line breaks, wherever its last block nests them
  // (a list item's line break ends inside the list).
  for (let index = leaves.length - 1; index >= 0 && leaves[index]?.type === "linebreak"; index--) parts.trailingBreaks += 1;
  return parts;
}

/** The last text run of an inline node: itself, or the last one inside a link. */
function lastText(node: SerializedJson): string | undefined {
  if (node.text) return node.text;
  for (let index = (node.children?.length ?? 0) - 1; index >= 0; index--) {
    const text = lastText(node.children![index]!);
    if (text) return text;
  }
  return undefined;
}

const count = (text: string, part: string) => text.split(part).length - 1;
const literal = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
/** Markdown that may close inline formatting or a link after a text run. */
const CLOSERS = "(?:\\*\\*|\\*|__|_|~~|`+|</[a-z]+>|\\]\\([^)\\n]*\\))*";

/** For each table row of `markdown` outside code blocks, its number of cells (GFM: unescaped pipes). */
function writtenRowCells(markdown: string): number[] {
  const rows: number[] = [];
  let fence: string | null = null;
  for (const line of markdown.split("\n")) {
    const marker = /^\s*(`{3,}|~{3,})/.exec(line)?.[1];
    if (fence === null && marker) { fence = marker; continue; }
    if (fence !== null) {
      if (marker && marker[0] === fence[0] && marker.length >= fence.length) fence = null;
      continue;
    }
    if (!/^\s*\|/.test(line) || /^\s*\|(\s*:?-+:?\s*\|)+\s*$/.test(line)) continue;
    rows.push(count(line.replace(/\\./g, ""), "|") - 1);
  }
  return rows;
}

/** The export holds every source text unchanged, no added escapes, and each table row's cells. */
function faithful(markdown: string, parts: SourceParts): boolean {
  if (parts.texts.some((text) => !markdown.includes(text))) return false;
  // Only a table cell's `|` is written as `\|` (the table's own syntax).
  const cells = markdown.replaceAll("\\|", "|");
  if (parts.cellTexts.some((text) => !cells.includes(text))) return false;
  const sourceBackslashes = [...parts.texts, ...parts.cellTexts].reduce((sum, text) => sum + count(text, "\\"), 0);
  const cellPipes = parts.cellTexts.reduce((sum, text) => sum + count(text, "|"), 0);
  if (count(markdown, "\\") > sourceBackslashes + cellPipes) return false;
  // Each line break ends its line right after the text before it.
  if (parts.textsBeforeBreaks.some((text) => !new RegExp(`${literal(text)}${CLOSERS}\n`).test(markdown))) return false;
  const written = writtenRowCells(markdown);
  return written.length === parts.rowCells.length && written.every((cells, index) => cells === parts.rowCells[index]);
}

function clipboardEditor() {
  const { corePlugin, exportMarkdownFromLexical: exportMarkdown, toMarkdownExtensions$, toMarkdownOptions$ } = mdxeditor as unknown as UntypedExports;
  if (!realmConstructor || !corePlugin || !exportMarkdown || !toMarkdownExtensions$ || !toMarkdownOptions$) {
    if (!reportedMissingExport) {
      reportedMissingExport = true;
      console.error("@mdxeditor/editor no longer provides the Markdown export used for pasted rich content; such pastes are refused.");
    }
    return null;
  }
  const realm = new realmConstructor();
  for (const plugin of richPlugins(corePlugin)) (plugin as { init?: (realm: RealmLike) => void }).init?.(realm);
  const nodes = realm.getValue<Array<Klass<LexicalNode> | LexicalNodeReplacement>>(usedLexicalNodes$);
  const editor = createEditor({
    namespace: "paperclip-rich-clipboard",
    nodes: [...nodes, MentionAwareLinkNode, mentionAwareLinkNodeReplacement],
    onError: (error) => { throw error; },
  });
  return { editor, exportMarkdown, realm, toMarkdownOptions$, toMarkdownExtensions$ };
}

/** Use the rich editor's own paste and export rules, including Markdown escapes. */
export function importRichPaste(data: DataTransfer, visible: string): string | null {
  try {
    const context = clipboardEditor();
    if (!context) return null;
    const { editor, exportMarkdown, realm, toMarkdownOptions$, toMarkdownExtensions$ } = context;
    let markdown = "";
    editor.update(() => {
      const root = $getRoot();
      const paragraph = $createParagraphNode();
      root.append(paragraph);
      $insertDataTransferForRichText(data, paragraph.selectStart(), editor);
      const original = data.getData("text/plain");
      if (visible !== original) {
        // Apply the user's edit to the imported range, not its Markdown.
        // Lexical carries the starting format across a replacement. If the
        // clipboard flavors disagree, never replay stale content.
        const runs = root.getAllTextNodes();
        if (runs.map(node => node.getTextContent()).join("") !== original) return;
        let first = 0;
        while (original[first] === visible[first]) first++;
        const delta = visible.length - original.length;
        let end = original.length;
        while (end > first && end + delta > first && original[end - 1] === visible[end + delta - 1]) end--;
        const point = (offset: number) => {
          for (const node of runs) {
            if (offset <= node.getTextContentSize()) return { node, offset };
            offset -= node.getTextContentSize();
          }
        };
        const from = point(first), to = point(end);
        if (!from || !to) return;
        const range = from.node.select(from.offset, from.offset);
        range.setTextNodeRange(from.node, from.offset, to.node, to.offset);
        range.setFormat(from.node.getFormat());
        range.insertText(visible.slice(first, end + delta));
      }
      markdown = exportMarkdown({
        root,
        visitors: realm.getValue<unknown[]>(exportVisitors$),
        toMarkdownExtensions: realm.getValue<unknown[]>(toMarkdownExtensions$),
        toMarkdownOptions: realm.getValue<Record<string, unknown>>(toMarkdownOptions$),
        jsxComponentDescriptors: [],
        jsxIsAvailable: false,
      });
    }, { discrete: true });
    // The exporter terminates its document; a clipboard fragment does not.
    if (!markdown) return null;
    const trailing = visible.match(/\n+$/)?.[0] ?? "";
    return markdown.replace(/\n+$/, "") + trailing || null;
  } catch {
    return null;
  }
}

export function richClipboardMarkdown(serialized: unknown[]): string | null {
  try {
    const context = clipboardEditor();
    if (!context) return null;
    const { editor, exportMarkdown, realm, toMarkdownOptions$, toMarkdownExtensions$ } = context;
    let markdown = "";
    editor.update(() => {
      const root = $getRoot();
      let paragraph: ReturnType<typeof $createParagraphNode> | null = null;
      for (const node of $generateNodesFromSerializedNodes(serialized as SerializedLexicalNode[])) {
        // Block nodes (paragraphs, lists, a table or code block) go to the root;
        // inline ones are collected into a paragraph.
        if (($isElementNode(node) || $isDecoratorNode(node)) && !node.isInline()) {
          paragraph = null;
          root.append(node);
        } else {
          if (!paragraph) root.append(paragraph = $createParagraphNode());
          paragraph.append(node);
        }
      }
      markdown = exportMarkdown({
        root,
        visitors: realm.getValue<unknown[]>(exportVisitors$),
        toMarkdownExtensions: realm.getValue<unknown[]>(toMarkdownExtensions$),
        toMarkdownOptions: {
          ...realm.getValue<Record<string, unknown>>(toMarkdownOptions$),
          // Text as it is: no backslash escapes for Markdown characters.
          // A `|` in a table cell keeps its escape, which is the table's syntax.
          handlers: {
            text: (node: { value: string }, _parent: unknown, state: { stack: string[] }) =>
              state.stack.includes("tableCell") ? node.value.replaceAll("|", "\\|") : node.value,
            // A line break the person made is a newline, as in the chat's own text.
            break: () => "\n",
          },
        },
        jsxComponentDescriptors: [],
        jsxIsAvailable: false,
      });
    }, { discrete: true });
    // The exporter ends with its own newlines; the copied line breaks at the
    // end of the selection are kept.
    const parts = sourceParts(serialized as SerializedJson[]);
    markdown = markdown.replace(/\n+$/, "") + "\n".repeat(parts.trailingBreaks);
    if (!faithful(markdown, parts)) return null;
    return markdown;
  } catch {
    return null;
  }
}
