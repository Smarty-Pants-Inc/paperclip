import * as mdxeditor from "@mdxeditor/editor";
import { exportVisitors$, usedLexicalNodes$, type RealmPlugin } from "@mdxeditor/editor";
import { $generateNodesFromSerializedNodes } from "@lexical/clipboard";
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
  /** Line break nodes: all of them, and those ending the selection. */
  breaks: number;
  trailingBreaks: number;
}

/** The source's text runs, code bodies and table shape, to check the result against. */
function sourceParts(nodes: SerializedJson[]): SourceParts {
  const parts: SourceParts = { texts: [], cellTexts: [], rowCells: [], breaks: 0, trailingBreaks: 0 };
  const mdast = (node: MdastJson) => {
    if (node.type === "tableRow") parts.rowCells.push(node.children?.length ?? 0);
    if (node.value) parts.cellTexts.push(node.value);
    node.children?.forEach(mdast);
  };
  const walk = (node: SerializedJson) => {
    if (node.type === "linebreak") parts.breaks += 1;
    if (node.text) parts.texts.push(node.text);
    if (node.code) parts.texts.push(node.code);
    if (node.mdastNode) mdast(node.mdastNode);
    node.children?.forEach(walk);
  };
  nodes.forEach(walk);
  // The selection's own last line breaks: at its end, or at the end of its last block.
  const last = nodes.at(-1);
  const tail = last?.type === "linebreak" ? nodes : last?.children ?? [];
  for (let index = tail.length - 1; index >= 0 && tail[index]?.type === "linebreak"; index--) parts.trailingBreaks += 1;
  return parts;
}

const count = (text: string, part: string) => text.split(part).length - 1;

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
  if (count(markdown, "\n") < parts.breaks) return false;
  const written = writtenRowCells(markdown);
  return written.length === parts.rowCells.length && written.every((cells, index) => cells === parts.rowCells[index]);
}

export function richClipboardMarkdown(serialized: unknown[]): string | null {
  const { corePlugin, exportMarkdownFromLexical: exportMarkdown, toMarkdownExtensions$, toMarkdownOptions$ } = mdxeditor as unknown as UntypedExports;
  if (!realmConstructor || !corePlugin || !exportMarkdown || !toMarkdownExtensions$ || !toMarkdownOptions$) {
    if (!reportedMissingExport) {
      reportedMissingExport = true;
      console.error("@mdxeditor/editor no longer provides the Markdown export used for pasted rich content; such pastes are refused.");
    }
    return null;
  }
  try {
    const realm = new realmConstructor();
    for (const plugin of richPlugins(corePlugin)) (plugin as { init?: (realm: RealmLike) => void }).init?.(realm);
    const nodes = realm.getValue<Array<Klass<LexicalNode> | LexicalNodeReplacement>>(usedLexicalNodes$);
    const editor = createEditor({
      namespace: "paperclip-rich-clipboard",
      nodes: [...nodes, MentionAwareLinkNode, mentionAwareLinkNodeReplacement],
      onError: (error) => { throw error; },
    });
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
