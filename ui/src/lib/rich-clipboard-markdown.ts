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
  value?: string;
  children?: MdastJson[];
}

/** Every text and code body of the source, to check that the result holds each unchanged. */
function sourceTexts(nodes: SerializedJson[]): string[] {
  const texts: string[] = [];
  const mdast = (node: MdastJson) => {
    if (node.value) texts.push(node.value);
    node.children?.forEach(mdast);
  };
  const walk = (node: SerializedJson) => {
    if (node.text) texts.push(node.text);
    if (node.code) texts.push(node.code);
    if (node.mdastNode) mdast(node.mdastNode);
    node.children?.forEach(walk);
  };
  nodes.forEach(walk);
  return texts;
}

// A table cell's `|` is written as `\|`, which is the table's own syntax.
const backslashes = (text: string) => text.replaceAll("\\|", "|").split("\\").length - 1;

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
          handlers: { text: (node: { value: string }) => node.value },
        },
        jsxComponentDescriptors: [],
        jsxIsAvailable: false,
      });
    }, { discrete: true });
    markdown = markdown.replace(/\n+$/, "");
    const texts = sourceTexts(serialized as SerializedJson[]);
    // A table cell's `|` is written as `\\|`, which is the table's own syntax.
    const written = markdown.replaceAll("\\|", "|");
    if (texts.some((text) => !written.includes(text))) return null;
    if (backslashes(markdown) > texts.reduce((sum, text) => sum + backslashes(text), 0)) return null;
    return markdown;
  } catch {
    return null;
  }
}
