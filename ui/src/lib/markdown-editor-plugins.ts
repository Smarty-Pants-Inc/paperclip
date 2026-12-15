import {
  codeBlockPlugin,
  codeMirrorPlugin,
  headingsPlugin,
  imagePlugin,
  linkDialogPlugin,
  linkPlugin,
  listsPlugin,
  markdownShortcutPlugin,
  quotePlugin,
  tablePlugin,
  thematicBreakPlugin,
  type CodeBlockEditorDescriptor,
  type RealmPlugin,
} from "@mdxeditor/editor";
import { listEditingPlugin } from "./list-editing";
import { mentionDeletionPlugin } from "./mention-deletion";
import { pasteNormalizationPlugin } from "./paste-normalization";

export function isSafeMarkdownLinkUrl(url: string): boolean {
  const trimmed = url.trim();
  if (!trimmed) return true;
  return !/^(javascript|data|vbscript):/i.test(trimmed);
}

export interface MarkdownEditorPluginOptions {
  submitKeyRef: { readonly current: "enter" | "mod-enter" };
  imageUploadHandler?: (file: File) => Promise<string>;
  codeBlockEditorDescriptors?: CodeBlockEditorDescriptor[];
  codeBlockLanguages?: Record<string, string>;
}

/**
 * The rich (Markdown) editor's plugins, in order. One definition, used by
 * `MarkdownEditor` and by the headless export of pasted rich content, so the
 * two cannot know different nodes.
 */
export function markdownEditorPlugins(options: MarkdownEditorPluginOptions): RealmPlugin[] {
  return [
    headingsPlugin(),
    listsPlugin(),
    quotePlugin(),
    tablePlugin(),
    linkPlugin({ validateUrl: isSafeMarkdownLinkUrl }),
    linkDialogPlugin(),
    mentionDeletionPlugin(),
    listEditingPlugin({ submitKeyRef: options.submitKeyRef }),
    pasteNormalizationPlugin(),
    thematicBreakPlugin(),
    codeBlockPlugin({
      defaultCodeBlockLanguage: "txt",
      ...(options.codeBlockEditorDescriptors ? { codeBlockEditorDescriptors: options.codeBlockEditorDescriptors } : {}),
    }),
    codeMirrorPlugin({ codeBlockLanguages: options.codeBlockLanguages ?? {} }),
    markdownShortcutPlugin(),
    imagePlugin({ imageUploadHandler: options.imageUploadHandler, disableImageSettingsButton: true }),
  ];
}
