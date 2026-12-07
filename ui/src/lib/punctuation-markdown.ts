import { fromMarkdown } from "mdast-util-from-markdown";
import { gfmFromMarkdown } from "mdast-util-gfm";
import { gfm } from "micromark-extension-gfm";
import { isEscaped, rewriteMarkdownProse } from "./underscore-markdown";

const ESCAPED_PUNCTUATION_RE = /\\[*~[`]/g;
const GFM_OPTIONS = { extensions: [gfm()], mdastExtensions: [gfmFromMarkdown()] };

function markdownTree(markdown: string): string {
  return JSON.stringify(fromMarkdown(markdown, GFM_OPTIONS), (key, value) =>
    key === "position" ? undefined : value);
}

/** Remove redundant MDXEditor prose escapes without changing the rendered Markdown. */
export function unescapeProsePunctuation(markdown: string): string {
  if (markdown.search(ESCAPED_PUNCTUATION_RE) === -1) return markdown;

  const candidate = rewriteMarkdownProse(markdown, (prose) =>
    prose.replace(ESCAPED_PUNCTUATION_RE, (match: string, offset: number) =>
      // Keep any escaped backslashes; only remove the escape on the punctuation.
      isEscaped(prose, offset) ? match : match[1]!));
  if (candidate === markdown) return markdown;

  // Check the whole document: escapes can interact across a paragraph or with
  // a link definition elsewhere. Use GFM as the display does (e.g. ~ and [ ]).
  try {
    return markdownTree(markdown) === markdownTree(candidate) ? candidate : markdown;
  } catch {
    return markdown;
  }
}
