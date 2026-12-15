import type { Passage } from "./passage.js";

/**
 * Never-OK defense in depth: the results of a 1Password tool (an item, a secret, or even a list of
 * vault or item names) are never indexed. The reader drops them; the ingest refuses any passage that
 * still carries one. Fail closed: any tool whose identity is 1Password counts, not only the known
 * read tools, whether it is called directly or named inside a codemode script, a shell command or
 * a delegated call's arguments.
 */
/** A tool name whose identity is 1Password: the catalog slug, the onepassword prefix, and the app forms. */
const ONEPASSWORD_TOOL_NAME = /1password|onepassword|(?:^|_)(?:1pas|onep)(?:_|$)/i;
/** A 1Password tool identity inside text: a tool-name token such as onepassword_get_item or app_gallery_1pas_list_items. */
const ONEPASSWORD_TOOL_IN_TEXT = /(?:^|[^A-Za-z0-9]|_)(?:1password|onepassword|1pas|onep)_[A-Za-z0-9_]+/i;
/** The 1Password command-line tool through a shell, and its secret references. */
const ONEPASSWORD_CLI = /(?:^|[\s;&|(`$"'])op\s+(?:items?|vaults?|read|inject|run|documents?|signin|whoami)\b|\bop:\/\//i;

/** Names of the secret-tool rules the passage trips (never a value). */
export function secretToolMatches(passage: Pick<Passage, "tool" | "text">): string[] {
  const names: string[] = [];
  if (typeof passage.tool === "string" && ONEPASSWORD_TOOL_NAME.test(passage.tool)) names.push("onepassword_tool");
  if (typeof passage.text === "string" && ONEPASSWORD_TOOL_IN_TEXT.test(passage.text)) names.push("onepassword_tool_in_text");
  if (typeof passage.text === "string" && ONEPASSWORD_CLI.test(passage.text)) names.push("onepassword_cli");
  return names;
}
