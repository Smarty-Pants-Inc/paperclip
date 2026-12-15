import { createHash } from "node:crypto";
import type { Passage } from "./passage.js";

/**
 * Never-OK defense in depth: the results of a 1Password tool (an item, a secret, or even a list of
 * vault or item names) are never indexed. The reader drops a matching tool call and its paired
 * result in every role; the ingest refuses any passage that still carries one.
 *
 * SECRET_TOOL_TERMS and SECRET_TOOL_RE mirror the upstream trace reader's verbatim, matched as it
 * matches them: a term as a case-insensitive substring, or the pattern, in a passage's tool name
 * and in a tool call's text (its name and arguments). SECRET_TOOLS_SHA256 is the sha256 of the
 * terms and then the pattern, joined by newlines: the digest the reader publishes; the module
 * refuses to load if either changes without it. Every reader passage also carries
 * "secret_tool": false; a passage without exactly that is refused. The ingest adds, failing
 * closed, a 1Password tool named anywhere in a passage's text, and the reader's pattern and op://
 * references over all of a passage's text in every role.
 */
export const SECRET_TOOL_TERMS = ["1password", "get_item", "get_secret", "get_vault", "list_items", "list_secrets", "list_vaults",
  "one_password", "onepassword", "op://", "read_secret", "resolve_secret", "reveal"] as const;
/** The reader's pattern: the app form of a 1Password tool name (1pas_, onep_) and the op command-line tool. */
const SECRET_TOOL_RE_SOURCE = String.raw`(?i:(?:^|[^a-z0-9])(?:1pas|onep)(?:_|$)|(?<![A-Za-z0-9_.-])op\s+(?:item|vault|read|inject|run|document|signin|signout|account|whoami|connect|user|group|service-account|events-api|plugin)\b)`;
const SECRET_TOOL_RE = new RegExp(SECRET_TOOL_RE_SOURCE);
export const SECRET_TOOLS_SHA256 = "b78a20a8c6d697d70d2411d53c60f21378e6b2c90c34792b6c8986922d9a6e33";
if (createHash("sha256").update([...SECRET_TOOL_TERMS, SECRET_TOOL_RE_SOURCE].join("\n")).digest("hex") !== SECRET_TOOLS_SHA256) {
  throw new Error("trace_search_secret_tools_changed: update SECRET_TOOLS_SHA256 with the list");
}
/** A 1Password tool identity inside text: a tool-name token such as onepassword_get_item or app_gallery_1pas_list_items. */
const ONEPASSWORD_TOOL_IN_TEXT = /(?:^|[^A-Za-z0-9]|_)(?:1password|onepassword|1pas|onep)_[A-Za-z0-9_]+/i;

/** The reader's is_secret_tool: any term as a case-insensitive substring, or the pattern. */
const isSecretTool = (value: string) => {
  const lower = value.toLowerCase();
  return SECRET_TOOL_TERMS.some(term => lower.includes(term)) || SECRET_TOOL_RE.test(value);
};

/** Names of the secret-tool rules the passage trips (never a value). */
export function secretToolMatches(passage: Pick<Passage, "tool" | "text" | "role" | "secret_tool">): string[] {
  const names: string[] = [];
  const tool = typeof passage.tool === "string" ? passage.tool : "";
  const text = typeof passage.text === "string" ? passage.text : "";
  if (passage.secret_tool !== false) names.push("secret_tool_field");
  if (tool && isSecretTool(tool)) names.push("secret_tool_name");
  if (passage.role === "tool_call" && isSecretTool(text)) names.push("secret_tool_call");
  if (ONEPASSWORD_TOOL_IN_TEXT.test(text)) names.push("onepassword_tool_in_text");
  // The reader's complete pattern (1Password name parts and every op command it lists) and op:// references,
  // over ALL of the text in every role: a shell result that ran 'op user list' is refused too.
  if (SECRET_TOOL_RE.test(text) || text.toLowerCase().includes("op://")) names.push("secret_tool_text");
  return names;
}
