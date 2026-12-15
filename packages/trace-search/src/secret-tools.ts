import { createHash } from "node:crypto";
import type { Passage } from "./passage.js";

/**
 * Never-OK defense in depth: the results of a 1Password tool (an item, a secret, or even a list of
 * vault or item names) are never indexed. The reader drops a matching tool call and its paired
 * result in every role; the ingest refuses any passage that still carries one.
 *
 * SECRET_TOOL_TERMS mirrors the upstream trace reader's list verbatim, matched as it matches them:
 * case-insensitive substrings of a passage's tool name, and of a tool call's text (its name and
 * arguments). SECRET_TOOLS_SHA256 is the sha256 of the terms joined by newlines, the digest the
 * reader publishes; the module refuses to load if the list changes without it. The ingest adds,
 * failing closed, the agent-facing app form of a 1Password tool name, a 1Password tool named
 * anywhere in a passage's text, and the 1Password command-line tool.
 */
export const SECRET_TOOL_TERMS = ["1password", "get_item", "get_secret", "get_vault", "list_items", "list_secrets", "list_vaults",
  "one_password", "onepassword", "op://", "read_secret", "resolve_secret", "reveal"] as const;
export const SECRET_TOOLS_SHA256 = "6924cb455282ff425296951e1172d4481d9d072f8a0b32d9d8272ac888ea21b1";
if (createHash("sha256").update(SECRET_TOOL_TERMS.join("\n")).digest("hex") !== SECRET_TOOLS_SHA256) {
  throw new Error("trace_search_secret_tools_changed: update SECRET_TOOLS_SHA256 with the list");
}

/** The agent-facing app form of a 1Password tool name (app_gallery_1pas_..., app_gallery_onep_...). */
const ONEPASSWORD_APP_TOOL = /(?:^|_)(?:1pas|onep)(?:_|$)/i;
/** A 1Password tool identity inside text: a tool-name token such as onepassword_get_item or app_gallery_1pas_list_items. */
const ONEPASSWORD_TOOL_IN_TEXT = /(?:^|[^A-Za-z0-9]|_)(?:1password|onepassword|1pas|onep)_[A-Za-z0-9_]+/i;
/** The 1Password command-line tool through a shell, and its secret references. */
const ONEPASSWORD_CLI = /(?:^|[\s;&|(`$"'])op\s+(?:items?|vaults?|read|inject|run|documents?|signin|whoami)\b|\bop:\/\//i;

const hasTerm = (value: string) => {
  const lower = value.toLowerCase();
  return SECRET_TOOL_TERMS.some(term => lower.includes(term));
};

/** Names of the secret-tool rules the passage trips (never a value). */
export function secretToolMatches(passage: Pick<Passage, "tool" | "text" | "role">): string[] {
  const names: string[] = [];
  const tool = typeof passage.tool === "string" ? passage.tool : "";
  const text = typeof passage.text === "string" ? passage.text : "";
  if (tool && hasTerm(tool)) names.push("secret_tool_name");
  if (passage.role === "tool_call" && hasTerm(text)) names.push("secret_tool_call");
  if (tool && ONEPASSWORD_APP_TOOL.test(tool)) names.push("onepassword_app_tool");
  if (ONEPASSWORD_TOOL_IN_TEXT.test(text)) names.push("onepassword_tool_in_text");
  if (ONEPASSWORD_CLI.test(text)) names.push("onepassword_cli");
  return names;
}
