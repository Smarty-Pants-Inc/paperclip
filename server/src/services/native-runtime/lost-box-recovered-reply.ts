import { createHash } from "node:crypto";

/**
 * The final reply a cut Pi turn had already written: read from the kept copy of the Pi session file, never guessed. The file is JSONL (a version-3 header, then entries linked by
 * id/parentId). The reply is the last message on the active path (from the file's last context entry up to the root) and it must be an assistant message that ended normally with
 * exactly one text block, after at least one user message. Anything else, a torn tail, another session's header, a branch that does not link up, a last message that is a tool
 * call or a tool result, two text blocks, no text, is refused with its reason, and the caller falls back to the ordinary recovery.
 */
export type RecoveredReply = { ok: true; text: string; entryId: string; userEntryId: string; sha256: string } | { ok: false; reason: string };

// Entries that are not part of the conversation's context (they carry no message and are not leaves of the active path).
const NON_CONTEXT_ENTRY_TYPES: ReadonlySet<string> = new Set(["usage", "label", "session_info", "custom", "model_change", "thinking_level_change", "context_edit"]);

type Entry = { type?: unknown; id?: unknown; parentId?: unknown; message?: { role?: unknown; stopReason?: unknown; content?: unknown } };

/** The active path of a kept Pi session file (root to leaf), parsed the way the reply is: or the reason it cannot be read. */
export function parsePiActivePath(bytes: Uint8Array, expectedProviderSessionId: string): { ok: true; path: Entry[] } | { ok: false; reason: string } {
  const refuse = (reason: string): { ok: false; reason: string } => ({ ok: false, reason });
  const text = Buffer.from(bytes).toString("utf8");
  if (!text.endsWith("\n")) return refuse("pi_session_tail_torn");
  const lines = text.slice(0, -1).split("\n");
  let header: { type?: unknown; version?: unknown; id?: unknown };
  try { header = JSON.parse(lines[0] ?? "") as typeof header; } catch { return refuse("pi_session_header_unreadable"); }
  if (header.type !== "session" || header.version !== 3 || typeof header.id !== "string" || !expectedProviderSessionId || header.id !== expectedProviderSessionId) return refuse("pi_session_not_the_owners");
  const byId = new Map<string, Entry>();
  const order: Entry[] = [];
  for (const line of lines.slice(1)) {
    let entry: Entry;
    try { entry = JSON.parse(line) as Entry; } catch { return refuse("pi_session_entry_unreadable"); }
    if (typeof entry.type !== "string" || typeof entry.id !== "string" || (entry.parentId !== null && typeof entry.parentId !== "string") || byId.has(entry.id)) return refuse("pi_session_entry_invalid");
    byId.set(entry.id, entry);
    order.push(entry);
  }
  const leaf = [...order].reverse().find(entry => !NON_CONTEXT_ENTRY_TYPES.has(String(entry.type)));
  if (!leaf) return refuse("pi_session_has_no_conversation");
  // The active path, leaf to root; every parent must exist and none repeats.
  const path: Entry[] = [];
  const seen = new Set<string>();
  for (let current: Entry | undefined = leaf; current;) {
    if (seen.has(String(current.id))) return refuse("pi_session_path_cycle");
    seen.add(String(current.id));
    path.unshift(current);
    if (current.parentId === null) break;
    current = byId.get(String(current.parentId));
    if (!current) return refuse("pi_session_path_broken");
  }
  return { ok: true, path };
}

/** The text of the user messages on a kept Pi session's active path, in order (a message's text blocks joined), or why it cannot be read. */
export function piSessionUserTexts(bytes: Uint8Array, expectedProviderSessionId: string): { ok: true; texts: string[] } | { ok: false; reason: string } {
  const parsed = parsePiActivePath(bytes, expectedProviderSessionId);
  if (!parsed.ok) return parsed;
  const texts: string[] = [];
  for (const entry of parsed.path) {
    if (entry.type !== "message" || entry.message?.role !== "user") continue;
    const content = entry.message.content;
    if (typeof content === "string") texts.push(content);
    else if (Array.isArray(content)) texts.push((content as Array<{ type?: unknown; text?: unknown }>).filter(block => block.type === "text" && typeof block.text === "string").map(block => block.text as string).join("\n"));
  }
  return { ok: true, texts };
}

export function extractRecoveredPiReply(bytes: Uint8Array, expectedProviderSessionId: string): RecoveredReply {
  const refuse = (reason: string): RecoveredReply => ({ ok: false, reason });
  const parsed = parsePiActivePath(bytes, expectedProviderSessionId);
  if (!parsed.ok) return parsed;
  const path = parsed.path;
  const messages = path.filter(entry => entry.type === "message");
  const last = messages[messages.length - 1];
  if (!last || path[path.length - 1] !== last) return refuse("pi_session_last_entry_is_not_a_message");
  const message = last.message ?? {};
  if (message.role !== "assistant") return refuse("pi_session_last_message_is_not_an_assistant_reply");
  if (message.stopReason !== "stop") return refuse("pi_session_last_reply_did_not_end_normally");
  if (!Array.isArray(message.content)) return refuse("pi_session_reply_content_unreadable");
  const blocks = message.content as Array<{ type?: unknown; text?: unknown }>;
  if (blocks.some(block => block.type !== "text" && block.type !== "thinking")) return refuse("pi_session_reply_has_a_tool_call");
  const texts = blocks.filter(block => block.type === "text");
  if (texts.length !== 1 || typeof texts[0]!.text !== "string" || !texts[0]!.text.trim()) return refuse("pi_session_reply_is_not_one_text_block");
  const user = [...messages].reverse().find(entry => entry.message?.role === "user");
  if (!user) return refuse("pi_session_reply_has_no_request");
  const reply = texts[0]!.text;
  return { ok: true, text: reply, entryId: String(last.id), userEntryId: String(user.id), sha256: createHash("sha256").update(reply).digest("hex") };
}
