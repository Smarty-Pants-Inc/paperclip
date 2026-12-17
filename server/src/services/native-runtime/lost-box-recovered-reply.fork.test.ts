import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { extractRecoveredPiReply } from "./lost-box-recovered-reply.js";

// Real Pi session files are JSONL text; these are written as the file format documents (a version-3 header, then entries linked by id/parentId). No mocks: the function reads bytes.
const SESSION = "provider-thread-1";
const header = { type: "session", version: 3, id: SESSION, timestamp: "2024-12-03T14:00:00.000Z", cwd: "/work" };
const user = (id: string, parentId: string | null, text = "Run `sleep 20`, then reply TAG.") => ({ type: "message", id, parentId, timestamp: "2024-12-03T14:00:01.000Z", message: { role: "user", content: text, timestamp: 1 } });
const assistant = (id: string, parentId: string | null, content: unknown[], stopReason = "stop") => ({ type: "message", id, parentId, timestamp: "2024-12-03T14:00:02.000Z", message: { role: "assistant", content, stopReason, timestamp: 2 } });
const toolResult = (id: string, parentId: string | null) => ({ type: "message", id, parentId, timestamp: "2024-12-03T14:00:03.000Z", message: { role: "toolResult", toolCallId: "c1", toolName: "bash", content: [{ type: "text", text: "ok" }], isError: false, timestamp: 3 } });
const file = (...entries: unknown[]) => Buffer.from(`${[header, ...entries].map(entry => JSON.stringify(entry)).join("\n")}\n`);
const text = (value: string) => ({ type: "text", text: value });

describe("the final reply of a cut Pi turn, read from the kept session file", () => {
  it("is the last assistant message that ended normally with one text block, after a request", () => {
    const bytes = file(user("u1", null), assistant("a1", "u1", [{ type: "toolCall", id: "c1", name: "bash", arguments: {} }], "toolUse"), toolResult("t1", "a1"),
      assistant("a2", "t1", [{ type: "thinking", thinking: "…" }, text("TAG-B")]));
    expect(extractRecoveredPiReply(bytes, SESSION)).toMatchObject({ ok: true, text: "TAG-B", entryId: "a2", userEntryId: "u1" });
  });
  it("skips entries that are not conversation context after the reply (usage, labels, model changes)", () => {
    const bytes = file(user("u1", null), assistant("a1", "u1", [text("DONE")]), { type: "usage", id: "x1", parentId: "a1", kind: "cache_warm" },
      { type: "label", id: "x2", parentId: "a1", targetId: "a1", label: "mark" });
    expect(extractRecoveredPiReply(bytes, SESSION)).toMatchObject({ ok: true, text: "DONE", entryId: "a1" });
  });
  it("hashes the reply it returns", () => {
    expect(extractRecoveredPiReply(file(user("u1", null), assistant("a1", "u1", [text("DONE")])), SESSION)).toMatchObject({ ok: true, sha256: createHash("sha256").update("DONE").digest("hex") });
  });
  it.each([
    ["a torn last line", () => Buffer.concat([file(user("u1", null), assistant("a1", "u1", [text("DONE")])), Buffer.from('{"type":"message","id":"a2","pare')]), "pi_session_tail_torn"],
    ["another session's header", () => file(user("u1", null), assistant("a1", "u1", [text("DONE")])), "pi_session_not_the_owners", "someone-else"],
    ["no assistant reply at all (the request is last)", () => file(user("u1", null)), "pi_session_last_message_is_not_an_assistant_reply"],
    ["a tool result as the last message", () => file(user("u1", null), assistant("a1", "u1", [{ type: "toolCall", id: "c1", name: "bash", arguments: {} }], "toolUse"), toolResult("t1", "a1")), "pi_session_last_message_is_not_an_assistant_reply"],
    ["a reply that did not end normally", () => file(user("u1", null), assistant("a1", "u1", [text("partial")], "length")), "pi_session_last_reply_did_not_end_normally"],
    ["a reply that carries a tool call", () => file(user("u1", null), assistant("a1", "u1", [text("running"), { type: "toolCall", id: "c1", name: "bash", arguments: {} }])), "pi_session_reply_has_a_tool_call"],
    ["two text blocks", () => file(user("u1", null), assistant("a1", "u1", [text("one"), text("two")])), "pi_session_reply_is_not_one_text_block"],
    ["an empty text block", () => file(user("u1", null), assistant("a1", "u1", [text("  ")])), "pi_session_reply_is_not_one_text_block"],
    ["a reply whose request is missing", () => file(assistant("a1", null, [text("DONE")])), "pi_session_reply_has_no_request"],
    ["a path that does not link up", () => file(user("u1", null), assistant("a1", "missing", [text("DONE")])), "pi_session_path_broken"],
    ["a repeated entry id", () => file(user("u1", null), assistant("a1", "u1", [text("DONE")]), assistant("a1", "u1", [text("again")])), "pi_session_entry_invalid"],
    ["an unreadable entry", () => Buffer.from(`${JSON.stringify(header)}\nnot json\n`), "pi_session_entry_unreadable"],
    ["a version-2 header", () => Buffer.from(`${JSON.stringify({ ...header, version: 2 })}\n`), "pi_session_not_the_owners"],
    ["a compaction as the last context entry", () => file(user("u1", null), assistant("a1", "u1", [text("DONE")]), { type: "compaction", id: "c1", parentId: "a1", summary: "s", firstKeptEntryId: "a1" }), "pi_session_last_entry_is_not_a_message"],
  ] as Array<[string, () => Buffer, string, string?]>)("refuses %s", (_name, make, reason, session = SESSION) => {
    expect(extractRecoveredPiReply(make(), session)).toEqual({ ok: false, reason });
  });
  it("refuses an empty expected session id", () => {
    expect(extractRecoveredPiReply(file(user("u1", null), assistant("a1", "u1", [text("DONE")])), "")).toEqual({ ok: false, reason: "pi_session_not_the_owners" });
  });
});
