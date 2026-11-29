import { describe, expect, it } from "vitest";
import type { TaskChatActivityPhaseItem, TaskChatItem, TaskChatMessageItem, TaskChatThinkingItem, TaskChatToolItem, TaskChatTurnItem } from "./task-chat-model";
import { hasReplyContent, hasVisibleReplyText, replyPresentation } from "./reply-presentation";

const message = (text: string): TaskChatMessageItem => ({
  id: "reply", kind: "message", author: "agent", text,
});
const tool: TaskChatToolItem = { id: "tool", kind: "tool", name: "read_file", status: "completed" };
const thinking = (text: string): TaskChatThinkingItem => ({
  id: "reasoning", kind: "thinking", lines: [text], streaming: true,
});
const present = (input: Partial<Parameters<typeof replyPresentation>[0]> = {}) => replyPresentation({
  items: [], status: "running", startedAtMs: 1_000, finishedAtMs: 219_000, ...input,
});

// Keep: these lifecycle boundary cases are cheaper and more deterministic here
// than pausing a real provider before first token, cancelling, and replaying it.
// Integration must additionally exercise the gated seams; these are not a claim
// that the untouched chat renderer already uses the new decisions.
describe("reply presentation decisions", () => {
  it.each(["", " \t\n", "\u200b\u200d\ufeff", "\u2060\u200e"])(
    "does not treat invisible text %j as first content", (text) => {
      expect(hasVisibleReplyText(text)).toBe(false);
      expect(present({ items: [message(text), thinking(text)] })).toMatchObject({
        hasContent: false, showHeader: false, showFooter: false, showCopy: false,
      });
    },
  );
  it.each(["Hi", "  .  ", "你好", "👩‍💻"])("recognizes visible text %j", (text) => {
    expect(hasVisibleReplyText(text)).toBe(true);
    expect(present({ items: [message(text)] }).showHeader).toBe(true);
    expect(present({ items: [thinking(text)] }).showHeader).toBe(true);
  });
  it.each(["queued", "running", "stopping"])("has no header or footer before content during %s", (status) => {
    expect(present({ status, items: [thinking("")] })).toMatchObject({
      showHeader: false, footerLabel: null, showFooter: false, showRetry: false,
    });
  });
  it("opens with the first tool call even if its name and output are empty", () => {
    expect(present({ items: [{ ...tool, name: "", status: "pending" }] })).toMatchObject({
      hasContent: true, showHeader: true, showFooter: false, showCopy: false,
    });
  });
  it("checks nested activity and saved turns, not their status summaries", () => {
    const phase: TaskChatActivityPhaseItem = { id: "phase", kind: "activity_phase", items: [thinking("")], summary: "Thinking", active: true };
    expect(hasReplyContent([phase])).toBe(false);
    expect(hasReplyContent([{ ...phase, items: [tool] }])).toBe(true);
    expect(hasReplyContent([{ ...phase, interstitial: message("A progress update") }])).toBe(true);
    const turn: TaskChatTurnItem = { id: "saved", kind: "turn", settled: true, items: [],
      finalResponse: message("A saved reply"), summary: { toolCount: 0, added: 0, removed: 0 } };
    expect(hasReplyContent([turn])).toBe(true);
  });
  it.each(["saved", "steered", "continued", "response-wake", "recovered", "retried"])(
    "accepts the renderer's selected %s final even when replay items are empty", (origin) => {
      expect(present({ finalResponse: { ...message(`${origin} answer`), id: origin } })).toMatchObject({
        hasContent: true, showHeader: true, showCopy: true,
      });
    },
  );
  it("does not mutate, remove, or use human messages as agent first-content evidence", () => {
    const items: TaskChatItem[] = [
      { ...message("The person's new message"), author: "human" },
      { id: "error", kind: "marker", variant: "interrupted", label: "Useful diagnostic" },
      { id: "status", kind: "status", status: "working", label: "Working" },
    ];
    const before = structuredClone(items);
    expect(present({ items }).showHeader).toBe(false);
    expect(items).toEqual(before);
  });
  it.each([
    ["succeeded", false, "Worked for 3m 38s"],
    ["cancelled", true, "Stopped after 3m 38s"],
    ["failed", false, "Couldn't finish after 3m 38s"],
    ["timed_out", false, "Couldn't finish after 3m 38s"],
    ["interrupted", false, "Couldn't finish after 3m 38s"],
    ["cancelled", false, "Couldn't finish after 3m 38s"],
  ])("shows %s end state without requiring final text", (status, personStopped, footerLabel) => {
    for (const items of [[], [tool]]) {
      expect(present({ status, personStopped, items })).toMatchObject({
        showHeader: true, showFooter: true, footerLabel, showCopy: false,
      });
    }
  });
  it("keeps failed wording and existing retry authority without granting permission", () => {
    expect(present({ status: "failed", failureLabel: "Couldn't answer", retryAvailable: true })).toMatchObject({
      footerLabel: "Couldn't answer", showRetry: true,
    });
    expect(present({ status: "failed" }).showRetry).toBe(false);
    expect(present({ status: "cancelled", personStopped: true, retryAvailable: true }).showRetry).toBe(false);
    expect(present({ status: "running", retryAvailable: true }).showRetry).toBe(false);
  });
  it("keeps accepted waiting-on-person wording, not a Worked end state", () => {
    for (const status of ["running", "succeeded"]) {
      expect(present({ status, waitingForPersonLabel: "Waiting for your answer" })).toMatchObject({
        showHeader: true, footerLabel: "Waiting for your answer", showFooter: true, showRetry: false,
      });
    }
  });
  it("only offers Copy for visible selected response text", () => {
    expect(present({ status: "succeeded", finalResponse: message(" \u200b") }).showCopy).toBe(false);
    expect(present({ status: "succeeded", finalResponse: message("Answer") }).showCopy).toBe(true);
    expect(present({ status: "succeeded", items: [thinking("Reasoning only"), tool] }).showCopy).toBe(false);
  });
  it("formats long durations compactly and never starts a history mount-local clock", () => {
    expect(present({ status: "succeeded", startedAtMs: 0, finishedAtMs: 4_320_000 }).footerLabel).toBe("Worked for 1h 12m");
    expect(present({ status: "succeeded", finishedAtMs: null }).footerLabel).toBe("Worked");
    expect(present({ status: "failed", startedAtMs: Number.NaN }).footerLabel).toBe("Couldn't finish");
    expect(present({ status: "cancelled", personStopped: true, durationLabel: "12s" }).footerLabel).toBe("Stopped after 12s");
    expect(present({ status: "succeeded", startedAtMs: 2_000, finishedAtMs: 1_000 }).footerLabel).toBe("Worked for 0s");
  });
});
