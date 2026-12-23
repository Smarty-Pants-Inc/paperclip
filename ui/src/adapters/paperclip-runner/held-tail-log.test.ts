import { describe, expect, it } from "vitest";
import { paperclipRunnerUIAdapter } from "./index";
import { buildTranscript } from "../transcript";

// The server holds a possible credential's start until it is safe to show, and settles it on the item's or turn's end,
// or when the item's next provider message starts (outputTails). The log transcript shows a settled tail at the end of
// its own provider message, where that message stands, and changes no other row: one streamed item can carry several
// provider messages.
describe("paperclip runner log transcript: settled output tails", () => {
  const line = (eventType: string, payload: Record<string, unknown>, itemId?: string) => JSON.stringify({
    type: "paperclip.prp.event",
    event: { runId: "run-1", turnId: "turn-1", eventType, ...(itemId ? { itemId } : {}), payload },
  });
  const message = (providerItemId: string | undefined, text: string) => line("item.delta", {
    kind: "agentMessage", channel: "progress", text,
    ...(providerItemId ? { update: { kind: "agentMessage", channel: "progress", providerItemId, text, delta: text } } : {}),
  }, "message-1");
  const tool = line("item.started", { kind: "commandExecution",
    item: { id: "exec-1", type: "commandExecution", command: "check_status", status: "inProgress" } }, "exec-1");
  const tail = (providerItemId: string | undefined, text: string) => ({ itemId: "message-1",
    payload: { itemId: "message-1", kind: "agentMessage", channel: "progress", text, ...(providerItemId ? { providerItemId } : {}) } });
  const cancelled = (tails: unknown[]) => line("turn.cancelled", { status: "cancelled", outputTails: tails });
  const rows = (log: string[]) => buildTranscript(
    log.map(chunk => ({ ts: "2026-12-16T07:00:00.000Z", stream: "stdout" as const, chunk: `${chunk}\n` })), paperclipRunnerUIAdapter)
    .flatMap(entry => entry.kind === "assistant" ? (entry.text ? [`assistant: ${entry.text}`] : []) : entry.kind === "tool_call" ? ["tool_call"] : []);

  it.each([
    ["part of a message", "Checked ", "check_status."],
    ["a message held whole", "", "Checked check_status."],
  ])("completes %s with its settled tail in place when the turn is cancelled", (_case, shown, held) => {
    expect(rows([message(undefined, shown), tool, cancelled([tail(undefined, held)])]))
      .toEqual(["assistant: Checked check_status.", "tool_call"]);
  });

  // A provider message with no text (a message boundary) before a tool call takes no row from the next message.
  it("keeps the next message after the tool call when an empty message came before it", () => {
    expect(rows([
      message("msg_a", ""), tool, message("msg_b", "Done."),
      line("item.completed", { kind: "agentMessage", channel: "progress", text: "Done." }, "message-1"),
    ])).toEqual(["tool_call", "assistant: Done."]);
  });

  // A message held whole, a tool call, then the next message, whose start settles the first one's tail; the item then
  // completes with the next message's text. The completion replaces only that message's rows.
  it("keeps a message held whole before the tool call when the item completes with the next message", () => {
    const next = line("item.delta", { kind: "agentMessage", channel: "progress", text: "Done.",
      update: { kind: "agentMessage", channel: "progress", providerItemId: "msg_b", text: "Done.", delta: "Done." },
      outputTails: [tail("msg_a", "check_status.")] }, "message-1");
    expect(rows([
      message("msg_a", ""), tool, next,
      line("item.completed", { kind: "agentMessage", channel: "progress", text: "Done." }, "message-1"),
    ])).toEqual(["assistant: check_status.", "tool_call", "assistant: Done."]);
  });

  // A later message's tail joins that message, after the tool call; the earlier message is unchanged.
  it("adds a later message's tail to that message only", () => {
    expect(rows([message("msg_a", "Done."), tool, message("msg_b", "Checked "), cancelled([tail("msg_b", "check_status.")])]))
      .toEqual(["assistant: Done.", "tool_call", "assistant: Checked check_status."]);
  });
});
