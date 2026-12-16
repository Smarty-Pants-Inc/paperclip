import { describe, expect, it } from "vitest";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { nativeRunEventsToTranscript } from "./native-run-events";
import { transcriptToTaskChatItems } from "../task-chat/transcript-adapter";

// The server holds a message's last word while it could still grow into a secret, and settles it later as an output
// tail of its own provider message: on the next message's first delta, or at the item's end. The transcript shows it
// at the end of its own message, never in a later row.
const RUN_ID = "10000000-0000-4000-8000-000000000001";
const ITEM = "assistant-turn-1";

function event(seq: number, eventType: string, payload: Record<string, unknown>, itemId?: string): HeartbeatRunEvent {
  return {
    id: seq,
    companyId: "10000000-0000-4000-8000-000000000002",
    runId: RUN_ID,
    agentId: "10000000-0000-4000-8000-000000000003",
    seq,
    eventType,
    stream: "system",
    level: "info",
    color: null,
    message: null,
    payload: {
      prpEvent: {
        schema: "paperclip.prp.event.v1",
        sourceEventId: `event-${seq}`,
        sourceSeq: seq,
        sourceInstanceId: "runner-1",
        sourceKind: "runner",
        runId: RUN_ID,
        normalizedSessionId: "session-1",
        turnId: "turn-1",
        ...(itemId ? { itemId } : {}),
        eventType,
        schemaVersion: 1,
        priority: 1,
        emittedAt: `2026-08-25T18:00:${String(seq).padStart(2, "0")}.000Z`,
        payload,
      },
    },
    createdAt: new Date("2026-08-25T18:00:00.000Z"),
  };
}

// The tail as the server writes it: its message's identity as the deltas carried it, the channel on the update included.
const tail = (messageId: string, text: string) => ({ itemId: ITEM, payload: { itemId: ITEM, kind: "agentMessage", channel: "unknown",
  providerItemId: messageId, update: { kind: "agentMessage", channel: "progress", providerItemId: messageId }, text } });
const delta = (seq: number, messageId: string, text: string, tails: unknown[] = []) =>
  event(seq, "item.delta", {
    kind: "agentMessage",
    channel: "unknown",
    text,
    update: { kind: "agentMessage", channel: "progress", providerItemId: messageId, text, delta: text },
    ...(tails.length ? { outputTails: tails } : {}),
  }, ITEM);
const toolStarted = (seq: number) =>
  event(seq, "tool.execution.started", {
    schema: "paperclip.tool.execution.v1",
    executionId: `exec-${seq}`,
    transport: "process",
    operation: "execute",
    name: "rg status",
    status: "running",
    output: null,
    outputBytes: 0,
    outputTruncated: false,
    outputDigest: null,
  });
const messages = (events: HeartbeatRunEvent[]) =>
  transcriptToTaskChatItems(nativeRunEventsToTranscript(events), { runId: RUN_ID, agentName: "Engineer", running: true })
    .flatMap((item) => (item.kind === "message" ? [item.text] : []));

describe("a held word settled after its message", () => {
  it("shows it at the end of its own message when a tool call separates the messages", () => {
    expect(messages([
      delta(1, "msg_a", "Checked "),
      toolStarted(2),
      delta(3, "msg_b", "Moving on.", [tail("msg_a", "check_status.")]),
    ])).toEqual(["Checked check_status.", "Moving on."]);
  });

  it("shows it at the end of its own message when the next message follows at once", () => {
    expect(messages([
      delta(1, "msg_a", "Checked "),
      delta(2, "msg_b", "Moving on.", [tail("msg_a", "check_status.")]),
    ])).toEqual(["Checked check_status.\n\nMoving on."]);
  });

  // A message whose text was all held so far has no row yet: its tail goes where the message began, before the tool call
  // that followed it.
  it("shows a fully held message before the tool call that followed it", () => {
    const rows = nativeRunEventsToTranscript([
      delta(1, "msg_a", ""),
      toolStarted(2),
      delta(3, "msg_b", "Moving on.", [tail("msg_a", "check_status.")]),
    ]).flatMap((entry) => entry.kind === "assistant" ? [`assistant: ${entry.text}`] : entry.kind.startsWith("tool") ? [entry.kind] : []);
    expect(rows).toEqual(["assistant: check_status.", "tool_call", "assistant: Moving on."]);
  });

  // A message held whole between two messages of its item keeps its own paragraph when its text is placed.
  it.each([
    ["Done.", "check_status."],
    // A number split across two messages stays two numbers.
    ["Build 12", "345"],
  ])("keeps a paragraph break before a fully held message that followed %j", (first, held) => {
    expect(messages([
      delta(1, "msg_a", first),
      delta(2, "msg_b", ""),
      toolStarted(3),
      delta(4, "msg_c", "Moving on.", [tail("msg_b", held)]),
    ])).toEqual([`${first}\n\n${held}`, "Moving on."]);
  });

  // The item's completion carries its full text, and the held word settles as its tail. The transcript shows the word
  // in its own message before the tool call, live (before the completion) and on replay (after it), also when the
  // message was held whole and when the driver names no provider message (item-only deltas).
  const completed = (seq: number, text: string, tails: unknown[]) =>
    event(seq, "item.completed", { kind: "agentMessage", channel: "progress", text, outputTails: tails }, ITEM);
  const itemOnlyDelta = (seq: number, text: string) =>
    event(seq, "item.delta", { kind: "agentMessage", channel: "progress", text, update: { kind: "agentMessage", channel: "progress", delta: text } }, ITEM);
  const itemOnlyTail = (text: string) => ({ itemId: ITEM, payload: { itemId: ITEM, kind: "agentMessage", channel: "progress", text } });
  const rows = (events: HeartbeatRunEvent[]) => nativeRunEventsToTranscript(events)
    .flatMap((entry) => entry.kind === "assistant" ? [`assistant: ${entry.text}`] : entry.kind.startsWith("tool") ? [entry.kind] : []);
  it.each([
    ["a provider message", (seq: number, text: string) => delta(seq, "msg_a", text), (text: string) => tail("msg_a", text), "Checked "],
    ["a provider message held whole", (seq: number, text: string) => delta(seq, "msg_a", text), (text: string) => tail("msg_a", text), ""],
    ["an item with no provider message", itemOnlyDelta, itemOnlyTail, "Checked "],
    ["an item with no provider message, held whole", itemOnlyDelta, itemOnlyTail, ""],
  ] as const)("keeps a word settled with the completion before the tool call, for %s", (_case, deltaOf, tailOf, shown) => {
    const held = shown ? "check_status." : "Checked check_status.";
    const live = [deltaOf(1, shown), toolStarted(2)];
    const replay = [...live, completed(3, "Checked check_status.", [tailOf(held)])];
    expect(rows(live)).toEqual([...(shown ? [`assistant: ${shown}`] : []), "tool_call"]);
    expect(rows(replay)).toEqual([...(shown ? [`assistant: ${shown}`] : []), `assistant: ${held}`, "tool_call"]);
  });

  // A transport failure ends the session before the turn: the session's end settles the message's held end, and the
  // conversation view keeps it (it shows nothing else of that event).
  it("ends a message with the tail its session's failure settled", () => {
    const rows = nativeRunEventsToTranscript([
      delta(1, "msg_a", "Checked "),
      event(2, "session.failed", { error: { message: "transport closed" }, outputTails: [tail("msg_a", "check_status.")] }),
      event(3, "turn.failed", { error: { message: "transport closed" } }),
    ]).flatMap(entry => entry.kind === "assistant" ? [entry.text] : []);
    expect(rows.join("")).toBe("Checked check_status.");
  });
});

