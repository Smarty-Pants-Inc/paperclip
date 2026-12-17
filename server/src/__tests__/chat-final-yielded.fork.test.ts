import { describe, expect, it } from "vitest";
import { resolveHeartbeatRunResponse } from "../services/heartbeat-run-summary.js";
import { chatProseBesideCardEnabled } from "../services/chat-prose-beside-card.js";

// A person's chat turn ends "yielded" with its final prose while the turn is not finished, or while its own card is pending. The resolver is the one rule both the live path and
// recovery use: the person reads that prose as the reply (the card stays the action). A TASK keeps the upstream rule (its yielded prose stays in activity).
const yielded = { summary: "Waiting for the next message." };
const resultJson = { nativeResult: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", ...yielded } };
const finalAgentMessage = { text: "I checked both projects. The billing one owns this; the card asks you to confirm the move.", sourceEventId: "chat-final-1", channel: "final" as const };

describe("the final prose of a person's chat turn that ends yielded", () => {
  it.each([
    { name: "turn not finished, no card", flags: { conversationTurnFinished: false, interactionOwnsResponse: false } },
    { name: "own card pending, turn finished", flags: { conversationTurnFinished: true, interactionOwnsResponse: true } },
    { name: "own card pending, turn not finished", flags: { conversationTurnFinished: false, interactionOwnsResponse: true } },
  ])("posts it as the reply: $name", ({ flags }) => {
    const resolved = resolveHeartbeatRunResponse({ ...flags, nativeConversationFinalResponse: true, chatProseBesideCard: true, resultJson, finalAgentMessage });
    expect(resolved.text).toBe(finalAgentMessage.text);
    expect(resolved.decision.commentAction).toBe("create");
  });

  it("a card-only answer with no prose posts nothing (the card presents it)", () => {
    const resolved = resolveHeartbeatRunResponse({ conversationTurnFinished: false, interactionOwnsResponse: true, nativeConversationFinalResponse: true, chatProseBesideCard: true, resultJson,
      finalAgentMessage: undefined });
    expect(resolved.text).toBeNull();
  });

  it("without the chat flag the resolver keeps its upstream rule for a conversation response", () => {
    const resolved = resolveHeartbeatRunResponse({ conversationTurnFinished: true, interactionOwnsResponse: true, nativeConversationFinalResponse: true, resultJson, finalAgentMessage });
    expect(resolved.text).toBeNull();
  });

  it("a task (not a conversation) that yields keeps its prose out of the thread", () => {
    const resolved = resolveHeartbeatRunResponse({ conversationTurnFinished: false, interactionOwnsResponse: false, resultJson, finalAgentMessage });
    expect(resolved.text).toBeNull();
  });
});

describe("the deployment setting for chat prose beside a card", () => {
  it("is off unless PAPERCLIP_CHAT_PROSE_BESIDE_CARD says on", () => {
    expect(chatProseBesideCardEnabled({})).toBe(false);
    expect(chatProseBesideCardEnabled({ PAPERCLIP_CHAT_PROSE_BESIDE_CARD: "" })).toBe(false);
    expect(chatProseBesideCardEnabled({ PAPERCLIP_CHAT_PROSE_BESIDE_CARD: "0" })).toBe(false);
    for (const on of ["1", "true", "TRUE", " on "]) expect(chatProseBesideCardEnabled({ PAPERCLIP_CHAT_PROSE_BESIDE_CARD: on })).toBe(true);
  });
});
