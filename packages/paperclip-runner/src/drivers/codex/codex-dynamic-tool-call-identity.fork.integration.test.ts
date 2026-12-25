import {
  FakeCodexTransport,
  WORKSPACE,
  collectUntilTerminal,
  describe,
  expect,
  it,
  makeDriver,
  vi,
} from "./codex-app-server-driver.test-support.js";

// The server places a card the model asked for by the tool call that made it: it keeps the call id that the Runner hands the tool
// authority, and finds the call's item event in the run by that id. This pins the Runner's half: the item.started event of a control-plane
// tool call names the very call id that the handler (the tool authority) receives. The real driver and request routing; only the
// app-server process is the fixture's transport.
describe("a control-plane tool call's item event and the call the tool authority receives", () => {
  it("name the same call id", async () => {
    const transport = new FakeCodexTransport();
    const received: string[] = [];
    const handler = vi.fn(async (call: { callId: string }) => { received.push(call.callId); return { interaction: { id: "card-1" } }; });
    const session = await makeDriver([transport], {
      dynamicTools: [{ name: "request_human_input", description: "Ask the person.", inputSchema: { type: "object" } }],
      dynamicToolHandler: handler,
    }).openSession({ runId: "run-card-call", normalizedSessionId: "normalized-card-call", workingDirectory: WORKSPACE });
    try {
      await session.startTurn({ message: { role: "user", text: "Ask me about the garden color." } });
      const callId = "pi-7991744d4895407c83af2b4aec47fee7dc4901717ae5df52cb3605c1b83f76f3";
      expect(await transport.invoke({ id: "rpc-card", method: "item/tool/call", params: {
        threadId: "thread-1", turnId: "turn-1", callId, tool: "request_human_input",
        arguments: { idempotencyKey: "garden-color", interactionKind: "questions", title: "Garden color" },
      } })).toMatchObject({ success: true });
      transport.push("turn/completed", { threadId: "thread-1", turn: { id: "turn-1", status: "completed", items: [] } });
      const events = await collectUntilTerminal(session.events());
      const started = events.filter(event => event.eventType === "item.started"
        && (event.payload as { kind?: unknown }).kind === "dynamicToolCall");
      expect(received).toEqual([callId]);
      expect(started.map(event => event.itemId)).toEqual([callId]);
    } finally { await session.close({ reason: "fixture complete" }); }
  });
});
