import { expect, it } from "vitest";
import { CAPABILITY_SEMANTIC_TOOL_CATALOG } from "../semantic-tools/catalog.js";
import { startRunnerToolBridge } from "./runner-tool-bridge.js";

it("the question tool tells an agent to answer the person before it raises a card", async () => {
  const tool = CAPABILITY_SEMANTIC_TOOL_CATALOG.find(entry => entry.operationId === "request_human_input")!;
  const bridge = await startRunnerToolBridge({
    preserveToolNames: true,
    tools: [{ name: tool.operationId, description: tool.description, inputSchema: tool.inputSchema as Record<string, unknown> }],
    async handler() { throw new Error("Listing tools must not invoke them"); },
  });
  try {
    const response = await fetch(bridge.url, {
      method: "POST",
      headers: { Authorization: `Bearer ${bridge.secret}`, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
    });
    expect(response.status).toBe(200);
    const { result } = await response.json() as { result: { tools: { name: string; description: string }[] } };
    const listed = result.tools.find(entry => entry.name === "request_human_input")!.description;
    expect(listed.split("If a person has just written, answer them in the chat first, then raise the card.")).toHaveLength(2);
  } finally {
    await bridge.close();
  }
});
