import { expect, it } from "vitest";
import { startRunnerToolBridge } from "./runner-tool-bridge.js";

it("the block tool warns about the Inbox even in a compact tools/list", async () => {
  for (const compactToolSchemas of [false, true]) {
    const bridge = await startRunnerToolBridge({
      compactToolSchemas,
      async handler() { throw new Error("Listing tools must not invoke them"); },
    });
    try {
      const response = await fetch(bridge.url, {
        method: "POST",
        headers: { Authorization: `Bearer ${bridge.secret}`, "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
      });
      expect(response.status).toBe(200);
      const { result } = await response.json() as { result: { tools: { name: string; description: string; inputSchema: unknown }[] } };
      const block = result.tools.find(tool => tool.name === "paperclip_block");
      expect(block?.description).toContain("a person gets an Inbox card");
      if (!compactToolSchemas) {
        expect(block?.description).toContain("current_track");
        expect(block?.description).toContain("set_task_monitor");
        expect(block?.inputSchema).toHaveProperty("properties.blocker.properties.owner.properties.kind.description",
          expect.stringContaining("a person's Inbox"));
      }
    } finally {
      await bridge.close();
    }
  }
});
