import { afterEach, expect, it } from "vitest";
import { startRunnerToolBridge, type RunnerToolBridge } from "./runner-tool-bridge.js";

// Black-box through the bridge's HTTP JSON-RPC route, the one the Antigravity CLI reads: tools/list serves the
// compacted declaration, and tools/call validates against the full schema.
const bridges: RunnerToolBridge[] = [];
afterEach(async () => { await Promise.all(bridges.splice(0).map(bridge => bridge.close())); });

type RpcResult = { result: { tools?: Array<{ name: string; inputSchema: Record<string, unknown> }>; isError?: boolean } };

async function rpc(bridge: RunnerToolBridge, body: Record<string, unknown>): Promise<RpcResult> {
  const response = await fetch(bridge.url, {
    method: "POST",
    headers: { Authorization: `Bearer ${bridge.secret}`, "Content-Type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", ...body }),
  });
  return await response.json() as RpcResult;
}

it("keeps a required list on array items whose object type comes only from an empty properties map", async () => {
  // An array of free-form records that must each carry an id: the items state no type, an empty properties map,
  // string values for any key, and a required id.
  const rowSchema = { properties: {}, additionalProperties: { type: "string" }, required: ["id"] };
  const calls: unknown[] = [];
  const bridge = await startRunnerToolBridge({
    preserveToolNames: true,
    schemaPatternDialect: "re2",
    compactToolSchemas: true,
    tools: [{
      name: "save_rows",
      inputSchema: { type: "object", properties: { rows: { type: "array", items: rowSchema } }, required: ["rows"] },
    }],
    handler: async call => { calls.push(call.arguments); return { ok: true }; },
  });
  bridges.push(bridge);

  const listed = (await rpc(bridge, { id: 1, method: "tools/list" })).result.tools!;
  const served = listed.find(tool => tool.name === "save_rows")!.inputSchema as {
    required?: string[];
    properties: { rows: { type: string; items: { type?: string; required?: string[] } } };
  };
  expect(served.required).toEqual(["rows"]);
  expect(served.properties.rows.type).toBe("array");
  expect(served.properties.rows.items.type).toBe("object");
  // The client is told what the bridge enforces below.
  expect(served.properties.rows.items.required).toEqual(["id"]);

  const missingId = await rpc(bridge, { id: 2, method: "tools/call", params: { name: "save_rows", arguments: { rows: [{ name: "a" }] } } });
  expect(missingId.result.isError).toBe(true);
  const withId = await rpc(bridge, { id: 3, method: "tools/call", params: { name: "save_rows", arguments: { rows: [{ id: "1", name: "a" }] } } });
  expect(withId.result.isError).not.toBe(true);
  expect(calls).toEqual([{ rows: [{ id: "1", name: "a" }] }]);
});
