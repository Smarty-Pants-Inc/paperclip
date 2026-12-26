// Fork: a kept sandbox that can't be stopped is not deleted here when its lease carries a saved conversation. The server decides.
// The plug-in's worker with Daytona's own client, against a stand-in for Daytona's service.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { afterEach, expect, it, vi } from "vitest";
import { createRequest, isJsonRpcResponse, parseMessage, serializeMessage, startWorkerRpcHost, type JsonRpcResponse } from "@paperclipai/plugin-sdk";
import plugin, { __resetDaytonaSandboxHandleCacheForTest } from "./plugin.js";

afterEach(() => { __resetDaytonaSandboxHandleCacheForTest(); vi.restoreAllMocks(); });

/** Daytona knows the sandbox and can't stop it. */
async function daytona() {
  const asked: string[] = [];
  let state = "started", url = "";
  const service = createServer((request, response) => {
    const path = new URL(request.url!, "http://service").pathname, stops = path === "/sandbox/sandbox/stop";
    asked.push(`${request.method} ${path}`);
    if (request.method === "DELETE") state = "destroyed";
    response.writeHead(stops ? 502 : path === "/sandbox/sandbox" ? 200 : 404, { "content-type": "application/json" });
    response.end(JSON.stringify(stops ? { message: "the stop failed" } : { id: "sandbox", name: "sandbox", organizationId: "organization", state, toolboxProxyUrl: url,
      labels: {}, autoStopInterval: 15 }));
  });
  await new Promise<void>(resolve => service.listen(0, "127.0.0.1", resolve));
  url = `http://127.0.0.1:${(service.address() as AddressInfo).port}`;
  return { asked, url, close: async () => { service.closeAllConnections(); await new Promise(resolve => service.close(resolve)); } };
}

/** The server gives the lease back, as it does over the worker's own messages. */
async function release(apiUrl: string, leaseMetadata: Record<string, unknown>): Promise<JsonRpcResponse> {
  const stdin = new PassThrough(), stdout = new PassThrough(), lines = createInterface({ input: stdout });
  const worker = startWorkerRpcHost({ plugin, stdin, stdout });
  try {
    const answer = new Promise<JsonRpcResponse>(resolve => lines.on("line", line => { const message = parseMessage(line); if (isJsonRpcResponse(message)) resolve(message); }));
    stdin.write(serializeMessage(createRequest("environmentReleaseLease", { driverKey: "daytona", companyId: "company", environmentId: "environment", providerLeaseId: "sandbox",
      leaseMetadata, config: { apiKey: "fixture", apiUrl, timeoutMs: 300_000, reuseLease: true } }, "release")));
    return await answer;
  } finally { worker.stop(); lines.close(); stdin.destroy(); stdout.destroy(); }
}

it.each([["with a saved conversation", { nativeHarnessBackup: {} }, 0], ["without one", {}, 1]])("a sandbox that can't be stopped, %s", async (_what, leaseMetadata, deletes) => {
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
  const service = await daytona();
  try {
    const answer = await release(service.url, leaseMetadata);
    expect("error" in answer ? answer.error?.message : "released").toEqual(deletes ? "released" : expect.stringContaining("the stop failed"));
    expect(service.asked.filter(request => request === "POST /sandbox/sandbox/stop").length).toBeGreaterThan(0);
    expect(service.asked.filter(request => request === "DELETE /sandbox/sandbox")).toHaveLength(deletes);
  } finally { await service.close(); }
});
