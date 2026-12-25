// Fork: a kept sandbox that can't be paused is not killed here when its lease carries a saved conversation. The server decides.
// The plug-in's worker with E2B's own client, against a stand-in for E2B's service.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { afterEach, expect, it, vi } from "vitest";
import { createRequest, isJsonRpcResponse, parseMessage, serializeMessage, startWorkerRpcHost, type JsonRpcResponse } from "@paperclipai/plugin-sdk";
import plugin from "./plugin.js";

afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

/** E2B knows the sandbox and can't pause it. */
async function e2b() {
  const asked: string[] = [];
  const service = createServer((request, response) => {
    asked.push(`${request.method} ${request.url}`);
    const [status, body] = request.url!.endsWith("/connect") ? [200, { sandboxID: "sandbox", templateID: "base", clientID: "client", envdVersion: "0.2.0" }]
      : request.url!.endsWith("/pause") ? [500, { code: 500, message: "the pause failed" }] : [204, null];
    response.writeHead(status as number, { "content-type": "application/json" }).end(body ? JSON.stringify(body) : undefined);
  });
  await new Promise<void>(resolve => service.listen(0, "127.0.0.1", resolve));
  vi.stubEnv("E2B_API_URL", `http://127.0.0.1:${(service.address() as AddressInfo).port}`);
  return { asked, close: async () => { service.closeAllConnections(); await new Promise(resolve => service.close(resolve)); } };
}

/** The server gives the lease back, as it does over the worker's own messages. */
async function release(leaseMetadata: Record<string, unknown>): Promise<JsonRpcResponse> {
  const stdin = new PassThrough(), stdout = new PassThrough(), lines = createInterface({ input: stdout });
  const worker = startWorkerRpcHost({ plugin, stdin, stdout });
  try {
    const answer = new Promise<JsonRpcResponse>(resolve => lines.on("line", line => { const message = parseMessage(line); if (isJsonRpcResponse(message)) resolve(message); }));
    stdin.write(serializeMessage(createRequest("environmentReleaseLease", { driverKey: "e2b", companyId: "company", environmentId: "environment", providerLeaseId: "sandbox",
      leaseMetadata, config: { template: "base", apiKey: "e2b_0123456789abcdef", timeoutMs: 300_000, reuseLease: true } }, "release")));
    return await answer;
  } finally { worker.stop(); lines.close(); stdin.destroy(); stdout.destroy(); }
}

it.each([["with a saved conversation", { nativeHarnessBackup: {} }, 0], ["without one", {}, 1]])("a sandbox that can't be paused, %s", async (_what, leaseMetadata, kills) => {
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
  const service = await e2b();
  try {
    const answer = await release(leaseMetadata);
    expect("error" in answer ? answer.error?.message : "released").toEqual(kills ? "released" : expect.stringContaining("the pause failed"));
    expect(service.asked.filter(request => request.endsWith("/pause")).length).toBeGreaterThan(0);
    expect(service.asked.filter(request => request === "DELETE /sandboxes/sandbox")).toHaveLength(kills);
  } finally { await service.close(); }
});
