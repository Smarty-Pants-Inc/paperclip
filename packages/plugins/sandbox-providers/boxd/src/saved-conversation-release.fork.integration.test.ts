// Fork: a kept machine that can't be suspended is not deleted here when its lease carries a saved conversation. The server decides.
// The plug-in's worker with boxd's own client, against a stand-in for boxd's service.
import { createRequire } from "node:module";
import { createServer, type ServerHttp2Session } from "node:http2";
import type { AddressInfo } from "node:net";
import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { pathToFileURL } from "node:url";
import { afterEach, expect, it, vi } from "vitest";
import { createRequest, isJsonRpcResponse, parseMessage, serializeMessage, startWorkerRpcHost, type JsonRpcResponse } from "@paperclipai/plugin-sdk";
import plugin from "./plugin.js";

afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

// The answers are written with the client's own description of them.
const { GetVmResponse } = await import(new URL("./_generated/api.js", pathToFileURL(createRequire(import.meta.url).resolve("@boxd-sh/sdk"))).href);
const FAILED_PRECONDITION = 9, NOT_FOUND = 5;

/** boxd knows the machine and can't suspend it. */
async function boxd() {
  const asked: string[] = [], sessions = new Set<ServerHttp2Session>();
  let deleted = false;
  const service = createServer().on("session", session => { sessions.add(session.on("close", () => sessions.delete(session))); });
  service.on("stream", (stream, headers) => {
    const method = headers[":path"]!.split("/").at(-1)!;
    asked.push(method);
    if (method === "DestroyVm") deleted = true;
    const refusal = method === "SuspendVm" ? [FAILED_PRECONDITION, "the suspend failed"] as const : method === "GetVm" && deleted ? [NOT_FOUND, "gone"] as const : null;
    stream.on("error", () => undefined).resume();
    stream.respond({ ":status": 200, "content-type": "application/grpc" }, { waitForTrailers: true });
    stream.on("wantTrailers", () => stream.sendTrailers({ "grpc-status": String(refusal?.[0] ?? 0), "grpc-message": refusal?.[1] ?? "" }));
    if (refusal) return void stream.end();
    const message = method === "GetVm" ? Buffer.from(GetVmResponse.encode(GetVmResponse.fromPartial({ vmId: "machine", name: "machine", status: "running" })).finish()) : Buffer.alloc(0);
    const length = Buffer.alloc(5);
    length.writeUInt32BE(message.length, 1);
    stream.end(Buffer.concat([length, message]));
  });
  await new Promise<void>(resolve => service.listen(0, "127.0.0.1", resolve));
  vi.stubEnv("BOXD_BASE_URL", `http://127.0.0.1:${(service.address() as AddressInfo).port}`);
  return { asked, close: async () => { for (const session of sessions) session.destroy(); await new Promise(resolve => service.close(resolve)); } };
}

/** The server gives the lease back, as it does over the worker's own messages. */
async function release(apiKey: string, leaseMetadata: Record<string, unknown>): Promise<JsonRpcResponse> {
  const stdin = new PassThrough(), stdout = new PassThrough(), lines = createInterface({ input: stdout });
  const worker = startWorkerRpcHost({ plugin, stdin, stdout });
  try {
    const answer = new Promise<JsonRpcResponse>(resolve => lines.on("line", line => { const message = parseMessage(line); if (isJsonRpcResponse(message)) resolve(message); }));
    stdin.write(serializeMessage(createRequest("environmentReleaseLease", { driverKey: "boxd", companyId: "company", environmentId: "environment", providerLeaseId: "machine",
      leaseMetadata, config: { apiKey, reuseLease: true } }, "release")));
    return await answer;
  } finally { worker.stop(); lines.close(); stdin.destroy(); stdout.destroy(); }
}

it.each([["with a saved conversation", { nativeHarnessBackup: {} }, 0], ["without one", {}, 1]])("a machine that can't be suspended, %s", async (what, leaseMetadata, deletes) => {
  vi.spyOn(console, "warn").mockImplementation(() => undefined);
  const service = await boxd();
  try {
    // The plug-in keeps one client for each account, so each case has an account of its own.
    const answer = await release(`fixture ${what}`, leaseMetadata);
    expect("error" in answer ? answer.error?.message : "released").toEqual(deletes ? "released" : expect.stringContaining("the suspend failed"));
    expect(service.asked.filter(method => method === "SuspendVm").length).toBeGreaterThan(0);
    expect(service.asked.filter(method => method === "DestroyVm")).toHaveLength(deletes);
  } finally { await service.close(); }
});
