// Fork: a transfer's requested delay must survive the real worker RPC in either direction.
import { once } from "node:events";
import { createInterface } from "node:readline";
import { PassThrough } from "node:stream";
import { expect, it } from "vitest";
import { createRequest, definePlugin, isJsonRpcResponse, JsonRpcCallError, parseMessage,
  readEnvironmentSyncErrorDiagnostic, recordEnvironmentSyncError, serializeMessage, startWorkerRpcHost } from "@paperclipai/plugin-sdk";

it.each(["environmentSyncIn", "environmentSyncOut"])("%s carries only the bounded transfer delay", async method => {
  const stdin = new PassThrough(), stdout = new PassThrough();
  const lines = createInterface({ input: stdout });
  let retryAfterMs = 0;
  const transfer = async (): Promise<never> => {
    throw recordEnvironmentSyncError(new Error("Transfer refused"), { httpStatus: 429, retryAfterMs });
  };
  const worker = startWorkerRpcHost({ stdin, stdout, plugin: definePlugin({
    async setup() {}, onEnvironmentSyncIn: transfer, onEnvironmentSyncOut: transfer,
  }) });
  try {
    for (const delay of [0, 45_000, 600_000, -1, 1.5, 600_001]) {
      retryAfterMs = delay;
      const reply = once(lines, "line");
      stdin.write(serializeMessage(createRequest(method, {}, String(delay))));
      const [wire] = await reply;
      const response = parseMessage(wire);
      if (!isJsonRpcResponse(response) || !response.error) throw new Error("Expected a refused transfer");
      const valid = [0, 45_000, 600_000].includes(delay);
      const expected = { errorCode: "unknown", httpStatus: 429, ...(valid ? { retryAfterMs: delay } : {}) };
      expect(response.error.data).toMatchObject({ diagnostic: expected });
      expect(wire.includes("retryAfterMs")).toBe(valid);
      expect(readEnvironmentSyncErrorDiagnostic(new JsonRpcCallError(response.error))).toEqual(expected);
      // The receiver must also reject invalid values from a different producer.
      expect(readEnvironmentSyncErrorDiagnostic({ data: { schema: "paperclip/environment-sync-error/v1",
        diagnostic: { httpStatus: 429, retryAfterMs: delay } } })).toEqual(expected);
    }
  } finally {
    worker.stop(); lines.close(); stdin.destroy(); stdout.destroy();
  }
});
