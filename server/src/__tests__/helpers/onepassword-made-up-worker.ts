import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";

// 1Password is an outside service. Its SDK runs in a worker thread of its own, so a test stands in for that thread
// and keeps the server's own checks of the arguments and of the token.

/** A made-up service account token in the shape that the server accepts. */
export const MADE_UP_ONEPASSWORD_TOKEN =
  `ops_${Buffer.from(JSON.stringify({ signInAddress: "made-up.1password.com" })).toString("base64url")}`;

export const MADE_UP_VAULT_ID = "a".repeat(26);
export const MADE_UP_ITEM_ID = "b".repeat(26);

/** What the made-up 1Password answers. A test sets `refusal` to a failure code of the real worker. */
export const madeUpOnePassword: { refusal: string | null } = { refusal: null };

/** `node:worker_threads` with the 1Password worker replaced. Every other worker is the real one. */
export function withMadeUpOnePasswordWorker(actual: typeof import("node:worker_threads")) {
  class Worker {
    constructor(script: string | URL, options: import("node:worker_threads").WorkerOptions = {}) {
      if (!String(script).includes("/connectors/onepassword/worker.")) return new actual.Worker(script, options) as never;
      const { tool } = options.workerData as { tool: string };
      const thread = Object.assign(new EventEmitter(), {
        stdout: new PassThrough(), stderr: new PassThrough(), terminate: async () => 0,
      });
      setImmediate(() => thread.emit("message", madeUpOnePassword.refusal
        ? { code: madeUpOnePassword.refusal }
        : { result: tool === "onepassword_list_vaults" ? [{ id: MADE_UP_VAULT_ID, title: "Made-up vault" }] : { id: randomUUID() } }));
      return thread as never;
    }
  }
  return { ...actual, Worker: Worker as unknown as typeof actual.Worker };
}
