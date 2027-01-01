// Fork: a small 1Password for tests, which counts how often an item is read. Everything of the server stays real, the provider's isolated
// worker too: only the `@1password/sdk` package that the worker loads is replaced, by fixtures/onepassword-sdk-stand-in.fork.mjs.
import { createServer } from "node:http";
import { syncBuiltinESMExports } from "node:module";
import type { AddressInfo } from "node:net";
import workerThreads, { type WorkerOptions } from "node:worker_threads";

const SDK_STAND_IN = new URL("../fixtures/onepassword-sdk-stand-in.fork.mjs", import.meta.url).href;
const PROVIDER_WORKER = "/secrets/onepassword/worker.";

/** From now on this process's provider workers read from the 1Password at this address. Returns how to end it. */
export function useOnePasswordStandIn(address: string): () => void {
  const RealWorker = workerThreads.Worker;
  const sdk = JSON.stringify(`${SDK_STAND_IN}?address=${encodeURIComponent(address)}`);
  const replaceSdk = `require("node:module").registerHooks({ resolve: (name, context, next) =>
    name === "@1password/sdk" ? { url: ${sdk}, shortCircuit: true } : next(name, context) });\n`;
  workerThreads.Worker = class extends RealWorker {
    constructor(source: string | URL, options?: WorkerOptions) {
      super(options?.eval && String(source).includes(PROVIDER_WORKER) ? replaceSdk + String(source) : source, options);
    }
  };
  syncBuiltinESMExports();
  return () => {
    workerThreads.Worker = RealWorker;
    syncBuiltinESMExports();
  };
}

/** The 1Password itself: items by id, each with its fields' values. A field in a section is `<section>/<field>`. */
export async function startOnePasswordStandIn() {
  const items = new Map<string, { fields: Record<string, string>; tags: string[] }>();
  const reads: string[] = [];
  let failure: string | null = null;
  const held = new Map<string, Promise<void>>();
  const server = createServer(async (request, response) => {
    const [, vaultId, itemId] = request.url!.split("/");
    reads.push(itemId!);
    // Answers with what the item holds when it answers, as 1Password does.
    await held.get(itemId!);
    const item = items.get(itemId!);
    if (failure || !item) return void response.writeHead(503).end(failure ?? "item couldn't be found");
    response.end(JSON.stringify({ id: itemId, vaultId, title: "Made up", category: "Login", tags: item.tags,
      fields: Object.entries(item.fields).map(([path, value]) => {
        const [id, sectionId] = path.split("/").reverse();
        return { id, title: id, sectionId, fieldType: "Concealed", value };
      }) }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    address: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    /** The ids of the items read since the last call. */
    reads: () => reads.splice(0),
    set: (itemId: string, fields: Record<string, string>, tags: string[] = []) => void items.set(itemId, { fields, tags }),
    /** Every read fails with this text; null ends it. */
    fail: (text: string | null) => { failure = text; },
    /** Reads of this item get their answer only after the returned function is called. */
    hold: (itemId: string) => {
      let release!: () => void;
      held.set(itemId, new Promise((resolve) => { release = resolve; }));
      return () => { held.delete(itemId); release(); };
    },
    close: () => new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); }),
  };
}
