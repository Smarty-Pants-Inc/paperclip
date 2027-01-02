// Fork: writes down which background queue each database statement of a real server process belongs to. It only listens: the
// server names the queue by itself with PAPERCLIP_CLOUD_BOOTSTRAP_DIAGNOSTICS=1, and the driver announces each statement.
import { AsyncLocalStorage } from "node:async_hooks";
import { channel } from "node:diagnostics_channel";
import { appendFileSync } from "node:fs";

const file = process.env.QUEUE_STATEMENTS_FILE;
if (file && process.argv[1]?.endsWith("src/index.ts")) {
  let scope;
  const run = AsyncLocalStorage.prototype.run;
  AsyncLocalStorage.prototype.run = function (store, ...rest) {
    if (!scope && typeof store?.operation === "string" && store.operation.startsWith("delivery.")) scope = this;
    return run.call(this, store, ...rest);
  };
  const seen = new WeakSet();
  channel("paperclip.postgres.query.v1").subscribe(({ query, state }) => {
    if (state !== "queued" && state !== "executing" || seen.has(query)) return;
    seen.add(query);
    const operation = scope?.getStore()?.operation ?? "";
    appendFileSync(file, `${operation.startsWith("delivery.") ? operation.slice("delivery.".length) : ""}\n`);
  });
}
