import { channel } from "node:diagnostics_channel";
import { afterTransactionCommit } from "@paperclipai/db";

/**
 * Names each statement that takes a second connection of a pool while the same call holds a transaction open. As many
 * such calls at once as the pool has connections wait for each other for good.
 */
export function watchSecondConnections() {
  const lifecycle = channel("paperclip.postgres.query.v1");
  const pools = new WeakMap<object, unknown>();
  const seen: string[] = [];
  const insideTransaction = () => {
    let atOnce = false;
    afterTransactionCommit(() => { atOnce = true; });
    return !atOnce;
  };
  const listen = (message: unknown) => {
    const { query, state, pool } = message as { query: { strings: readonly string[]; handler: unknown }; state: string; pool?: object };
    if (state !== "queued" || !pool) return;
    const statement = query.strings.join("?").trim().replace(/\s+/g, " ");
    // A transaction's own statements have a handler of their own; its BEGIN goes through the pool's.
    if (/^begin\b/i.test(statement)) pools.set(pool, query.handler);
    if (pools.get(pool) === query.handler && insideTransaction()) seen.push(statement.slice(0, 200));
  };
  lifecycle.subscribe(listen);
  return { seen, stop: () => lifecycle.unsubscribe(listen) };
}
