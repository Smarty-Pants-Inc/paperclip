import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Fork: how a row stood under the lock of a save, before the change, for the log entry that is written after it (person-decided-since.ts).
 * A row that the caller had read earlier can have changed since: then a save that takes back that change looked as if it changed nothing.
 */
const listening = new AsyncLocalStorage<{ row?: object }>();

/** Called by the save, once it holds the lock. Nobody hears it unless the caller asked. */
export function tellBefore(row: object): void {
  const heard = listening.getStore();
  if (heard) heard.row = row;
}

/** Runs the save and returns what it told, or `known` when it told nothing. */
export async function withBefore<T, B extends object>(known: B, save: () => Promise<T>): Promise<{ saved: T; before: B }> {
  const heard: { row?: object } = {};
  const saved = await listening.run(heard, save);
  return { saved, before: (heard.row ?? known) as B };
}
