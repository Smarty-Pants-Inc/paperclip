import { AsyncLocalStorage } from "node:async_hooks";

// Import nothing heavy here: small server modules, and the setup before every
// server test, load this file by its own path instead of the whole package.
// The store must exist once per process. client.ts opens transactions in it and
// re-exports afterTransactionCommit; a second copy would see no open transaction
// and run a callback before the commit.
export type OpenTransaction = { active: boolean; afterCommit: Array<() => void> };
export const openTransactions = new AsyncLocalStorage<OpenTransaction>();

export function afterTransactionCommit(callback: () => void): void {
  const open = openTransactions.getStore();
  if (open?.active) open.afterCommit.push(callback);
  else runAfterCommitCallback(callback);
}

export function runAfterCommitCallback(callback: () => void) {
  try { callback(); } catch (error) { void error; }
}
