import { AsyncLocalStorage } from "node:async_hooks";

// Captured when this module loads, at process start, before any request or run has opened an async scope.
const rootScope = AsyncLocalStorage.snapshot();

/**
 * Runs `work` in the process's root async scope. On Node 24 a timer, a socket or another long-lived handle keeps the whole async scope it was
 * created in for as long as it lives, and a run's scope holds its trace and, through it, much of the run. A handle that is meant to outlive
 * the work that happens to create it is created here.
 */
export function outsideRunScope<T>(work: () => T): T {
  return rootScope(work);
}
