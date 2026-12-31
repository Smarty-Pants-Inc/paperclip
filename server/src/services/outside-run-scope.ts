import { AsyncLocalStorage } from "node:async_hooks";
import { context, ROOT_CONTEXT, trace } from "@opentelemetry/api";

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

/**
 * Fork: starts a run in the process's root async scope. A run can start inside whatever woke it: a server call of another run, a person's
 * request, a sweep. Nothing of that is the run's own: not the call's database fence, its open transaction or the locks it holds for a moment,
 * and not who acts there. The run sets what it needs itself. Only the span that woke it is passed on, for the link in the run's trace.
 */
export function startInOwnScope<T>(run: () => T): T {
  const wokenBy = trace.getActiveSpan()?.spanContext();
  return rootScope(() => wokenBy ? context.with(trace.setSpanContext(ROOT_CONTEXT, wokenBy), run) : run());
}
