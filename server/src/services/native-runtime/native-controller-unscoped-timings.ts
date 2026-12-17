import { drainRunControllerPhases } from "../execution-preparation-timing.js";

/**
 * Controller steps timed outside the scoped controller timing (#25264) and so
 * never written to the run log by it: attachment staging runs before (or as the
 * deferred preparation of) the attempt, and span persistence is the step that
 * writes the trace itself. Their 50 ms-or-more rows are still recorded per run.
 * The wait for an owner's close that is already running comes before the attempt too.
 */
const UNSCOPED_CONTROLLER_STEPS = new Set([
  "native.controller.attachment_staging",
  "native.controller.span_persistence",
  "native.controller.warm_close_wait",
]);

type ControllerTimingSink = {
  record(span: { name: string; parentName: string; startedAtMs: number; endedAtMs: number; outcome?: "failed" },
    options: { deferRunLog: true }): Promise<unknown>;
};

/**
 * Drain the run's recorded controller steps and write the unscoped ones to the
 * run log under `task.prepare`, in the background like the scoped steps. The
 * scoped steps in the same record already reached the run log and are dropped.
 * Timing is diagnostic only and never changes controller control flow.
 */
export async function recordUnscopedControllerTimings(trace: ControllerTimingSink, runId: string): Promise<void> {
  try {
    for (const phase of drainRunControllerPhases(runId)) {
      if (!UNSCOPED_CONTROLLER_STEPS.has(phase.name)) continue;
      await trace.record({ name: phase.name, parentName: "task.prepare", startedAtMs: phase.startedAtMs,
        endedAtMs: phase.endedAtMs, ...(phase.outcome === "failed" ? { outcome: "failed" as const } : {}) },
      { deferRunLog: true });
    }
  } catch {
    // Diagnostic only.
  }
}
