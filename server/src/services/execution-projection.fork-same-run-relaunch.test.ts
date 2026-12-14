import { describe, expect, it } from "vitest";
import { projectExecution } from "./execution-projection.js";

// Fork-only: a same-run relaunch the product carries by itself. The failed attempt left its
// agent-owned recovery record open; restart recovery has reclaimed the same run, which is
// running again under a live controller lease (the rows of a held-port relaunch, in shape).
type Run = Parameters<typeof projectExecution>[0];
type Coordinator = NonNullable<Parameters<typeof projectExecution>[1]>;
type Recovery = NonNullable<Parameters<typeof projectExecution>[3]>;
const now = new Date("2026-12-14T18:00:20Z");
const relaunched = {
  id: "follow-up", status: "running", runtimeMode: "native", errorCode: null, nextAction: null,
  lastUsefulActionAt: null, lastOutputAt: null, startedAt: new Date("2026-12-14T18:00:13Z"),
  scheduledRetryAt: null, scheduledRetryAttempt: 0, retryOfRunId: null, executionControlDeadlineAt: null,
} as unknown as Run;
const reclaimed = {
  runId: "follow-up", phase: "observed", attempt: 2, failureCode: "native_runner_process_exited", failureDetail: {},
  nextAttemptAt: null, leaseExpiresAt: new Date(now.getTime() + 30_000), controlDeadlineAt: null,
} as unknown as Coordinator;
const failedAttemptRecord = (ownerType: "agent" | "board") => ({
  status: "active", kind: "active_run_watchdog", ownerType, cause: "native_runner_process_exited",
  nextAction: "Resume this same run from its exact persisted native provider checkpoint after the retry delay.",
  evidence: { runId: "follow-up", coordinatorAttempt: 1, sourceFailureCode: "native_runner_process_exited" },
}) as unknown as Recovery;

describe("a same-run relaunch the product carries", () => {
  it("shows the live run, not 'Recovery needed', while the failed attempt's agent-owned record is open", () => {
    expect(projectExecution(relaunched, reclaimed, [], failedAttemptRecord("agent"), now))
      .toMatchObject({ phase: "working", label: "Working" });
  });

  it("still shows 'Recovery needed' when the open record needs a person", () => {
    expect(projectExecution(relaunched, reclaimed, [], failedAttemptRecord("board"), now))
      .toMatchObject({ phase: "recovery_needed", label: "Recovery needed" });
  });
});
