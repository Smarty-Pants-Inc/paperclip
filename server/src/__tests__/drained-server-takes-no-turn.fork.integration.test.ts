import { eq } from "drizzle-orm";
import { heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { expect, it, vi } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import { createNativeRestartSuspensionHarness } from "./helpers/heartbeat-native-restart-suspension-harness.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// Every server hears that another one hands its turns over. One that only finishes its own work, and starts nothing, took the
// turn, met its own ban on starts and put it back into the line as if it had never begun: nobody took it over any more.
describeEmbeddedPostgres("a drained server and the turns that another server hands over", () => {
  const { seedRecoverableRun } = createNativeRestartSuspensionHarness(nativeRestartFixture());

  it("leaves such a turn to the others, and takes it once it may start work again", async () => {
    const f = await seedRecoverableRun("HANDED-OVER-TO-DRAINED");
    const state = async () => {
      const [run] = await f.db.select({ status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
      const [task] = await f.db.select({ executionRunId: issues.executionRunId }).from(issues).where(eq(issues.id, f.issueId));
      return { run, owner, task };
    };
    const before = await state();
    expect(before.run.status).toBe("running");
    const reached = vi.fn(() => { throw new Error("the server that takes it over reached the provider"); });
    const server = heartbeatService(f.db, { nativeSessionBackendFactory: reached });
    startTaskDrain();
    try {
      const { claims } = await server.recoverNativeRunsAfterRestart(new Date(), [f.runId]);
      await server.drainActiveRunExecutions();
      expect(claims).toEqual([]);
      expect(await state()).toEqual(before);
      expect(reached).not.toHaveBeenCalled();
    } finally { stopTaskDrain(); }
    try {
      const { claims } = await server.recoverNativeRunsAfterRestart(new Date(), [f.runId]);
      expect(claims).toEqual([expect.objectContaining({ runId: f.runId })]);
    } finally { await server.drainActiveRunExecutions(); }
    expect(reached).toHaveBeenCalledOnce();
  }, 90_000);
});
