import { heartbeatRunEvents } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createRunPreparationTiming, drainRunControllerPhases } from "../execution-preparation-timing.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { createNativeRunTrace } from "./native-run-trace.js";
import { recordUnscopedControllerTimings } from "./native-controller-unscoped-timings.js";

describeEmbeddedPostgres("unscoped controller timings", () => {
  const environment = nativeRestartFixture();

  it("writes slow attachment staging and span persistence rows only", async () => {
    const { db, runId } = await environment.seedRun("TIMINGS");
    const { companyId, agentId } = environment.current;
    let writes = 0;
    const trace = createNativeRunTrace({ runId, onEvent: async event => {
      writes++;
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, ...event });
    } });
    const preparation = trace.start("task.prepare");
    try {
      vi.useFakeTimers({ toFake: ["Date"] });
      const time = createRunPreparationTiming(runId, "native.controller");
      const slow = (ms: number) => async () => { vi.setSystemTime(Date.now() + ms); };
      await time("attachment_staging", slow(120));
      await time("span_persistence", slow(80));
      await time("warm_restore", slow(200));
      await time("attachment_staging", slow(5));
      await Promise.resolve();
      vi.useRealTimers();

      await recordUnscopedControllerTimings(trace, runId);
      expect(writes).toBe(0); // not on the startup path
      expect(drainRunControllerPhases(runId)).toEqual([]);
      await trace.end(preparation);
      await trace.finish("ok");
      const rows = await db.select().from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq);
      expect(rows.map(row => row.payload).filter(payload => String(payload?.span).startsWith("native.controller.")))
        .toEqual([
          expect.objectContaining({ span: "native.controller.attachment_staging", durationMs: 120, parentSpan: "task.prepare" }),
          expect.objectContaining({ span: "native.controller.span_persistence", durationMs: 80, parentSpan: "task.prepare" }),
        ]);
    } finally {
      vi.useRealTimers();
      await trace.finish("failed");
      await db.$client.end();
    }
  });
});
