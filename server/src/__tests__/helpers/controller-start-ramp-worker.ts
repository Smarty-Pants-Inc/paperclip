import { mock } from "node:test";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { currentControllerProcess } from "../../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

// Fork-only: one fresh controller process for the start-ramp integration test.
// The test owns the clock: Date and setTimeout are the runner's fake timers, so
// advancing 30 s fires the dispatcher's own real timers and wakes without any
// sleep in the test. Everything else is the real controller, delivery worker,
// queue, claim and PostgreSQL path; only provider execution is held open.
async function start(databaseUrl: string) {
  const db = createDb(databaseUrl, { maxConnections: 1 });
  const coordinator = createDeliveryWorkCoordinator({
    owner: db, canRun: () => true, onError: error => { throw error; },
  });
  const end = Promise.withResolvers<void>();
  // The hand-over lease lives in PostgreSQL's clock; give this short-lived test
  // process a lease long enough that the advanced fake clock cannot expire it.
  const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true,
    timing: { ttlMs: 3_600_000, renewMs: 3_600_000, maxMs: 3_600_000, recheckMs: 3_600_000,
      skipHintMinMs: 3_600_000, clearRetryMs: 3_600_000 } });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  if (!starts.isReady()) throw new Error("controller not ready");
  const heartbeat = heartbeatService(db, { beforeRunAttempt: () => end.promise });
  await db.execute(sql`select 1`);
  // Database pools and the controller lease are connected and warm under real
  // timers. From here the test owns the clock; the dispatcher's boot time is
  // now, and every ramp step timer it arms is a fake timer the test advances.
  mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.now() });
  const work = heartbeat.registerRunDispatchWork(coordinator, () => true);
  await work.ready;
  const identity = await currentControllerProcess();
  type Command = { stop: true } | { advanceMs: number } | { resume: true };
  process.on("message", async (command: Command) => {
    try {
      if ("stop" in command) {
        await work.stop();
        await starts.stop();
        await coordinator.stop();
        end.resolve();
        await heartbeat.drainActiveRunExecutions();
        await db.$client.end();
        mock.timers.reset();
        process.disconnect();
        return;
      }
      if ("advanceMs" in command) {
        mock.timers.tick(0);
        mock.timers.tick(command.advanceMs);
        mock.timers.tick(0);
        process.send!({ at: Date.now() });
        return;
      }
      await heartbeat.resumeQueuedRunsAfterDrain();
      process.send!({ ok: true });
    } catch (error) {
      process.send!({ error: error instanceof Error ? error.message : "worker error" });
    }
  });
  process.send!(identity);
}

process.once("message", (url: string) => void start(url).catch(error => {
  process.send!({ error: error instanceof Error ? error.message : "startup error" });
}));
