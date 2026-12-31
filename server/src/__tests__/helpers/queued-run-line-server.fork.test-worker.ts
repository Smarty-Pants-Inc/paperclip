// One server process of a test with several: the real queue, dispatch, claim and delivery work on the test's database. It takes
// up the line when its parent says so, tells it each run that it starts, and holds the run there, so no provider is needed.
import { once } from "node:events";
import { createDb } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

const [databaseUrl] = await once(process, "message") as [string];
const db = createDb(databaseUrl, { maxConnections: 4 });
const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
const LONG = 3_600_000;
const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true,
  timing: { ttlMs: LONG, renewMs: LONG, maxMs: LONG, recheckMs: LONG, skipHintMinMs: LONG, clearRetryMs: LONG } });
registerRunStartHandover(starts);
await starts.ready;
await starts.begin();
const heartbeat = heartbeatService(db, { beforeRunAttempt: async runId => {
  process.send!({ started: runId });
  await new Promise(() => undefined);
} });
const work = heartbeat.registerRunDispatchWork(coordinator, () => true);
await work.ready;
process.on("message", () => work.wake());
process.send!({ ready: true });
