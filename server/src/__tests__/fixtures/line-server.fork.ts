// Fork: one server of several that share the line of waiting runs, in a process of its own: the real lease, delivery worker, queue, claim
// and process adapter, and the pass that a server makes again and again, which also takes over what a dead server left behind.
import { createDb, provisionProcessWorkClaims } from "@paperclipai/db";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, stopControllerInstanceLease, tickControllerInstanceLease } from "../../services/controller-instance-lease.js";
import { currentControllerBootId } from "../../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

const db = createDb(process.env.LINE_SERVER_DATABASE_URL!, { maxConnections: 4 });
const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => console.error(error) });
await provisionProcessWorkClaims(db);
registerControllerInstanceDb(db);
registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => process.exit(1) });
await tickControllerInstanceLease();
const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
registerRunStartHandover(starts);
await starts.ready;
await starts.begin();
const heartbeat = heartbeatService(db);
const work = heartbeat.registerRunDispatchWork(coordinator, () => true);
await work.ready;
let ending = false, pass: Promise<unknown> = Promise.resolve();
const timer = setInterval(() => {
  if (!ending) pass = pass.then(async () => { await heartbeat.reapOrphanedRuns(); await heartbeat.resumeQueuedRuns(); }).catch(error => console.error(error));
}, 1_000);
process.on("message", message => {
  if (message !== "stop" || ending) return;
  ending = true;
  void (async () => {
    clearInterval(timer); await pass; await work.stop(); await starts.stop(); registerRunStartHandover(null);
    await heartbeat.drainActiveRunExecutions(); await stopControllerInstanceLease(db); await coordinator.stop(); await db.$client.end();
    process.exit(0);
  })();
});
process.send!({ bootId: currentControllerBootId() });
