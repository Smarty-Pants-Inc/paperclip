import { once } from "node:events";
import { appendFile } from "node:fs/promises";
import { createDb, type Db } from "@paperclipai/db";
import { registerControllerInstanceLeaseWork, stopControllerInstanceLease } from "../../services/controller-instance-lease.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { pluginJobStore } from "../../services/plugin-job-store.js";
import { recordProcessWorkClaim } from "../../services/process-work-claims.js";

// A separate boot, paused after the scheduled effect but before settlement.
const [jobId, pluginId, effects] = process.argv.slice(2);
const db = createDb(process.env.JOB_TEST_DATABASE_URL!);
const coordinator = createDeliveryWorkCoordinator({ owner: db, enabled: false, canRun: () => true, onError: error => { throw error; } });
registerControllerInstanceLeaseWork(db, coordinator);
try {
  const run = await db.transaction(async tx => {
    const store = pluginJobStore(tx);
    const created = await store.createRun({ jobId: jobId!, pluginId: pluginId!, trigger: "schedule" });
    await recordProcessWorkClaim(tx as unknown as Db, { pluginJobRunId: created.id });
    await store.markRunning(created.id);
    return created;
  });
  await appendFile(effects!, `${run.id}\n`);
  const stop = once(process, "disconnect");
  process.send!(run.id);
  await stop;
  await stopControllerInstanceLease(db);
} finally {
  await coordinator.stop();
  await db.$client.end();
}
