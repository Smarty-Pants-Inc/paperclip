import { createDb } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";

// Start a second server's deadline owner on the same database. Its startup
// pass competes for exactly the same work as the first server's pass.
process.once("message", async (connectionString: string) => {
  const db = createDb(connectionString);
  const errors: unknown[] = [];
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
  try {
    await heartbeatService(db).registerProviderLimitResumeWork(coordinator, () => true).ready;
    if (errors.length) throw new Error("Account controller failed");
  } finally {
    await coordinator.stop();
    await db.$client.end({ timeout: 5 });
  }
  process.send!("checked");
});
process.send!("ready");
