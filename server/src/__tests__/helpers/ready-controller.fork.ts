// Fork: where servers share their work, a server claims no start before it has reported itself ready, as index.ts does at boot. A
// test that starts runs calls this first; in a server by itself it does nothing. Returns the way out.
import type { Db } from "@paperclipai/db";
import { crossProcessWorkEnabled } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

export async function readyController(db: Db): Promise<() => Promise<void>> {
  if (!crossProcessWorkEnabled()) return async () => undefined;
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
  const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  if (!starts.isReady()) throw new Error("this server didn't become ready");
  return async () => { await starts.stop(); registerRunStartHandover(null); await coordinator.stop(); };
}
