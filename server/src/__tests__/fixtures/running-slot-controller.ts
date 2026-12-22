import { createDb } from "@paperclipai/db";
import { currentControllerBootId } from "../../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

// Use only explicit drains: a notification worker would also drain the queue
// in the background and make calls per start depend on notification timing.
async function start(url: string) {
  const db = createDb(url, { prepare: true });
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: fail });
  const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  if (!starts.isReady()) throw new Error("Controller not ready");
  // The parent inspects the committed claims before any adapter starts.
  // The controller exits at this barrier; it must not launch the queued work.
  const gate = new Promise<void>(() => {});
  const service = heartbeatService(db, { beforeRunAttempt: () => gate });
  process.on("message", (batch: Array<{ companyId: string; agentId: string }>) => {
    void Promise.all(batch.map(({ companyId, agentId }) => service.resumeQueuedRunsAfterDrain({ companyId, agentId })))
      .then(() => process.send!({ done: true }), fail);
  });
  process.send!({ bootId: currentControllerBootId() });
}

function fail(error: unknown) {
  process.send!({ error: error instanceof Error ? error.message : String(error) });
}
process.once("message", (url: string) => { void start(url).catch(fail); });
