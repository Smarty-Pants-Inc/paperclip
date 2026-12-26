import { afterEach, beforeEach, expect } from "vitest";
import { createDb } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";
import { nativeRestartFixture } from "./native-restart.js";

/** A shared claim requires a live controller, including on the first turn. */
export function nativeStartsFixture() {
  if (process.env.PAPERCLIP_CROSS_PROCESS_WORK !== "true") return nativeRestartFixture();
  let stop: (() => Promise<void>) | undefined;
  // This suite runs hooks in list order. Stop before the fixture closes all database clients.
  afterEach(async () => { await stop?.(); stop = undefined; });
  const fixture = nativeRestartFixture();
  beforeEach(async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true,
      canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
    stop = async () => {
      await starts.stop();
      registerRunStartHandover(null);
      await coordinator.stop();
      await db.$client.end();
    };
    registerRunStartHandover(starts);
    await starts.ready;
    await starts.begin();
    expect(starts.isReady()).toBe(true);
  });
  return fixture;
}
