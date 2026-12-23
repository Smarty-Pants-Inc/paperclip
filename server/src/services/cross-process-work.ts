import { createDb, type Db } from "@paperclipai/db";
import {
  DATABASE_WORK_CHANNEL,
  batchDatabaseWorkOnCommit,
  publishDatabaseWorkBatch,
  enableRegisteredDatabaseWorkNotifications,
  receiveDatabaseWorkNotification,
  reconcileDatabaseWorkNotifications,
  registerDatabaseWorkNotificationTopic,
  shareDatabaseWorkSignals,
} from "@paperclipai/db/work-signals";
import { ephemeralServerEnabled } from "./ephemeral-server-mode.js";

export const crossProcessWorkEnabled = () =>
  process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" && !ephemeralServerEnabled();

export function registerCrossProcessWorkTopic(db: Db, topic: string, options: {
  roles: readonly ("api" | "controller")[];
  payload?: "batch";
  selfDelivery?: boolean;
}): () => void {
  const { roles, ...delivery } = options;
  return registerDatabaseWorkNotificationTopic(db, topic, {
    ...delivery,
    accepts: role => roles.some(allowed => allowed === role),
  });
}

/** A separate pool (the plugin migration role) commits work that other processes must hear about. */
export function shareCrossProcessWorkSignals(pool: Db, owner: Db): void {
  if (!crossProcessWorkEnabled() || pool === owner) return;
  shareDatabaseWorkSignals(pool, owner);
}

export function publishCrossProcessWorkBatch(tx: object, topic: string, items: readonly string[]): Promise<void> {
  return batchDatabaseWorkOnCommit(tx, topic, items);
}

// Fork: the same batch as publishCrossProcessWorkBatch, for a publisher with no transaction of its own: one autocommit statement.
export function sendCrossProcessWorkBatch(db: Db, topic: string, items: readonly string[]): Promise<void> {
  return publishDatabaseWorkBatch(db, topic, items);
}

export async function startCrossProcessWork(db: Db, directDatabaseUrl: string, processMayOwnRuns = () => true) {
  const disable = enableRegisteredDatabaseWorkNotifications(db, () => processMayOwnRuns() ? "controller" : "api");
  const client = createDb(directDatabaseUrl, {
    maxConnections: 1,
    connectTimeoutSeconds: 5,
    applicationName: "paperclip-cross-process-work",
  }).$client;
  async function stop() {
    try { await client.end({ timeout: 1 }); }
    finally { disable(); }
  }
  try {
    await client.listen(DATABASE_WORK_CHANNEL, payload => receiveDatabaseWorkNotification(db, payload),
      () => reconcileDatabaseWorkNotifications(db));
    return stop;
  } catch (error) {
    await stop();
    throw error;
  }
}
