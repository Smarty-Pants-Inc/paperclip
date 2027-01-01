import { createDb, type Db } from "@paperclipai/db";
import {
  DATABASE_WORK_CHANNEL,
  batchDatabaseWorkOnCommit,
  publishDatabaseWorkBatch,
  publishDatabaseWorkHint,
  enableRegisteredDatabaseWorkNotifications,
  receiveDatabaseWorkNotification,
  reconcileDatabaseWorkNotifications,
  registerDatabaseWorkNotificationTopic,
  sendDatabaseWorkHintsAfterCommit,
  shareDatabaseWorkSignals,
} from "@paperclipai/db/work-signals";
import { logger } from "../middleware/logger.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { ephemeralServerEnabled } from "./ephemeral-server-mode.js";
import { RUN_START_HANDOVER_RENEW_MS, readRunControllerReadiness, subscribeRunControllerReadiness } from "./run-start-handover.js";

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

/**
 * Fork: PAPERCLIP_NOTIFY_AFTER_COMMIT=1 sends this server's hints after their commit, bundled (see
 * sendDatabaseWorkHintsAfterCommit). Only while it holds the start lease: then the others notice its end, and whoever
 * notices reads its own queues anew once, for the hints that server could no longer send. A server without a lease
 * (serving pages only, starting, being emptied) goes on sending in the commit.
 */
function hintsAfterCommit(db: Db, client: ReturnType<typeof createDb>["$client"]) {
  let failedAt = 0, peers: string[] = [], stopped = false;
  const outbox = sendDatabaseWorkHintsAfterCommit(db, {
    active: () => readRunControllerReadiness().self !== null,
    send: payloads => client`select pg_notify(${DATABASE_WORK_CHANNEL}, payload)
      from jsonb_array_elements_text(${JSON.stringify(payloads)}::text::jsonb) as notification(payload)`,
    onError: err => {
      if (Date.now() - failedAt < 60_000) return;
      failedAt = Date.now();
      logger.warn({ err }, "hints to other servers could not be sent; they are kept and sent again");
    },
  });
  const look = () => {
    const now = readRunControllerReadiness().peers.map(peer => peer.bootId);
    const gone = peers.filter(bootId => !now.includes(bootId));
    peers = now;
    if (gone.length > 0) void readAnewIfFallen(gone);
  };
  async function readAnewIfFallen(bootIds: string[]) {
    for (;;) {
      // When the database stands still, every lease runs out and every server sees all others gone. Those that live renew it.
      await new Promise(resolve => setTimeout(resolve, RUN_START_HANDOVER_RENEW_MS + 1_000).unref());
      if (stopped) return;
      const asked = Date.now();
      // A server that leaves in order gives its lease back. One that fell only lets it run out.
      const fallen = await client<{ boot_id: string }[]>`select boot_id from controller_instances
        where boot_id = any(${bootIds}) and (fenced_at is not null or dispatch_lease_expires_at <= clock_timestamp())`.catch(() => null);
      // A late answer comes from the standstill itself, before the others could renew. Reading everything then would be the
      // worst moment, and nobody could read before it ended.
      if (!fallen || Date.now() - asked > 1_000) continue;
      if (fallen.length === 0 || stopped) return;
      logger.info({ bootIds: fallen.map(row => row.boot_id) }, "another server fell; reading this server's queues anew for hints it could no longer send");
      reconcileDatabaseWorkNotifications(db, { everything: true });
      return;
    }
  }
  look();
  const unsubscribe = subscribeRunControllerReadiness(look);
  logger.info("hints to other servers go out after their commit");
  return { stop: async () => { stopped = true; unsubscribe(); await outbox.stop(); } };
}

export async function startCrossProcessWork(db: Db, directDatabaseUrl: string, processMayOwnRuns = () => true) {
  const disable = enableRegisteredDatabaseWorkNotifications(db, () => processMayOwnRuns() ? "controller" : "api");
  const client = createDb(directDatabaseUrl, {
    maxConnections: 1,
    connectTimeoutSeconds: 5,
    applicationName: "paperclip-cross-process-work",
  }).$client;
  // Keep publishing through the stop record, after the worker coordinator
  // itself has already shut down.
  const unregister = registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.githubMonitors, { roles: ["controller"] });
  let hints: ReturnType<typeof hintsAfterCommit> | undefined;
  async function stop() {
    try {
      // The hints of finished transactions go out first; a database that doesn't answer holds nobody up.
      await Promise.race([hints?.stop(), new Promise(resolve => setTimeout(resolve, 1_000).unref())]);
      await client.end({ timeout: 1 });
    } finally { unregister(); disable(); }
  }
  try {
    await client.listen(DATABASE_WORK_CHANNEL, payload => receiveDatabaseWorkNotification(db, payload),
      () => {
        reconcileDatabaseWorkNotifications(db);
        void publishDatabaseWorkHint(db, DELIVERY_QUEUES.githubMonitors)
          .catch(() => logger.warn("Could not announce a server to version monitors"));
      });
    if (process.env.PAPERCLIP_NOTIFY_AFTER_COMMIT === "1" && processMayOwnRuns()) hints = hintsAfterCommit(db, client);
    return stop;
  } catch (error) {
    await stop();
    throw error;
  }
}
