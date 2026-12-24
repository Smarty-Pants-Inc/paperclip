/**
 * One cleanup of replaced workspace saves, as a process of its own. A test sees what an operator sees: its log on
 * stdout, the ledger, and the object store. Run with NODE_ENV=production, so that each log line is JSON.
 * argv[2]: { endpoint, bucket, prefix, times }, one full pass for each time. With a port, the endpoint's name leads to that port of
 * this machine, as if the test's own store had that name.
 */
import { Socket, type SocketConnectOpts } from "node:net";
import { createDb } from "@paperclipai/db";
import { canRegisterSnapshotRetention, remoteWorkspaceSnapshotRetentionService } from "../../../services/remote-workspace-snapshot-retention.js";
import { loadRemoteWorkspaceSnapshotRetention } from "../../../storage/config.js";
import { createS3StorageProvider } from "../../../storage/s3-provider.js";
import { createStorageService } from "../../../storage/service.js";

const { endpoint, bucket, prefix, times, port } = JSON.parse(process.argv[2]!) as { endpoint?: string; bucket: string; prefix?: string; times: string[]; port?: number };
if (endpoint && port) {
  const { connect } = Socket.prototype, name = new URL(endpoint).hostname;
  Socket.prototype.connect = function (this: Socket, ...args: unknown[]) {
    const options = [args[0]].flat()[0] as SocketConnectOpts | undefined;
    if (options && typeof options === "object" && "host" in options && options.host === name) Object.assign(options, { host: "127.0.0.1", port });
    return Reflect.apply(connect, this, args) as Socket;
  } as typeof connect;
}
const db = createDb(process.env.DATABASE_URL!), settings = loadRemoteWorkspaceSnapshotRetention();
if (await canRegisterSnapshotRetention(db, settings)) {
  const storage = createStorageService(createS3StorageProvider({ bucket, region: "us-east-1", endpoint, prefix, forcePathStyle: true }));
  let at = new Date(0);
  const service = remoteWorkspaceSnapshotRetentionService(db, { ...settings, storage, now: () => at });
  for (const time of times) {
    at = new Date(time);
    while ((await service.tick()).truncated);
  }
}
process.exit(0);
