/**
 * One cleanup of replaced workspace saves, as a process of its own. A test sees what an operator sees: its log on
 * stdout, the ledger, and the object store. Run with NODE_ENV=production, so that each log line is JSON.
 * argv[2]: { endpoint, bucket, times }, one full pass for each time.
 */
import { createDb } from "@paperclipai/db";
import { canRegisterSnapshotRetention, remoteWorkspaceSnapshotRetentionService } from "../../../services/remote-workspace-snapshot-retention.js";
import { loadRemoteWorkspaceSnapshotRetention } from "../../../storage/config.js";
import { createS3StorageProvider } from "../../../storage/s3-provider.js";
import { createStorageService } from "../../../storage/service.js";

const { endpoint, bucket, times } = JSON.parse(process.argv[2]!) as { endpoint: string; bucket: string; times: string[] };
const db = createDb(process.env.DATABASE_URL!), settings = loadRemoteWorkspaceSnapshotRetention();
if (await canRegisterSnapshotRetention(db, settings)) {
  const storage = createStorageService(createS3StorageProvider({ bucket, region: "us-east-1", endpoint, forcePathStyle: true }));
  let at = new Date(0);
  const service = remoteWorkspaceSnapshotRetentionService(db, { ...settings, storage, now: () => at });
  for (const time of times) {
    at = new Date(time);
    while ((await service.tick()).truncated);
  }
}
process.exit(0);
