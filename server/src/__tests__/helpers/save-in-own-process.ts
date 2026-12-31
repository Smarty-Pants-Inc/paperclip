// Saves a run's folder as a server process of its own, and stops for good at the named step of the box, or after the save ("saved"), so that a test can kill it there.
import { eq } from "drizzle-orm";
import { createDb, environmentLeases, executionWorkspaces } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { saveRemoteWorkspace } from "../../services/remote-workspaces.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import { box } from "./workspace-box.js";

const { endpoint, workspaceId, runId, leaseId, folder, stopAt, test } = JSON.parse(process.argv[2]!) as Record<string, string>;
const db = createDb(process.env.DATABASE_URL!);
const storage = createStorageService(createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint: endpoint!, forcePathStyle: true }));
const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId!));
const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId!));
await saveRemoteWorkspace({ db, storage, workspace: workspace!, runId: runId!, lease: lease as EnvironmentLease, assertOwned: async () => undefined,
  target: box(folder!, lease as EnvironmentLease, { onStep: async step => {
    if (step !== stopAt) return;
    process.stdout.write("reached\n");
    // It never goes on from here. Without its test it ends by itself.
    while (process.ppid === Number(test)) await new Promise(resolve => setTimeout(resolve, 250));
    process.kill(process.pid, "SIGKILL");
  } }) });
process.stdout.write("saved\n");
// It lives on as a server does after a save, until its test ends it.
while (stopAt === "saved" && process.ppid === Number(test)) await new Promise(resolve => setTimeout(resolve, 250));
process.exit(0);
