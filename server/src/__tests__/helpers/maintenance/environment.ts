import { chmod, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { getEmbeddedPostgresTestSupport, type EmbeddedPostgresTestSupport } from "../embedded-postgres.js";

export async function maintenanceDatabaseSupport(databaseUrl?: string): Promise<EmbeddedPostgresTestSupport> {
  return databaseUrl ? { supported: true } : getEmbeddedPostgresTestSupport();
}

// A native session leaves read-only runtime-context bundle directories in the instance
// root. On a permission error, make every directory writable (links are not followed) and retry.
// Entries can still vanish while the server's own cleanup finishes.
async function removeArtifacts(directory: string) {
  const options = { recursive: true, force: true, maxRetries: 8, retryDelay: 50 } as const;
  const writable = async (current: string): Promise<void> => {
    try {
      await chmod(current, 0o700);
      for (const entry of await readdir(current, { withFileTypes: true })) {
        if (entry.isDirectory()) await writable(path.join(current, entry.name));
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
  };
  await rm(directory, options).catch(async (error: NodeJS.ErrnoException) => {
    if (error.code !== "EACCES" && error.code !== "EPERM") throw error;
    await writable(directory);
    await rm(directory, options);
  });
}

export async function createMaintenanceArtifacts(root = tmpdir()) {
  const directory = await mkdtemp(path.join(root, "paperclip-maintenance-"));
  const retainedDirectory = process.env.PAPERCLIP_MAINTENANCE_KEEP_ARTIFACTS === "1" ? directory : undefined;
  let disposal: Promise<void> | undefined;
  return {
    directory,
    retainedDirectory,
    dispose() {
      return disposal ??= (async () => {
        if (retainedDirectory) process.stdout.write(`[maintenance-test] retained artifacts: ${retainedDirectory}\n`);
        else await removeArtifacts(directory);
      })();
    },
  };
}
