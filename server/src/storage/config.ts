import { z } from "zod";
import { STORAGE_PROVIDERS, type PaperclipConfig, type StorageProvider } from "@paperclipai/shared";
import { readConfigFile } from "../config-file.js";
import { resolveDefaultStorageDir, resolveHomeAwarePath } from "../home-paths.js";

export interface RemoteWorkspaceSnapshotRetentionConfig {
  mode: "on" | "dry-run" | "off";
  excludedCompanyIds: string[];
}

export function loadRemoteWorkspaceSnapshotRetention(env: NodeJS.ProcessEnv = process.env): RemoteWorkspaceSnapshotRetentionConfig {
  const mode = env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION?.trim() ?? "on";
  if (mode !== "on" && mode !== "dry-run" && mode !== "off") {
    throw new Error("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION must be on, dry-run, or off");
  }
  const list = env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES;
  const excludedCompanyIds = list === undefined ? [] : [...new Set(list.split(",").map(id => id.trim().toLowerCase()))];
  if (excludedCompanyIds.some(id => !z.guid().safeParse(id).success)) {
    throw new Error("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES must be comma-separated company UUIDs");
  }
  return { mode, excludedCompanyIds };
}

/** How often an open run log or provider trace publishes its pending bytes to the object store. */
export const DEFAULT_OBJECT_JOURNAL_FLUSH_MS = 1_000;
const MAX_OBJECT_JOURNAL_FLUSH_MS = 30_000;

export function loadObjectJournalFlushMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.PAPERCLIP_OBJECT_JOURNAL_FLUSH_MS;
  if (raw === undefined) return DEFAULT_OBJECT_JOURNAL_FLUSH_MS;
  const ms = /^\d+$/.test(raw.trim()) ? Number(raw.trim()) : Number.NaN;
  if (!Number.isSafeInteger(ms) || ms < DEFAULT_OBJECT_JOURNAL_FLUSH_MS || ms > MAX_OBJECT_JOURNAL_FLUSH_MS) {
    throw new Error(`PAPERCLIP_OBJECT_JOURNAL_FLUSH_MS must be a whole number of milliseconds from ${DEFAULT_OBJECT_JOURNAL_FLUSH_MS} to ${MAX_OBJECT_JOURNAL_FLUSH_MS}`);
  }
  return ms;
}

export interface StorageConfig {
  storageProvider: StorageProvider;
  storageLocalDiskBaseDir: string;
  storageS3Bucket: string;
  storageS3Region: string;
  storageS3Endpoint: string | undefined;
  storageS3Prefix: string;
  storageS3ForcePathStyle: boolean;
}

export function loadStorageConfig(
  fileConfig: PaperclipConfig | null = readConfigFile(),
  env: NodeJS.ProcessEnv = process.env,
): StorageConfig {
  const storage = fileConfig?.storage;
  const selected = env.PAPERCLIP_STORAGE_PROVIDER;
  const provider =
    selected && STORAGE_PROVIDERS.includes(selected as StorageProvider)
      ? (selected as StorageProvider)
      : null;
  return {
    storageProvider: provider ?? storage?.provider ?? "local_disk",
    storageLocalDiskBaseDir: resolveHomeAwarePath(
      env.PAPERCLIP_STORAGE_LOCAL_DIR ?? storage?.localDisk?.baseDir ?? resolveDefaultStorageDir(),
    ),
    storageS3Bucket: env.PAPERCLIP_STORAGE_S3_BUCKET ?? storage?.s3?.bucket ?? "paperclip",
    storageS3Region: env.PAPERCLIP_STORAGE_S3_REGION ?? storage?.s3?.region ?? "us-east-1",
    storageS3Endpoint: env.PAPERCLIP_STORAGE_S3_ENDPOINT ?? storage?.s3?.endpoint ?? undefined,
    storageS3Prefix: env.PAPERCLIP_STORAGE_S3_PREFIX ?? storage?.s3?.prefix ?? "",
    storageS3ForcePathStyle:
      env.PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE !== undefined
        ? env.PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE === "true"
        : (storage?.s3?.forcePathStyle ?? false),
  };
}
