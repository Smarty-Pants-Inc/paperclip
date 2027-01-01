import { z } from "zod";
import { STORAGE_PROVIDERS, type PaperclipConfig, type StorageProvider } from "@paperclipai/shared";
import { readConfigFile } from "../config-file.js";
import { resolveDefaultStorageDir, resolveHomeAwarePath } from "../home-paths.js";

export interface RemoteWorkspaceSnapshotRetentionConfig {
  mode: "on" | "dry-run" | "off";
  excludedCompanyIds: string[];
  /** How long the save writer keeps a save that a newer save has just replaced. */
  supersededGraceMs: number;
}

const DEFAULT_SUPERSEDED_SNAPSHOT_GRACE_HOURS = 7 * 24;
const MIN_SUPERSEDED_SNAPSHOT_GRACE_HOURS = 24;

/** The setting can only shorten the default seven days, never keep paid storage longer. */
export function loadSupersededSnapshotGraceMs(env: NodeJS.ProcessEnv = process.env) {
  const raw = env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_SUPERSEDED_GRACE_HOURS;
  if (raw === undefined) return DEFAULT_SUPERSEDED_SNAPSHOT_GRACE_HOURS * 3_600_000;
  const hours = /^\d+$/.test(raw.trim()) ? Number(raw.trim()) : Number.NaN;
  if (!Number.isSafeInteger(hours) || hours < MIN_SUPERSEDED_SNAPSHOT_GRACE_HOURS || hours > DEFAULT_SUPERSEDED_SNAPSHOT_GRACE_HOURS) {
    throw new Error(`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_SUPERSEDED_GRACE_HOURS must be a whole number of hours from ${MIN_SUPERSEDED_SNAPSHOT_GRACE_HOURS} to ${DEFAULT_SUPERSEDED_SNAPSHOT_GRACE_HOURS}`);
  }
  return hours * 3_600_000;
}

export function loadRemoteWorkspaceSnapshotRetention(env: NodeJS.ProcessEnv = process.env): RemoteWorkspaceSnapshotRetentionConfig {
  const mode = env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION?.trim() ?? "off";
  if (mode !== "on" && mode !== "dry-run" && mode !== "off") {
    throw new Error("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION must be on, dry-run, or off");
  }
  const list = env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES;
  const excludedCompanyIds = list === undefined ? [] : [...new Set(list.split(",").map(id => id.trim().toLowerCase()))];
  if (excludedCompanyIds.some(id => !z.guid().safeParse(id).success)) {
    throw new Error("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES must be comma-separated company UUIDs");
  }
  return { mode, excludedCompanyIds, supersededGraceMs: loadSupersededSnapshotGraceMs(env) };
}

/** Server-only opt-in for the save at the ordinary end of a run. See doc/workspace-storage.md before enabling it. */
export function loadRemoteWorkspaceSnapshotCompression(env: NodeJS.ProcessEnv = process.env): boolean {
  const value = env.PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION;
  if (value === undefined || value === "off") return false;
  if (value === "on") return true;
  throw new Error("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION must be on or off");
}

/**
 * Server-only opt-in for folders that the agent's computer sends into the store itself. See doc/workspace-storage.md.
 * Both lists must name what they mean, and both are empty at first: a company that isn't named, and a store that isn't
 * named, keep the way through the server. So a move to another store closes the direct way until somebody names that store.
 */
export interface DirectWorkspaceSaveConfig {
  companyIds: string[];
  /** `<host>/<bucket>`, as the provider names itself. */
  stores: string[];
  /** Only an archive above this size goes directly. */
  minBytes: number;
  /** A file above this size goes in parts of this size. No store takes more than 5 GB in one request. */
  partBytes: number;
}

const DIRECT_SAVE = "PAPERCLIP_REMOTE_WORKSPACE_DIRECT_SAVE";

export function loadDirectWorkspaceSaves(env: NodeJS.ProcessEnv = process.env): DirectWorkspaceSaveConfig {
  const list = (name: string) => {
    const value = env[`${DIRECT_SAVE}_${name}`];
    return value === undefined || !value.trim() ? [] : [...new Set(value.split(",").map(entry => entry.trim().toLowerCase()))];
  };
  const bytes = (name: string, standard: number, least: number, most: number) => {
    const value = env[`${DIRECT_SAVE}_${name}`];
    if (value === undefined) return standard;
    const count = /^\d+$/.test(value.trim()) ? Number(value.trim()) : Number.NaN;
    if (!Number.isSafeInteger(count) || count < least || count > most) throw new Error(`${DIRECT_SAVE}_${name} must be a whole number from ${least} to ${most}`);
    return count;
  };
  const companyIds = list("COMPANIES"), stores = list("STORES");
  if (companyIds.some(id => !z.guid().safeParse(id).success)) throw new Error(`${DIRECT_SAVE}_COMPANIES must be comma-separated company UUIDs`);
  if (stores.some(store => !/^[a-z0-9.-]+(?::\d{1,5})?\/[a-z0-9.-]+$/.test(store))) throw new Error(`${DIRECT_SAVE}_STORES must be comma-separated <host>/<bucket> names`);
  return { companyIds, stores, minBytes: bytes("MIN_BYTES", 100_000_000, 0, Number.MAX_SAFE_INTEGER),
    partBytes: bytes("PART_BYTES", 5_000_000_000, 5 * 1024 * 1024, 5_000_000_000) };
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
