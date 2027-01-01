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

/** Whether saves may leave out what the folder's last whole save has. See doc/workspace-storage.md before turning it on. */
export interface WorkspaceDeltaSaveConfig {
  mode: "on" | "beside" | "off";
  companyIds: string[];
  /** `owner/name` in lower case, or `*`. */
  repositories: string[];
  /**
   * So many deltas may name one base, and it may be this old. Then the next save is whole. Never 48 hours or more: a replaced whole
   * save can be deleted from the store two days after it was replaced, and a delta must not be hung on one by then.
   */
  maxSaves: number;
  maxAgeMs: number;
  /** With `beside`: whether this server reads each pair back and compares it. */
  compares: boolean;
  /** So much a comparison may write to this server's disk, on average. After each one the next waits that long. */
  compareBytesPerSecond: number;
}

export function loadWorkspaceDeltaSaves(env: NodeJS.ProcessEnv = process.env): WorkspaceDeltaSaveConfig {
  const name = "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA", mode = env[name]?.trim() ?? "off";
  if (mode !== "on" && mode !== "beside" && mode !== "off") throw new Error(`${name} must be on, beside, or off`);
  const list = (key: string) => [...new Set((env[`${name}_${key}`] ?? "").split(",").map(item => item.trim().toLowerCase()).filter(Boolean))];
  const whole = (key: string, fallback: number, most: number) => {
    const raw = env[`${name}_${key}`]?.trim() ?? String(fallback);
    if (!/^[1-9]\d{0,3}$/.test(raw) || Number(raw) > most) throw new Error(`${name}_${key} must be a whole number from 1 to ${most}`);
    return Number(raw);
  };
  const companyIds = list("COMPANIES"), repositories = list("REPOSITORIES");
  if (companyIds.some(id => !z.guid().safeParse(id).success)) throw new Error(`${name}_COMPANIES must be comma-separated company UUIDs`);
  if (repositories.some(item => item !== "*" && !/^[^/\s]+\/[^/\s]+$/.test(item))) throw new Error(`${name}_REPOSITORIES must be comma-separated owner/name, or *`);
  const compares = env[`${name}_COMPARE`]?.trim() ?? "on";
  if (compares !== "on" && compares !== "off") throw new Error(`${name}_COMPARE must be on or off`);
  return { mode, companyIds, repositories, compares: compares === "on", compareBytesPerSecond: whole("COMPARE_MB_PER_SECOND", 10, 1_000) * 1_000_000,
    maxSaves: whole("MAX_SAVES", 10, 100), maxAgeMs: whole("MAX_HOURS", 24, 47) * 3_600_000 };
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
