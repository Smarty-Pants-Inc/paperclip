import { lstat, opendir } from "node:fs/promises";
import { join, resolve } from "node:path";
import { ListObjectVersionsCommand, S3Client } from "@aws-sdk/client-s3";
import { resolvePaperclipInstanceRoot } from "../../src/home-paths.js";
import { loadStorageConfig } from "../../src/storage/config.js";
import { type Report, type Group, opaque, uuid } from "./report.js";
import type { Links } from "./scope.js";

function safe(key: string) {
  if (key.includes("\\") || key.split("/").some(p => !p || p === "." || p === "..")) throw new Error("invalid path");
  return key;
}

// Only generated identifiers and fixed parts of the storage protocol may be
// shown literally. In particular the standard asset key ends in UUID-filename.
function objectId(key: string) {
  const fixed = /^(?:native-harness-backups|native-provider-artifacts|workspace-recovery|conversations|workspace-snapshots|runner-checkpoints|run-event-copies|sealed|run-logs|provider-traces|segments-v1|native|rehydration|objects|head\.json)$/;
  return key.split("/").every(part => fixed.test(part) || /^[a-f0-9-]{32,}(?:\.(?:ndjson|archive|pcws|pcpa|pchn|jsonl\.gz\.sealed))?$/.test(part))
    ? key : opaque(key);
}

type Emit = (key: string, bytes: number, time: string, state: string, version: string | null) => void;
async function directory(path: string) {
  const info = await lstat(path);
  if (!info.isDirectory()) throw new Error("not a real directory");
}
async function optionalStat(path: string) {
  try { return await lstat(path); }
  catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    return null;
  }
}

// No reads of file contents, no following symlinks, even in intermediate
// components. Absent optional keys are normal; a missing mounted store isn't.
async function disk(root: string, key: string, prefix: boolean, emit: Emit) {
  const parts = safe(key).split("/");
  let current = root;
  for (const part of parts.slice(0, -1)) {
    current = join(current, part);
    const parent = await optionalStat(current);
    if (!parent) return;
    if (!parent.isDirectory()) throw new Error("invalid parent");
  }
  async function walk(relative: string, top: boolean) {
    const path = join(root, relative);
    const info = top ? await optionalStat(path) : await lstat(path);
    if (!info) return;
    if (top && prefix !== info.isDirectory()) throw new Error("unexpected key type");
    if (info.isFile()) emit(relative, info.size, info.mtime.toISOString(), "current", null);
    else if (info.isDirectory()) {
      for await (const entry of await opendir(path)) await walk(join(relative, entry.name), false);
    } else throw new Error("unsafe directory entry");
  }
  await walk(key, true);
}

type Bucket = { client: S3Client; bucket: string; prefix: string };
async function versions(store: Bucket, key: string, prefix: boolean, emit: Emit) {
  const { client, bucket, prefix: base } = store;
  const Prefix = base + safe(key) + (prefix ? "/" : "");
  const cursors = new Set<string>();
  let KeyMarker: string | undefined, VersionIdMarker: string | undefined;
  for (;;) {
    // S3 also returns the null version of unversioned objects. A denial is
    // never permission to fall back to a listing of only the live objects.
    const page = await client.send(new ListObjectVersionsCommand({
      Bucket: bucket, Prefix, KeyMarker, VersionIdMarker, MaxKeys: 100,
    }), { abortSignal: AbortSignal.timeout(15_000) });
    if (typeof page.IsTruncated !== "boolean") throw new Error("invalid listing");
    for (const [items, marker] of [[page.Versions, false], [page.DeleteMarkers, true]] as const) {
      for (const item of items ?? []) {
        if (!item.Key?.startsWith(Prefix) || !item.VersionId || !item.LastModified || typeof item.IsLatest !== "boolean") {
          throw new Error("invalid metadata");
        }
        if (!prefix && item.Key !== Prefix) continue;
        const bytes = marker ? 0 : "Size" in item ? item.Size : undefined;
        if (typeof bytes !== "number") throw new Error("missing object size");
        const state = (item.IsLatest ? "current" : "older") + (marker ? " delete mark" : "");
        emit(item.Key.slice(base.length), bytes, item.LastModified.toISOString(), state, opaque(item.VersionId));
      }
    }
    if (!page.IsTruncated) return;
    KeyMarker = page.NextKeyMarker;
    VersionIdMarker = page.NextVersionIdMarker;
    const cursor = JSON.stringify([KeyMarker, VersionIdMarker]);
    if (!KeyMarker?.startsWith(Prefix) || !VersionIdMarker || cursors.has(cursor)) throw new Error("invalid cursor");
    cursors.add(cursor);
  }
}

export async function collectFiles(report: Report, groups: Links[]) {
  report.step = "storage configuration";
  const config = loadStorageConfig();
  const env = process.env;
  const company = report.target.company;
  if (env.PAPERCLIP_STORAGE_PROVIDER && env.PAPERCLIP_STORAGE_PROVIDER !== config.storageProvider) throw new Error("invalid store");
  const data = resolve(resolvePaperclipInstanceRoot(), "data");
  const sessions = resolve(env.PAPERCLIP_RUNNER_STATE_DIR ?? join(data, "../runtime/paperclip-runner/durable-sessions"));
  const base = config.storageS3Prefix.trim().replace(/^\/+|\/+$/g, "");
  const bucket: Bucket | null = config.storageProvider === "s3" ? {
    client: new S3Client({ endpoint: config.storageS3Endpoint, region: config.storageS3Region, forcePathStyle: config.storageS3ForcePathStyle }),
    bucket: config.storageS3Bucket, prefix: base ? base + "/" : "",
  } : null;
  const mirror: Bucket | null = env.RUN_LOG_S3_BUCKET?.trim() ? {
    client: new S3Client({ endpoint: env.RUN_LOG_S3_ENDPOINT || undefined, region: env.RUN_LOG_S3_REGION || "us-east-1",
      forcePathStyle: (env.RUN_LOG_S3_FORCE_PATH_STYLE ?? "true") === "true" }),
    bucket: env.RUN_LOG_S3_BUCKET.trim(), prefix: (env.RUN_LOG_S3_PREFIX?.trim() || "run-logs").replace(/\/+$/, "") + "/",
  } : null;
  function emit(group: Group, source: string, server: boolean): Emit {
    return (key, bytes, time, state, version) => {
      const part = source === "durable-sessions"
        ? key.includes("/failover-backups/") ? "failover-backups"
          : /\/(runner|control-plane)\//.test(key) ? "runner journal" : source
        : source;
      // A shared prefix can contain receipts from both groups. A receipt
      // determines the owner of its own key, not of the rest of the prefix.
      const owner = server ? group : report.saves.get(key) ?? group;
      report.add(owner, { place: server ? "server" : "store", source: part, id: server ? opaque(key) : objectId(key),
        bytes, time, state, version });
    };
  }
  try {
    for (const links of groups) {
      const group = links.group;
      const requests = new Set<string>();
      async function store(key: string, prefix = false) {
        report.step = "object store";
        if (!key.startsWith(company + "/") && !key.startsWith("run-logs/") && !key.startsWith("provider-traces/")) {
          throw new Error("invalid company");
        }
        const request = key + (prefix ? "/" : "");
        if (requests.has(request)) return;
        requests.add(request);
        const output = emit(group, config.storageProvider, false);
        if (bucket) await versions(bucket, key, prefix, output);
        else {
          await directory(config.storageLocalDiskBaseDir);
          await disk(config.storageLocalDiskBaseDir, key, prefix, output);
        }
      }
      for (const provider of links.get("provider")) if (provider !== config.storageProvider) {
        report.step = "unconfigured asset store";
        throw new Error("unconfigured store");
      }
      for (const key of links.get("object")) {
        if (!key.startsWith(company + "/")) throw new Error("invalid company");
        await store(key);
      }
      for (const run of links.get("run")) {
        await store(`${company}/workspace-recovery/conversations/${run}`);
        await store(`${company}/run-event-copies/sealed/${run}`, true);
        await store(`${company}/runner-checkpoints/${run}`, true);
        await store(`provider-traces/segments-v1/${company}/${run}`, true);
      }
      for (const workspace of new Set([...links.get("workspace"), ...links.get("snapshotWorkspace")])) {
        if (!uuid.test(workspace)) throw new Error("invalid workspace");
        await store(`${company}/workspace-snapshots/${workspace}`, true);
        await store(`${company}/git-restore-points/${workspace}`, true);
      }
      for (const artifact of links.get("artifact")) await store(`${company}/native-provider-artifacts/${artifact}`, true);
      for (const scope of new Set([...links.get("scope"), ...links.get("legacyScope")])) {
        if (!/^[a-f0-9]{64}$/.test(scope)) throw new Error("invalid scope");
        if (links.get("scope").includes(scope)) await store(`${company}/native-harness-backups/${scope}`, true);
        report.step = "durable-sessions";
        const output = emit(group, report.step, true);
        if (await optionalStat(sessions)) {
          await directory(sessions);
          await disk(sessions, scope, true, output);
          const quarantine = join(sessions, "quarantine");
          if (await optionalStat(quarantine)) {
            await directory(quarantine);
            for await (const entry of await opendir(quarantine)) {
              if (entry.name.startsWith(scope + ".")) await disk(sessions, "quarantine/" + entry.name, true, output);
            }
          }
        } else if (env.PAPERCLIP_RUNNER_STATE_DIR) throw new Error("missing state mount");
      }
      report.step = "provider traces";
      if (env.PROVIDER_TRACE_BASE_PATH && links.get("trace").length) await directory(env.PROVIDER_TRACE_BASE_PATH);
      for (const ref of links.get("trace")) {
        const path = ref.replace(/^s3-(segments|import)-v1:/, "").split("/");
        const name = path.pop()!;
        if (!/^[a-f0-9-]+\.ndjson$/.test(name) ||
          (path.length && (path.length !== 2 || path[0] !== company || !links.get("run").includes(path[1]!)))) {
          throw new Error("invalid trace ref");
        }
        for (const suffix of ["", ".rehydration"]) {
          await disk(env.PROVIDER_TRACE_BASE_PATH ?? join(data, "provider-traces"), name + suffix, false, emit(group, "provider traces", true));
        }
      }
      report.step = "workspace operation logs";
      if (env.WORKSPACE_OPERATION_LOG_BASE_PATH && links.get("operationLog").length) await directory(env.WORKSPACE_OPERATION_LOG_BASE_PATH);
      for (const ref of links.get("operationLog")) {
        if (!ref.startsWith(company + "/")) throw new Error("invalid log");
        await disk(env.WORKSPACE_OPERATION_LOG_BASE_PATH ?? join(data, "workspace-operation-logs"), ref, false, emit(group, report.step, true));
      }
      const logs = new Set(links.get("log").map(k => k.replace(/\.(ndjson|archive)$/, "")));
      report.step = "run logs";
      if (env.RUN_LOG_BASE_PATH && logs.size) await directory(env.RUN_LOG_BASE_PATH);
      for (const ref of logs) {
        report.step = "run logs";
        if (!ref.startsWith(company + "/") || ![2, 3].includes(ref.split("/").length)) throw new Error("invalid log");
        await disk(env.RUN_LOG_BASE_PATH ?? join(data, "run-logs"), ref + ".ndjson", false, emit(group, report.step, true));
        if (mirror) await versions(mirror, ref + ".ndjson", false, emit(group, "run log mirror", false));
        await store("run-logs/" + ref + ".ndjson");
        for (const suffix of ["", ".archive"]) await store("run-logs/segments-v1/" + ref + suffix, true);
      }
    }
  } finally {
    bucket?.client.destroy();
    mirror?.client.destroy();
  }
}
