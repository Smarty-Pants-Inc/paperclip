import { constants, createReadStream, createWriteStream } from "node:fs";
import { chmod, lstat, mkdir, open, readdir, readlink, symlink } from "node:fs/promises";
import { join, posix } from "node:path";
import { Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import tar from "tar-stream";
import { readNativeHarnessBackupSourceInput } from "./native-harness-backup-source.js";
import { noteWarmCloseFailure, type WarmCloseFailureCode } from "./warm-close-failure-names.fork.js";

export const MAX_NATIVE_HARNESS_BYTES = 4 * 1024 * 1024 * 1024;
export const MAX_NATIVE_HARNESS_OBJECT_BYTES = MAX_NATIVE_HARNESS_BYTES + 768 * 1024 * 1024;
export const MAX_NATIVE_HARNESS_ENTRIES = 100_000;
export const MAX_NATIVE_HARNESS_PATH_BYTES = 4096;
// PAX can store both a full path and a full symlink target for each entry.
// Two KiB also cover PAX framing, both headers and payload padding. The final
// two zero blocks terminate the archive. Keep this separate from content size.
export const MAX_NATIVE_HARNESS_TAR_OVERHEAD_BYTES = MAX_NATIVE_HARNESS_ENTRIES
  * (2 * MAX_NATIVE_HARNESS_PATH_BYTES + 2048) + 1024;
/** Fork: the report of a failed close names which of the many checks it was; the message is one for all. */
const fail = (code?: WarmCloseFailureCode) => noteWarmCloseFailure(new Error("native_harness_archive_invalid"), code ? { code } : {});
// Langfuse's Pi plug-in reads its secret from <Pi agent dir>/langfuse.json once at load; our Pi driver writes it right
// before Pi starts and removes it once Pi answers. A run killed inside that window leaves it (or its temp) on disk:
// it never enters a saved archive (rf-5, 2026-11-28).
const PI_LANGFUSE_SECRET_FILE = /(?:^|\/)pi-home\/agent\/langfuse\.json(?:\.[0-9a-f-]{36}\.tmp)?$/u;
export function nativeHarnessArchiveSizeLimit(contentBytes: number) {
  if (!Number.isSafeInteger(contentBytes) || contentBytes < 0 || contentBytes > MAX_NATIVE_HARNESS_BYTES) throw fail();
  return Math.min(MAX_NATIVE_HARNESS_OBJECT_BYTES, contentBytes + MAX_NATIVE_HARNESS_TAR_OVERHEAD_BYTES);
}
const safeName = (name: string) => name.length > 0 && Buffer.byteLength(name) <= MAX_NATIVE_HARNESS_PATH_BYTES && !name.includes("\\")
  && !/[\u0000-\u001f\u007f]/u.test(name) && !posix.isAbsolute(name)
  && name.split("/").every(part => part !== ".." && part !== "." && part !== "");

const safeLink = (name: string, target: string) => target.length > 0 && Buffer.byteLength(target) <= MAX_NATIVE_HARNESS_PATH_BYTES
  && !target.includes("\\") && !/[\u0000-\u001f\u007f]/u.test(target) && !posix.isAbsolute(target)
  && !["..", "."].includes(posix.normalize(posix.join(posix.dirname(name), target)))
  && !posix.normalize(posix.join(posix.dirname(name), target)).startsWith("../");
const validateLinks = (links: Map<string, string>) => {
  for (const [name, target] of links) {
    const resolved = posix.normalize(posix.join(posix.dirname(name), target)).split("/");
    for (let index = 1; index <= resolved.length; index++) {
      if (links.has(resolved.slice(0, index).join("/"))) throw fail("native_harness_archive_link_refused");
    }
  }
};
export const boundedNativeHarnessArchive = (limit = MAX_NATIVE_HARNESS_OBJECT_BYTES) => {
  let bytes = 0;
  return new Transform({ transform(chunk, _encoding, callback) {
    bytes += chunk.length;
    callback(bytes > limit ? fail("native_harness_archive_too_large") : null, chunk);
  } });
};

export async function captureNativeHarnessArchive(root: string, target: string, signal?: AbortSignal, maxArchiveBytes = MAX_NATIVE_HARNESS_OBJECT_BYTES,
  excludeRootEntries: readonly string[] = []) {
  if (excludeRootEntries.some(entry => entry !== "provider-artifacts")) throw fail();
  if (!Number.isSafeInteger(maxArchiveBytes) || maxArchiveBytes <= 0 || maxArchiveBytes > MAX_NATIVE_HARNESS_OBJECT_BYTES) throw fail();
  if (!(await readNativeHarnessBackupSourceInput(() => lstat(root))).isDirectory()) throw fail();
  const archive = tar.pack();
  let outputFailure: unknown;
  const output = pipeline(archive, boundedNativeHarnessArchive(maxArchiveBytes), createWriteStream(target, { flags: "wx", mode: 0o600 }), { signal });
  void output.catch(error => { outputFailure = error; });
  let count = 0, bytes = 0;
  const links = new Map<string, string>();
  const visit = async (relative: string): Promise<void> => {
    for (const name of (await readNativeHarnessBackupSourceInput(() => readdir(join(root, relative)))).sort()) {
      if (!relative && excludeRootEntries.includes(name)) continue;
      signal?.throwIfAborted();
      const entry = relative ? `${relative}/${name}` : name;
      if (!safeName(entry)) throw fail("native_harness_archive_path_refused");
      if (++count > MAX_NATIVE_HARNESS_ENTRIES) throw fail("native_harness_archive_too_many_files");
      const file = join(root, entry), stat = await readNativeHarnessBackupSourceInput(() => lstat(file));
      if (stat.isFile() && PI_LANGFUSE_SECRET_FILE.test(entry)) { count--; continue; }
      if (stat.isDirectory()) {
        await new Promise<void>((resolve, reject) => archive.entry({ name: entry, type: "directory", mode: stat.mode & 0o777 },
          error => error ? reject(error) : resolve()));
        await visit(entry);
      } else if (stat.isFile()) {
        bytes += stat.size;
        if (bytes > MAX_NATIVE_HARNESS_BYTES) throw fail("native_harness_archive_too_large");
        const handle = await readNativeHarnessBackupSourceInput(() => open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK));
        try {
          const before = await readNativeHarnessBackupSourceInput(() => handle.stat());
          if (!before.isFile() || before.ino !== stat.ino || before.dev !== stat.dev || before.size !== stat.size) throw fail("native_harness_archive_source_changed");
          const stream = archive.entry({ name: entry, size: stat.size, type: "file", mode: stat.mode & 0o777 });
          await pipeline(handle.createReadStream({ autoClose: false }), stream, { signal });
          const after = await readNativeHarnessBackupSourceInput(() => handle.stat());
          if (before.size !== after.size || before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs) throw fail("native_harness_archive_source_changed");
        } finally { await handle.close(); }
      } else if (stat.isSymbolicLink()) {
        const linkname = await readNativeHarnessBackupSourceInput(() => readlink(file));
        if (!safeLink(entry, linkname)) throw fail("native_harness_archive_link_refused");
        links.set(entry, linkname);
        await new Promise<void>((resolve, reject) => archive.entry({ name: entry, type: "symlink", linkname },
          error => error ? reject(error) : resolve()));
      } else throw fail("native_harness_archive_file_kind_refused");
    }
  };
  try { await visit(""); validateLinks(links); archive.finalize(); await output; }
  catch (error) {
    archive.destroy((outputFailure ?? error) as Error);
    await output.catch(() => undefined);
    throw outputFailure ?? error;
  }
}

/**
 * The per-entry rules every reader of a harness archive applies: safe unique
 * names within the entry and byte bounds, parent before child, only directory,
 * file and symlink entries, empty directory and link bodies, safe link targets,
 * a manifest, and no path through a link. Restore and the session export share
 * it; each reader keeps its own writes. Call `entry` for every header in order
 * before acting on it, and `finish` once the archive ends.
 */
export function nativeHarnessArchiveGuard() {
  const names = new Set<string>(), links = new Map<string, string>(), directoryNames = new Set<string>();
  let bytes = 0;
  return {
    entry(header: tar.Headers, signal?: AbortSignal) {
      signal?.throwIfAborted();
      const name = header.type === "directory" ? header.name.replace(/\/$/u, "") : header.name;
      if (!safeName(name) || names.has(name) || names.size >= MAX_NATIVE_HARNESS_ENTRIES
        || !["directory", "file", "symlink"].includes(header.type ?? "") || !Number.isSafeInteger(header.size ?? 0)
        || (header.size ?? 0) < 0 || (bytes += header.size ?? 0) > MAX_NATIVE_HARNESS_BYTES) throw fail();
      names.add(name);
      const parent = posix.dirname(name);
      if (parent !== "." && !directoryNames.has(parent)) throw fail();
      if (header.type === "directory") {
        if (header.size) throw fail();
        directoryNames.add(name);
      } else if (header.type === "symlink") {
        if (header.size || !header.linkname || !safeLink(name, header.linkname)) throw fail();
        links.set(name, header.linkname);
      }
      return name;
    },
    /** A directory or link entry carries no body. */
    async empty(body: AsyncIterable<unknown>) { for await (const _ of body) throw fail(); },
    finish() {
      if (!names.has("manifest.json")) throw fail();
      validateLinks(links);
    },
  };
}

export async function restoreNativeHarnessArchive(source: string, target: string, signal?: AbortSignal) {
  await mkdir(target, { mode: 0o700 });
  const archive = tar.extract(), guard = nativeHarnessArchiveGuard();
  const directories: Array<{ path: string; mode: number }> = [];
  archive.on("entry", (header, body, next) => {
    body.on("error", () => undefined);
    void (async () => {
      const name = guard.entry(header, signal);
      const file = join(target, name), mode = (header.mode ?? 0o600) & 0o777;
      if (header.type === "directory") {
        await mkdir(file, { mode: 0o700 }); directories.push({ path: file, mode });
        await guard.empty(body);
      } else if (header.type === "symlink") {
        await symlink(header.linkname!, file);
        await guard.empty(body);
      } else {
        await pipeline(body, createWriteStream(file, { flags: "wx", mode }), { signal });
        await chmod(file, mode);
      }
    })().then(() => next(), error => archive.destroy(error as Error));
  });
  await pipeline(createReadStream(source), boundedNativeHarnessArchive(), archive, { signal });
  guard.finish();
  for (const directory of directories.reverse()) await chmod(directory.path, directory.mode);
}
