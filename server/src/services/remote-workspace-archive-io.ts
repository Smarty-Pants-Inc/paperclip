import { open } from "node:fs/promises";

export const WORKSPACE_ARCHIVE_IO_BUFFER_BYTES = 1024 * 1024;
export const REMOTE_WORKSPACE_CAPTURE_TRANSFER_MISMATCH = "remote_workspace_capture_transfer_mismatch";

/** `PCWS1\n`, list length (4 bytes), list, then every file's bytes in the list's order. */
export const WORKSPACE_ARCHIVE_FORMAT = "paperclip.remote-workspace-archive.v1";

/**
 * The same archive with each ordinary file compressed on its own:
 *
 *   `PCWS2\n`, list length (4), list, expanded size of all files (8), one row for each file (7), stored files
 *
 * The list is byte for byte the list of the uncompressed archive of the same tree, so it has the same digest: it
 * describes the expanded files only. A row says how its file is stored (0 as it is, 1 raw deflate) and its stored
 * length (6 bytes). Git packs and loose objects, and a file whose first MiB does not shrink, are stored as they are.
 * A larger file can start well and shrink no further, so a stored length can pass the file's own by about 0.03%.
 * Numbers are big-endian. The rows are not part of the list's digest: a wrong row can only make a file fail its own hash.
 */
export const COMPRESSED_WORKSPACE_ARCHIVE_FORMAT = "paperclip.remote-workspace-archive.v2";

/**
 * An archive that needs another one, its base, or that was rebuilt from the two:
 *
 *   `PCWS3\n`, list length (4), list, expanded size of all files (8), one row for each file (7), length of the notes (4),
 *   notes, stored files
 *
 * The list is again the full list of the tree, so its digest is the one that a whole archive of that tree has. A row can
 * also say 2, with the length 0: the file is not here, and the base has the same bytes at the same path. The notes are
 * JSON. `base` names the base and the digest of its list; it is null once the archive is rebuilt, and then every file is
 * here. `git` has the number and one digest of all object names in each repository, unreachable ones included.
 */
export const DELTA_WORKSPACE_ARCHIVE_FORMAT = "paperclip.remote-workspace-archive.v3";

/**
 * The largest expanded size of a compressed archive that the server stores. Such an archive can expand to a
 * thousand times its own size, on a disk the server keeps other work on. The first format has no such limit.
 */
export const COMPRESSED_WORKSPACE_ARCHIVE_MAX_EXPANDED_BYTES = 32 * 1024 ** 3;

/** Inclusive writer threshold, in the same expanded bytes as the upload limit above. */
export const COMPRESSED_WORKSPACE_ARCHIVE_MIN_EXPANDED_BYTES = 64 * 1024 ** 2;

export const WORKSPACE_ARCHIVE_HEAD_BYTES = 10;
export const COMPRESSED_ARCHIVE_TOTAL_BYTES = 8;
export const COMPRESSED_ARCHIVE_ROW_BYTES = 7;

export const DELTA_ARCHIVE_NOTES_LENGTH_BYTES = 4;
export const DELTA_ARCHIVE_MAX_NOTES_BYTES = 1024 * 1024;
export type WorkspaceArchiveFormat = typeof WORKSPACE_ARCHIVE_FORMAT | typeof COMPRESSED_WORKSPACE_ARCHIVE_FORMAT | typeof DELTA_WORKSPACE_ARCHIVE_FORMAT;

/** The format an archive's first bytes name, or null when they name none. */
export function workspaceArchiveFormat(head: Buffer): WorkspaceArchiveFormat | null {
  const magic = head.subarray(0, 6).toString("latin1");
  return magic === "PCWS1\n" ? WORKSPACE_ARCHIVE_FORMAT : magic === "PCWS2\n" ? COMPRESSED_WORKSPACE_ARCHIVE_FORMAT
    : magic === "PCWS3\n" ? DELTA_WORKSPACE_ARCHIVE_FORMAT : null;
}

/**
 * The size an archive has when every file is stored as it is. Limits and time budgets count this size, so a
 * workspace gets the same answer in every format. A restore checks the recorded total against the list.
 */
export async function expandedWorkspaceArchiveBytes(archiveBytes: number,
  read: (start: number, length: number) => Promise<Buffer>): Promise<number> {
  const head = await read(0, WORKSPACE_ARCHIVE_HEAD_BYTES);
  const format = workspaceArchiveFormat(head);
  if (format !== COMPRESSED_WORKSPACE_ARCHIVE_FORMAT && format !== DELTA_WORKSPACE_ARCHIVE_FORMAT) return archiveBytes;
  const listEnd = WORKSPACE_ARCHIVE_HEAD_BYTES + head.readUInt32BE(6);
  const total = await read(listEnd, COMPRESSED_ARCHIVE_TOTAL_BYTES);
  const expanded = total.length === COMPRESSED_ARCHIVE_TOTAL_BYTES ? listEnd + Number(total.readBigUInt64BE()) : Number.NaN;
  if (!Number.isSafeInteger(expanded)) throw new Error("remote_workspace_archive_size_mismatch");
  return expanded;
}

/** The two facts a sender needs about an archive file on the server's disk. */
export async function inspectWorkspaceArchiveFile(archivePath: string) {
  const handle = await open(archivePath, "r");
  try {
    const { size } = await handle.stat();
    const read = async (start: number, length: number) => {
      const bytes = Buffer.alloc(length);
      return bytes.subarray(0, (await handle.read(bytes, 0, length, start)).bytesRead);
    };
    return { byteSize: size, format: workspaceArchiveFormat(await read(0, WORKSPACE_ARCHIVE_HEAD_BYTES)),
      expandedBytes: await expandedWorkspaceArchiveBytes(size, read) };
  } finally { await handle.close(); }
}

/** The work's answer, or the signal's reason as soon as that comes. Work that takes no signal goes on, and nobody hears of it. */
export function untilAborted<T>(work: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return work;
  if (signal.aborted) { work.catch(() => undefined); return Promise.reject(signal.reason); }
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    work.then(value => { signal.removeEventListener("abort", abort); resolve(value); },
      error => { signal.removeEventListener("abort", abort); reject(error); });
  });
}
