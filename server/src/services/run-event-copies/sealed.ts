import { createHash } from "node:crypto";
import { pipeline, type Readable } from "node:stream";
import { newFileKey, sealedHeaderBytes, startOpen, startSeal, unwrapFileKey, wrapFileKey, type FileCipher } from "../sealed-file.fork.js";
import { RunEventCopyError, type RunEventCopyRun } from "./lines.js";

export const sealedFolder = (run: RunEventCopyRun) => `${run.companyId}/run-event-copies/sealed/${run.runId}/`;

export function validFileName(run: RunEventCopyRun, name: string) {
  const folder = sealedFolder(run);
  return name.startsWith(folder) && /^\d+-[a-f0-9-]+\.jsonl\.gz\.sealed$/.test(name.slice(folder.length));
}

function associatedData(run: RunEventCopyRun, name: string) {
  if (!validFileName(run, name)) throw new RunEventCopyError("copy_address_changed");
  const aad = Buffer.from([run.companyId, run.runId, name].join("/"));
  return { aad, binding: createHash("sha256").update(aad).digest() };
}

export function sealEvents(run: RunEventCopyRun, name: string, master: FileCipher) {
  const { aad, binding } = associatedData(run, name);
  const key = newFileKey();
  try {
    return { ...startSeal(key, aad), wrappedKey: wrapFileKey(key, binding, master) };
  } finally { key.fill(0); }
}

// The spool is anonymous, closed for writing, and contains only ciphertext.
// Authenticate the complete download before any decompression or use of a
// row. A second pass can then stream from the same descriptor without ever
// materializing an unsealed file. Key buffers do not cross an await.
export async function openEvents(run: RunEventCopyRun, name: string, wrappedKey: Record<string, unknown>,
  spool: { header(size: number): Promise<Buffer>; body(offset: number): Readable }, master?: FileCipher) {
  const { aad, binding } = associatedData(run, name);
  try {
    const header = await spool.header(sealedHeaderBytes);
    const open = () => {
      const key = unwrapFileKey(wrappedKey, binding, master);
      if (!key) throw new RunEventCopyError("file_unreadable");
      try {
        const decipher = startOpen(key, aad, header);
        return pipeline(spool.body(sealedHeaderBytes), decipher, () => {});
      } finally { key.fill(0); }
    };
    const sum = createHash("sha256");
    for await (const chunk of open()) sum.update(chunk);
    return { wrappedKey, body: open, gzipSha256: sum.digest("hex") };
  } catch {
    // Do not propagate storage content, cryptographic errors or fingerprints.
    throw new RunEventCopyError("file_unreadable");
  }
}
