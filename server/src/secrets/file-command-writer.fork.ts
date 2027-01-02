import type { Db } from "@paperclipai/db";
import { copyLocalEncryptedCipherKey, createLocalEncryptedCipher, masterKeyId } from "./local-encrypted-provider.js";
import { assertServersWriteWith, writingKey } from "./master-key-change.fork.js";

// Read-only keys can open yesterday's data but must not authorize new
// files. Check once per invocation, before even a listing or a copy note.
// Do not propagate provider diagnostics, key IDs or server details.
export async function fileCommandWriter(db: Db, keyFile: string): Promise<
  | { reason: "master_key_unavailable" | "master_key_unverified" | "server_key_mismatch" }
  | { reason?: never; cipher: ReturnType<typeof createLocalEncryptedCipher>; servers: Awaited<ReturnType<typeof assertServersWriteWith>> }
> {
  process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE ??= keyFile;
  let cipher;
  try { cipher = createLocalEncryptedCipher("read", { readOnly: true }); }
  catch { return { reason: "master_key_unavailable" } as const; }

  let writing;
  try {
    const current = await writingKey(db);
    writing = current.writing;
    // The file could have changed between opening the cipher and checking
    // the registry. Pin the writer we actually verified for this batch.
    const key = copyLocalEncryptedCipherKey(cipher);
    try {
      if (!key || current.record.retiredAt || masterKeyId(key) !== writing) {
        return { reason: "master_key_unverified" } as const;
      }
    } finally { key?.fill(0); }
  } catch { return { reason: "master_key_unverified" } as const; }

  try {
    const servers = await assertServersWriteWith(db, writing);
    return { cipher, servers } as const;
  } catch { return { reason: "server_key_mismatch" } as const; }
}
