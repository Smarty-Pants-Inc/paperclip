import { GetObjectCommand, ListObjectsV2Command, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { pipeline } from "node:stream/promises";
import type { Readable } from "node:stream";
import type { Db } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import type { FileCipher } from "../sealed-file.fork.js";
import { loadConfig } from "../../config.js";
import { createStorageServiceFromConfig } from "../../storage/index.js";
import { normalizePrefix } from "../../storage/s3-provider.js";
import { privateCopy } from "./file.js";
import { openEvents, sealEvents } from "./sealed.js";
import type { RunEventCopyRun } from "./lines.js";
import { RunEventCopyError } from "./lines.js";

export type Download = Awaited<ReturnType<CopyStore["download"]>>;
export type CopyStore = ReturnType<typeof openCopyStore>;

// An event copy cannot vouch for the key that made it. Check the newest
// server-sealed checkpoint header, never an older value that happens to
// open. Keep the verified cipher for the whole command, even if the key
// file is replaced in the meantime. Neither error messages nor plaintext
// from the local provider should reach the command output.
export async function openCommandStore(db: Db) {
  const config = loadConfig();
  process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE ??= config.secretsMasterKeyFilePath;
  let master: FileCipher;
  try { master = createLocalEncryptedCipher("read", { readOnly: true }); }
  catch { throw new RunEventCopyError("master_key_unavailable"); }
  const [proof] = await db.execute<{ material: Record<string, unknown> }>(sql`
    select material from (
      select material from native_runner_checkpoints where part='header'
      order by updated_at desc, run_id desc offset 0
    ) headers where material->>'scheme'='local_encrypted_v1' limit 1`);
  if (!proof) throw new RunEventCopyError("master_key_proof_missing");
  try { master.decryptBytes(proof.material).fill(0); }
  catch { throw new RunEventCopyError("master_key_unverified"); }
  return openCopyStore(master, config);
}

/** One request per operation. In particular, neither a multipart helper nor putFile's failure cleanup
 * may touch these files. An ambiguous response leaves discovery to the next invocation. */
export function openCopyStore(master?: FileCipher, config = loadConfig()) {
  const id = createStorageServiceFromConfig(config).objectStoreId;
  if (config.storageProvider !== "s3" || !id) throw new RunEventCopyError("store_unsupported");
  const Bucket = config.storageS3Bucket.trim();
  const prefix = normalizePrefix(config.storageS3Prefix);
  const key = (name: string) => prefix ? `${prefix}/${name}` : name;
  const client = new S3Client({ region: config.storageS3Region.trim(), endpoint: config.storageS3Endpoint,
    forcePathStyle: config.storageS3ForcePathStyle, maxAttempts: 1, requestChecksumCalculation: "WHEN_REQUIRED" });
  return {
    id,
    close: () => client.destroy(),
    seal(run: RunEventCopyRun, name: string) {
      if (!master) throw new RunEventCopyError("master_key_unverified");
      return sealEvents(run, name, master);
    },
    async any(companyId: string, abortSignal: AbortSignal) {
      const Prefix = key(`${companyId}/run-event-copies/`);
      const page = await client.send(new ListObjectsV2Command({ Bucket, Prefix, MaxKeys: 1 }), { abortSignal });
      if (page.Contents?.length) return true;
      if (page.IsTruncated !== false || (page.KeyCount ?? 0) !== 0) throw new RunEventCopyError("listing_incomplete");
      return false;
    },
    async list(folder: string, abortSignal: AbortSignal) {
      const names = new Set<string>(), tokens = new Set<string>();
      const Prefix = key(folder);
      let token: string | undefined;
      for (;;) {
        const page = await client.send(new ListObjectsV2Command({ Bucket, Prefix, ContinuationToken: token }), { abortSignal })
          .catch(() => { throw new RunEventCopyError("listing_failed"); });
        const invalid = new RunEventCopyError("listing_incomplete");
        const objects = page.Contents ?? [];
        if (typeof page.IsTruncated !== "boolean" || (page.KeyCount !== undefined && page.KeyCount !== objects.length)) throw invalid;
        for (const { Key } of objects) {
          if (!Key?.startsWith(Prefix)) throw invalid;
          names.add(Key.slice(Prefix.length - folder.length));
        }
        if (!page.IsTruncated) return names;
        token = page.NextContinuationToken;
        if (!token || tokens.has(token)) throw invalid;
        tokens.add(token);
      }
    },
    async download(run: RunEventCopyRun, name: string, wrappedKey: Record<string, unknown>, abortSignal: AbortSignal) {
      const file = await privateCopy();
      try {
        const result = await client.send(new GetObjectCommand({ Bucket, Key: key(name) }), { abortSignal });
        if (!result.Body) throw new RunEventCopyError("download_missing");
        await pipeline(result.Body as Readable, file.sink, { signal: abortSignal });
        const bytes = await file.size();
        if (bytes !== result.ContentLength) throw new RunEventCopyError("download_incomplete");
        const opened = await openEvents(run, name, wrappedKey, {
          header: file.header, body: offset => file.body(bytes, offset),
        }, master);
        return { name, bytes, ...opened, close: file.close };
      } catch (error) {
        await file.close();
        throw error instanceof RunEventCopyError ? error : new RunEventCopyError("download_failed");
      }
    },
    async upload(name: string, Body: Readable, ContentLength: number, abortSignal: AbortSignal) {
      try {
        abortSignal.throwIfAborted();
        await client.send(new PutObjectCommand({ Bucket, Key: key(name), Body, ContentLength,
          ContentType: "application/octet-stream" }), { abortSignal });
      } catch {
        throw new RunEventCopyError(abortSignal.aborted ? "upload_expired" : "upload_failed");
      } finally { Body.destroy(); }
    },
  };
}
