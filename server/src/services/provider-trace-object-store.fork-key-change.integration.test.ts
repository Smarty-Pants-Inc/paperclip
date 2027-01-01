import { createHash, randomBytes } from "node:crypto";
import { appendFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { afterEach, expect, it, vi } from "vitest";
import { localEncryptedDerivationRoots, masterKeyId, setRetiredDerivationRoots } from "../secrets/local-encrypted-provider.js";
import type { StorageProvider } from "../storage/types.js";
import { createProviderTraceObjectStore } from "./provider-trace-object-store.js";

// Fork. Run traces are encrypted with a key made from the secrets master key and are never written again. They have to
// open during a key change, and after it, when the server no longer has the old key.
afterEach(() => { vi.unstubAllEnvs(); setRetiredDerivationRoots([]); });

/** The object store outside this process, in memory. */
function bucket(objects: Map<string, Buffer>): StorageProvider {
  const etag = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
  const refuse = (name: string) => Object.assign(new Error(name), { name });
  return {
    id: "s3",
    async getObject({ objectKey }) {
      const bytes = objects.get(objectKey);
      if (!bytes) throw refuse("NoSuchKey");
      return { stream: Readable.from([bytes]), etag: etag(bytes), contentLength: bytes.length };
    },
    async putObject() { throw new Error("not used"); },
    async putObjectConditional(input) {
      const old = objects.get(input.objectKey);
      if (input.ifNoneMatch ? old : !old || etag(old) !== input.ifMatch) throw refuse("PreconditionFailed");
      const bytes = Buffer.isBuffer(input.body) ? input.body : Buffer.concat(await Readable.from(input.body).toArray());
      objects.set(input.objectKey, Buffer.from(bytes));
      return { etag: etag(bytes) };
    },
    async headObject({ objectKey }) { return { exists: objects.has(objectKey) }; },
    async deleteObject({ objectKey }) { objects.delete(objectKey); },
    async listObjects({ prefix }) { return { keys: [...objects.keys()].filter((key) => key.startsWith(prefix)) }; },
  };
}

it("opens a trace from before a key change, during the change and after the old key has gone", async () => {
  const older = randomBytes(32), newer = randomBytes(32), objects = new Map<string, Buffer>();
  const use = (writes: Buffer, reads?: Buffer) => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", writes.toString("base64"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", reads?.toString("base64") ?? "");
  };
  const directory = await mkdtemp(join(tmpdir(), "trace-key-change-"));
  const write = async (file: string) => {
    const store = createProviderTraceObjectStore(bucket(objects)), ref = `s3-segments-v1:company/run/${file}.ndjson`, path = join(directory, file);
    await store.open(ref, path, async () => undefined);
    await appendFile(path, `{"made":"up ${file}"}\n`);
    await store.finish(ref);
    return ref;
  };
  // A new client each time: what an earlier one has read stays in memory.
  const read = async (ref: string) => (await createProviderTraceObjectStore(bucket(objects)).read(ref)).toString();
  try {
    use(older);
    const before = await write("aa");
    const kept = localEncryptedDerivationRoots().get(masterKeyId(older))!;
    use(newer, older);
    expect(await read(before)).toBe('{"made":"up aa"}\n');
    const after = await write("bb");
    use(newer);
    expect(await read(after)).toBe('{"made":"up bb"}\n');
    await expect(read(before)).rejects.toThrow();
    setRetiredDerivationRoots([kept]);
    expect(await read(before)).toBe('{"made":"up aa"}\n');
  } finally { await rm(directory, { recursive: true, force: true }); }
});
