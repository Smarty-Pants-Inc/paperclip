// test-budget:allow-standalone-db: fork-only cases (no database) kept out of the upstream storage suites so upstream syncs merge cleanly
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { StorageProvider } from "../../storage/types.js";
import { writeLostBoxCustody } from "./lost-box-custody.js";
import { publishLostBoxCustodyObjects } from "./lost-box-custody-object.js";
import { LOST_BOX_CUSTODY_PI_PART_BYTES, lostBoxCustodyCryptoFromConfig } from "./lost-box-custody-crypto.js";

/** An in-memory object store with the real conditional-put contract (If-None-Match '*' refuses an existing key, as S3 does); no delete is ever called. */
function objectStore(options: { conditional?: boolean; corruptRead?: (objectKey: string) => boolean } = {}) {
  const objects = new Map<string, Buffer>();
  const calls: string[] = [];
  const provider: StorageProvider = {
    id: "s3",
    async putObject() { throw new Error("unexpected unconditional write"); },
    ...(options.conditional === false ? {} : {
      async putObjectConditional(input) {
        calls.push(`put ${input.objectKey}`);
        if (input.ifNoneMatch && objects.has(input.objectKey)) throw Object.assign(new Error("conflict"), { name: "PreconditionFailed" });
        const bytes = Buffer.isBuffer(input.body) ? input.body : Buffer.concat(await (async () => { const parts: Buffer[] = []; for await (const part of input.body as AsyncIterable<Buffer>) parts.push(Buffer.from(part)); return parts; })());
        objects.set(input.objectKey, Buffer.from(bytes));
        return { etag: createHash("sha256").update(bytes).digest("hex") };
      },
    }),
    async getObject(input) {
      const bytes = objects.get(input.objectKey);
      if (!bytes) throw Object.assign(new Error("missing"), { name: "NoSuchKey" });
      const read = options.corruptRead?.(input.objectKey) ? Buffer.from(bytes) : bytes;
      if (read !== bytes) read[read.length - 1] ^= 1; // one bit flipped on the way back, the stored object unchanged
      return { stream: Readable.from([read]) } as never;
    },
    async headObject(input) { return { exists: objects.has(input.objectKey) }; },
    async deleteObject() { calls.push("delete"); throw new Error("custody objects are never deleted"); },
  };
  return { provider, objects, calls };
}

const roots: string[] = [];
// The real cipher: the server's master-key cipher (local encrypted provider) with a key file of this test's own.
beforeEach(() => {
  const root = mkdtempSync(join(tmpdir(), "lost-box-custody-key-")); roots.push(root);
  writeFileSync(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(root, "master.key"));
});
afterEach(() => { vi.unstubAllEnvs(); for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }); });
const custody = (bytes = "state-1") => {
  const root = mkdtempSync(join(tmpdir(), "lost-box-custody-object-")); roots.push(root);
  const ownerRunId = randomUUID();
  return { ownerRunId, ...writeLostBoxCustody({ root, ownerRunId, files: [
    { name: "runner-state.json", bytes: Buffer.from(bytes) }, { name: "codex-provider-state.json", bytes: Buffer.from('{"lifecycle":"turn_active"}') }] }) };
};
const sha = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex");
/** A Pi session file on the box, read in slices; every read's length is recorded. */
const piSession = (bytes: Buffer) => {
  const reads: number[] = [];
  return { reads, session: { size: bytes.byteLength, sha256: sha(bytes),
    async read(offset: number, length: number) { reads.push(length); return Buffer.from(bytes.subarray(offset, offset + length)); } } };
};
const publish = (store: ReturnType<typeof objectStore>, local: ReturnType<typeof custody>, companyId: string, extra: object = {}) =>
  publishLostBoxCustodyObjects({ provider: store.provider, companyId, ownerRunId: local.ownerRunId, directory: local.directory,
    crypto: lostBoxCustodyCryptoFromConfig(companyId), ...extra });

describe("the lost-box custody copy in the object store", () => {
  it("publishes every file encrypted, the object manifest last, with a conditional put; reads all back; never deletes", async () => {
    const store = objectStore(), local = custody(), companyId = randomUUID();
    const result = await publish(store, local, companyId, { keyPrefix: "tenant" });
    expect(result).toEqual({ status: "published", created: ["codex-provider-state.json", "runner-state.json", "local-manifest.json", "manifest.json"],
      existing: [], verified: true });
    const keys = [...store.objects.keys()];
    expect(keys).toHaveLength(4);
    expect(keys.every(key => key.startsWith(`tenant/lost-box-custody/${companyId}/${local.ownerRunId}/`))).toBe(true);
    expect(store.calls.filter(call => call.startsWith("put")).at(-1)).toMatch(/\/manifest\.json$/);
    expect(store.calls.some(call => call === "delete")).toBe(false);
    // No stored body holds its plaintext: the state bytes and the lifecycle text appear nowhere in the store.
    for (const body of store.objects.values()) {
      expect(body.includes(Buffer.from("state-1"))).toBe(false);
      expect(body.includes(Buffer.from("turn_active"))).toBe(false);
    }
    // Each body decrypts only for its own company and key.
    const crypto = lostBoxCustodyCryptoFromConfig(companyId), runnerKey = keys.find(key => key.endsWith("/runner-state.json"))!;
    expect(crypto.decrypt(store.objects.get(runnerKey)!, runnerKey).toString()).toBe("state-1");
    expect(() => crypto.decrypt(store.objects.get(runnerKey)!, runnerKey.replace("runner-state", "codex-provider-state"))).toThrow("lost_box_custody_object_decrypt_failed");
    expect(() => lostBoxCustodyCryptoFromConfig(randomUUID()).decrypt(store.objects.get(runnerKey)!, runnerKey)).toThrow("lost_box_custody_object_decrypt_failed");
  });

  it("is a no-op on an identical retry: each object decrypts to the same plaintext and nothing is rewritten", async () => {
    const store = objectStore(), local = custody(), companyId = randomUUID();
    await publish(store, local, companyId);
    const before = new Map(store.objects);
    const again = await publish(store, local, companyId);
    expect(again).toEqual({ status: "published", created: [], existing: ["codex-provider-state.json", "runner-state.json", "local-manifest.json", "manifest.json"], verified: true });
    expect([...store.objects.entries()]).toEqual([...before.entries()]);
  });

  it("refuses an existing object that decrypts to other bytes, or does not decrypt, and replaces nothing", async () => {
    const store = objectStore(), local = custody(), companyId = randomUUID();
    await publish(store, local, companyId);
    const key = [...store.objects.keys()].find(name => name.endsWith("runner-state.json"))!;
    // Other plaintext, properly encrypted for this very key: still a conflict.
    const other = lostBoxCustodyCryptoFromConfig(companyId).encrypt(Buffer.from("someone else's state"), key);
    store.objects.set(key, other);
    await expect(publish(store, local, companyId)).rejects.toThrow("lost_box_custody_object_conflict");
    expect(store.objects.get(key)).toBe(other);
    // Another object's body moved under this key does not decrypt here: a conflict too.
    const moved = store.objects.get([...store.objects.keys()].find(name => name.endsWith("codex-provider-state.json"))!)!;
    store.objects.set(key, moved);
    await expect(publish(store, local, companyId)).rejects.toThrow("lost_box_custody_object_conflict");
  });

  it("streams a Pi session over 4 MiB from the box in bounded slices, as encrypted parts, and proves it whole", async () => {
    const store = objectStore(), local = custody(), companyId = randomUUID();
    const bytes = randomBytes(2 * LOST_BOX_CUSTODY_PI_PART_BYTES + 12_345), pi = piSession(bytes);
    const result = await publish(store, local, companyId, { piSession: pi.session });
    expect(result).toMatchObject({ status: "published", verified: true });
    expect(pi.reads).toEqual([LOST_BOX_CUSTODY_PI_PART_BYTES, LOST_BOX_CUSTODY_PI_PART_BYTES, 12_345]);
    const crypto = lostBoxCustodyCryptoFromConfig(companyId);
    const parts = [...store.objects.keys()].filter(key => /pi-session\.part-\d{4}$/.test(key)).sort();
    expect(parts.map(key => key.split("/").at(-1))).toEqual(["pi-session.part-0001", "pi-session.part-0002", "pi-session.part-0003"]);
    for (const key of parts) expect(store.objects.get(key)!.includes(bytes.subarray(1000, 1064))).toBe(false);
    expect(Buffer.concat(parts.map(key => crypto.decrypt(store.objects.get(key)!, key))).equals(bytes)).toBe(true);
    const manifestKey = [...store.objects.keys()].find(key => key.endsWith("/manifest.json"))!;
    const manifest = JSON.parse(crypto.decrypt(store.objects.get(manifestKey)!, manifestKey).toString());
    expect(manifest.piSession).toMatchObject({ name: "pi-session", byteSize: bytes.byteLength, sha256: sha(bytes) });
    expect(manifest.piSession.parts).toHaveLength(3);
  });

  it("stores a local custody file over 4 MiB (the downloaded Pi session) as encrypted parts and proves it whole", async () => {
    const root = mkdtempSync(join(tmpdir(), "lost-box-custody-object-")); roots.push(root);
    const ownerRunId = randomUUID(), companyId = randomUUID(), pi = randomBytes(2 * LOST_BOX_CUSTODY_PI_PART_BYTES + 777);
    const local = { ownerRunId, ...writeLostBoxCustody({ root, ownerRunId, files: [
      { name: "runner-state.json", bytes: Buffer.from("state-1") }, { name: "pi-session.jsonl", bytes: pi }] }) };
    const store = objectStore();
    const result = await publish(store, local, companyId);
    expect(result).toMatchObject({ status: "published", verified: true });
    const crypto = lostBoxCustodyCryptoFromConfig(companyId);
    const parts = [...store.objects.keys()].filter(key => /pi-session\.jsonl\.part-\d{4}$/.test(key)).sort();
    expect(parts).toHaveLength(3);
    expect(store.objects.has(parts[0]!.replace(/\.part-0001$/, ""))).toBe(false);
    expect(Buffer.concat(parts.map(key => crypto.decrypt(store.objects.get(key)!, key))).equals(pi)).toBe(true);
    // A retry finds every part already there with the same plaintext.
    expect(await publish(store, local, companyId)).toMatchObject({ created: [], verified: true });
  });

  it("writes no manifest when the Pi session read does not match its recorded SHA-256", async () => {
    const store = objectStore(), local = custody(), companyId = randomUUID();
    const bytes = randomBytes(LOST_BOX_CUSTODY_PI_PART_BYTES + 7), pi = piSession(bytes);
    await expect(publish(store, local, companyId, { piSession: { ...pi.session, sha256: sha(Buffer.from("other")) } }))
      .rejects.toThrow("lost_box_custody_pi_hash_mismatch");
    expect([...store.objects.keys()].some(key => key.endsWith("/manifest.json"))).toBe(false);
  });

  it("is never verified when an object reads back other bytes than were put", async () => {
    const store = objectStore({ corruptRead: key => key.endsWith("pi-session.part-0002") }), local = custody(), companyId = randomUUID();
    const bytes = randomBytes(LOST_BOX_CUSTODY_PI_PART_BYTES + 99), pi = piSession(bytes);
    await expect(publish(store, local, companyId, { piSession: pi.session })).rejects.toThrow("lost_box_custody_object_readback_failed");
    const runnerStore = objectStore({ corruptRead: key => key.endsWith("runner-state.json") });
    await expect(publish(runnerStore, custody(), companyId)).rejects.toThrow("lost_box_custody_object_readback_failed");
  });

  it("refuses a custody crypto of another company", async () => {
    const store = objectStore(), local = custody();
    await expect(publishLostBoxCustodyObjects({ provider: store.provider, companyId: randomUUID(), ownerRunId: local.ownerRunId,
      directory: local.directory, crypto: lostBoxCustodyCryptoFromConfig(randomUUID()) })).rejects.toThrow("lost_box_custody_object_crypto_company_mismatch");
    expect(store.objects.size).toBe(0);
  });

  it("publishes nothing from a local copy that no longer verifies", async () => {
    const store = objectStore(), local = custody(), companyId = randomUUID();
    writeFileSync(join(local.directory, "runner-state.json"), "tampered");
    await expect(publish(store, local, companyId)).rejects.toThrow("lost_box_custody_object_source_unverified");
    expect(store.objects.size).toBe(0);
  });

  it("says plainly that a provider without a conditional put cannot hold the copy", async () => {
    const store = objectStore({ conditional: false }), local = custody(), companyId = randomUUID();
    expect(await publish(store, local, companyId)).toEqual({ status: "unsupported" });
    expect(store.objects.size).toBe(0);
  });
});
