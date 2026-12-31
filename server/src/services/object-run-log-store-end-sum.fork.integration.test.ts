import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { beforeAll, describe, expect, it } from "vitest";
import { CreateBucketCommand, PutBucketVersioningCommand, S3Client } from "@aws-sdk/client-s3";
import type { StorageProvider } from "../storage/types.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createObjectRunLogStore } from "./object-run-log-store.js";
import type { RunLogHandle } from "./run-log-store.js";

// At the end of a run its log gets a size and a digest. For that the server used to download
// every segment it had just uploaded: five long runs that ended together asked the store for about 4,300 objects.
// Runs twice when PAPERCLIP_TEST_S3_ENDPOINT names a local, isolated S3 (test-only credentials from the environment, a
// fresh versioned bucket): once over an in-memory provider, once over the real S3 provider.
function memory(): StorageProvider {
  const objects = new Map<string, Buffer>();
  const etag = (b: Buffer) => createHash("sha256").update(b).digest("hex");
  return {
    id: "s3",
    async putObject() { throw Error("unconditional"); },
    async putObjectConditional(i) {
      const old = objects.get(i.objectKey);
      if (i.ifNoneMatch ? old : !old || etag(old) !== i.ifMatch) throw Object.assign(Error("conflict"), { name: "PreconditionFailed" });
      const chunks: Buffer[] = [];
      if (Buffer.isBuffer(i.body)) chunks.push(i.body); else for await (const chunk of i.body) chunks.push(Buffer.from(chunk));
      objects.set(i.objectKey, Buffer.concat(chunks));
      return { etag: etag(objects.get(i.objectKey)!) };
    },
    async getObject(i) {
      const b = objects.get(i.objectKey);
      if (!b) throw Object.assign(Error("missing"), { name: "NoSuchKey" });
      return { stream: Readable.from([b]), etag: etag(b) };
    },
    async headObject(i) { return { exists: objects.has(i.objectKey) }; },
    async deleteObject(i) { objects.delete(i.objectKey); },
    async listObjects(i) { return { keys: [...objects.keys()].filter(k => k.startsWith(i.prefix)) }; },
  };
}
const ts = "2026-12-31T00:00:00Z";
const s3Endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
const bucket = `end-sum-${randomUUID()}`;
describe.each(["memory", ...(s3Endpoint ? ["s3"] : [])])("the end of a run log (%s provider)", kind => {
  beforeAll(async () => {
    if (kind !== "s3") return;
    const client = new S3Client({ endpoint: s3Endpoint, region: "us-east-1", forcePathStyle: true });
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    await client.send(new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status: "Enabled" } }));
  }, 30_000);

  function setup() {
    const real = kind === "s3" ? createS3StorageProvider({ bucket, region: "us-east-1", endpoint: s3Endpoint, forcePathStyle: true }) : memory();
    const downloads: string[] = [];
    const provider: StorageProvider = { ...real, getObject: input => { downloads.push(input.objectKey); return real.getObject(input); } };
    const keyPrefix = `logs-${randomUUID()}`, run = { companyId: "company", agentId: "agent", runId: randomUUID() };
    // Another server: nothing of what the writer remembers.
    const server = () => createObjectRunLogStore({ provider, keyPrefix, flushMs: 5, assertWriterAuthority: async () => undefined });
    const stored = async (handle: RunLogHandle) => {
      const reader = server();
      let content = "";
      for (let offset: number | undefined = 0; offset !== undefined;) {
        const page = await reader.read(handle, { offset, limitBytes: 200_000 });
        content += page.content;
        offset = page.nextOffset;
      }
      return content;
    };
    const segmentDownloads = () => downloads.filter(key => key.includes("/objects/")).length;
    return { run, server, stored, segmentDownloads };
  }
  type Setup = ReturnType<typeof setup>;

  /** Closes the log as the end of a run does and holds everything it reports against the stored bytes. */
  async function close(s: Setup, writer: ReturnType<Setup["server"]>, handle: RunLogHandle, whole: string) {
    const before = s.segmentDownloads();
    const summary = await writer.finalize(handle);
    const downloaded = s.segmentDownloads() - before;
    const content = await s.stored(handle);
    expect(content).toBe(whole);
    expect(summary).toMatchObject({ bytes: Buffer.byteLength(content), sha256: createHash("sha256").update(content).digest("hex") });
    return downloaded;
  }
  const line = (handle: RunLogHandle, seq: number, chunk: string) =>
    `${JSON.stringify({ ts, attemptId: handle.attemptId, stream: "stdout", chunk, seq })}\n`;
  /** Writes records in many separate uploads; returns the bytes that must be stored. */
  async function write(writer: ReturnType<Setup["server"]>, handle: RunLogHandle, chunks: string[], from = 1) {
    let whole = "";
    for (const [i, chunk] of chunks.entries()) {
      const committed = writer.append(handle, { stream: "stdout", chunk, ts, seq: from + i });
      if (i % 7 === 6) await committed; else void committed;
      whole += line(handle, from + i, chunk);
    }
    await writer.flush!(handle);
    return whole;
  }

  it("a short log is closed without downloading a segment", async () => {
    const s = setup(), writer = s.server(), handle = await writer.begin({ ...s.run, newRun: true });
    const downloaded = await close(s, writer, handle, await write(writer, handle, Array.from({ length: 40 }, (_, i) => `step ${i} äöü €`)));
    expect(downloaded).toBe(0);
  }, 60_000);

  it("a log of several megabytes is closed without downloading a segment", async () => {
    const s = setup(), writer = s.server(), handle = await writer.begin({ ...s.run, newRun: true });
    const whole = await write(writer, handle, Array.from({ length: 180 }, (_, i) => `${i} `.repeat(5_000 + i * 70)));
    expect(Buffer.byteLength(whole)).toBeGreaterThan(5 * 1024 * 1024);
    expect(await close(s, writer, handle, whole)).toBe(0);
  }, 60_000);

  it("a log that another server had begun is still read from the store", async () => {
    const s = setup(), first = s.server(), before = await first.begin({ ...s.run, newRun: true });
    const begun = await write(first, before, ["first server, one", "first server, two"]);
    const second = s.server(), handle = await second.begin(s.run);
    const downloaded = await close(s, second, handle, begun + await write(second, handle, ["second server"], 3));
    expect(downloaded).toBeGreaterThan(0);
    // The first server's writer has lost the log and must not report a size or a digest for it.
    expect(await first.finalize(before)).toMatchObject({ bytes: null, sha256: null });
  }, 60_000);
});
