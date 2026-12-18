// test-budget:allow-standalone-db: Real uploads, two authorized HTTP routes and one shared storage pool.
import { randomBytes, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Readable } from "node:stream";
import { CreateBucketCommand, PutBucketVersioningCommand, S3Client } from "@aws-sdk/client-s3";
import { authUsers, companies, createDb, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import express from "express";
import sharp from "sharp";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { errorHandler } from "../middleware/error-handler.js";
import { assetRoutes } from "../routes/assets.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { S3_CLIENT_MAX_SOCKETS } from "../storage/s3-client-limits.js";
import { recordS3BodyFailure } from "../storage/s3-failure.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageProvider } from "../storage/types.js";

// The ordinary shard exercises disk. The S3 proof uses an isolated loopback store,
// disposable credentials and a new versioned bucket, never a configured server bucket.
const endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
async function storage(root: string): Promise<StorageProvider> {
  if (!endpoint) return createLocalDiskStorageProvider(root);
  if (new URL(endpoint).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback S3 endpoint");
  const bucket = `download-${randomUUID()}`;
  const options = { region: "us-east-1", endpoint, forcePathStyle: true };
  const client = new S3Client(options);
  try {
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    await client.send(new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status: "Enabled" } }));
  } finally { client.destroy(); }
  return createS3StorageProvider({ ...options, bucket });
}

describe("leaving a download must release the shared object store", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string, server: http.Server, url: string, asset: string, attachment: string, png: Buffer;
  let onOpen: (() => Promise<void>) | undefined;
  let onBody: ((stream: Readable) => void) | undefined;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("content-leave-");
    const db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: "local-board", name: "Reader", email: "reader@example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    const [company] = await db.insert(companies).values({ name: "Content" }).returning();
    root = await mkdtemp(join(tmpdir(), "content-leave-"));
    const real = await storage(root);
    const service = createStorageService({ ...real, async getObject(input) {
      if (onOpen) await onOpen();
      const result = await real.getObject(input);
      onBody?.(result.stream);
      return result;
    } });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: "local-board", isInstanceAdmin: true };
      next();
    });
    app.use("/api", assetRoutes(db, service), issueRoutes(db, service));
    app.use(errorHandler);
    server = app.listen(0, "127.0.0.1");
    await once(server, "listening");
    url = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
    png = await sharp(randomBytes(1200 * 1000 * 3), { raw: { width: 1200, height: 1000, channels: 3 } }).png().toBuffer();
    const api = `/api/companies/${company!.id}`;
    const issue = await request(url).post(`${api}/issues`).send({ title: "Pictures", status: "backlog" }).expect(201);
    attachment = (await request(url).post(`${api}/issues/${issue.body.id}/attachments`).attach("file", png, "photo.png").expect(201)).body.contentPath;
    asset = (await request(url).post(`${api}/assets/images`).field("namespace", "general").attach("file", png, "asset.png").expect(201)).body.contentPath;
  }, 90_000);
  afterAll(async () => {
    if (server?.listening) { server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); }
    await database?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
  });

  it.each(["asset", "attachment range"])("destroys a late %s without reading it when the response has already closed", async kind => {
    const closed = Promise.withResolvers<void>();
    const opening = Promise.withResolvers<void>();
    server.once("request", (_req, res) => res.once("close", closed.resolve));
    const lateBody = Promise.withResolvers<Readable>();
    onBody = lateBody.resolve;
    onOpen = async () => { opening.resolve(); await closed.promise; };
    const client = http.get(url + (kind === "asset" ? `${asset}?size=64` : attachment), {
      headers: kind === "asset" ? {} : { Range: "bytes=0-262143" },
    });
    client.on("error", () => {});
    let body: Readable | undefined;
    try {
      await opening.promise;
      client.destroy();
      await closed.promise;
      body = await lateBody.promise;
      await vi.waitFor(() => expect(body?.destroyed).toBe(true), { timeout: 3000 });
      expect(body.readableDidRead).toBe(false);
    } finally { onOpen = undefined; onBody = undefined; client.destroy(); body?.destroy(); }
  });

  it("destroys an attachment body when the client resets after its first bytes", async () => {
    let body: Readable | undefined;
    onBody = stream => { body = stream; };
    try {
      const client = http.get(url + attachment);
      const [response] = await once(client, "response");
      await once(response, "data");
      response.destroy();
      await vi.waitFor(() => expect(body?.destroyed).toBe(true), { timeout: 3000 });
    } finally { onBody = undefined; body?.destroy(); }
  });

  it.each(["asset", "attachment"])("preserves the HTTP error when an opened %s fails before the first byte", async kind => {
    // Fail the real body between open and delivery. The client has not disconnected.
    const error = kind === "asset" ? new Error("File could not be opened")
      : Object.assign(new Error("aborted"), { code: "ECONNRESET" });
    if (kind === "attachment") recordS3BodyFailure(error, {});
    onBody = stream => { stream.destroy(error); };
    try {
      const response = await request(url).get(kind === "asset" ? asset : attachment);
      expect(response.status).toBe(kind === "asset" ? 500 : 503);
      expect(response.headers["content-type"]).toMatch(/^application\/json/);
      expect(response.headers["content-disposition"]).toBeUndefined();
      if (kind === "attachment") {
        expect(response.headers["retry-after"]).toBe("30");
        expect(response.body.code).toBe("storage_unavailable");
      }
    } finally { onBody = undefined; }
  });

  it("reads just the requested 4097 bytes of a large asset", async () => {
    const outbound = channel("http.client.request.start");
    const ranges: unknown[] = [];
    const observe = (message: unknown) => {
      const req = (message as { request: http.ClientRequest }).request;
      if (endpoint && req.method === "GET" && req.getHeader("host") === new URL(endpoint).host) {
        ranges.push(req.getHeader("range"));
      }
    };
    outbound.subscribe(observe);
    try {
      const slice = await request(url).get(asset).set("Range", "bytes=8192-12288").expect(206);
      expect(slice.headers["content-range"]).toBe(`bytes 8192-12288/${png.length}`);
      expect(slice.headers["content-length"]).toBe("4097");
      expect(Buffer.from(slice.body).equals(png.subarray(8192, 12289))).toBe(true);
      if (endpoint) expect(ranges).toEqual(["bytes=8192-12288"]);
    } finally { outbound.unsubscribe(observe); }
  });

  it("still serves full and ranged originals and a real thumbnail", async () => {
    const full = await request(url).get(`${asset}?size=256`).expect(200);
    expect(Buffer.from(full.body).equals(png)).toBe(true);
    const slice = await request(url).get(attachment).set("Range", "bytes=1-2048").expect(206);
    expect(slice.headers["content-range"]).toBe(`bytes 1-2048/${png.length}`);
    expect(Buffer.from(slice.body).equals(png.subarray(1, 2049))).toBe(true);
    const thumb = await request(url).get(`${attachment}?size=64`).expect(200);
    expect((await sharp(thumb.body).metadata()).width).toBe(64);
  });

  it.runIf(endpoint)("a full pool of early size-query closes cannot strand the next S3 read", async () => {
    const outbound = channel("http.client.request.start");
    let agent: http.Agent | undefined, leaving: http.ClientRequest | undefined;
    const observe = (message: unknown) => {
      const req = (message as { request: http.ClientRequest & { agent: http.Agent } }).request;
      if (req.method !== "GET" || req.getHeader("host") !== new URL(endpoint!).host) return;
      agent = req.agent;
      // Leave at the actual outbound GET, before its headers, not after a guessed delay.
      leaving?.destroy();
    };
    outbound.subscribe(observe);
    try {
      for (let i = 0; i < S3_CLIENT_MAX_SOCKETS; i++) {
        leaving = http.get(`${url}${asset}?size=${[64, 256, 1024][i % 3]}`, { headers: { Accept: "image/avif,image/webp,image/*" } });
        await new Promise<void>((resolve, reject) => {
          leaving!.on("error", () => {});
          leaving!.once("close", resolve);
          leaving!.once("response", response => { response.destroy(); reject(new Error("Missed the S3 open")); });
        });
        leaving = undefined;
      }
      expect(agent?.maxSockets).toBe(S3_CLIENT_MAX_SOCKETS);
      const busy = () => Object.values(agent!.sockets).flat().length;
      try {
        const next = await request(url).get(attachment).timeout({ deadline: 5000 }).expect(200);
        expect(Buffer.from(next.body).equals(png)).toBe(true);
      } finally { console.info(`After early closes: ${busy()} active of ${agent!.maxSockets} S3 sockets`); }
      await vi.waitFor(() => expect(busy()).toBe(0));
    } finally {
      outbound.unsubscribe(observe);
      leaving?.destroy();
      agent?.destroy();
    }
  }, 30_000);
});
