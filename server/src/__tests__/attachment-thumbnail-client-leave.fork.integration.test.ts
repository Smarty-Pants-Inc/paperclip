// test-budget:allow-standalone-db: fork-only guard for a process crash on the real attachment thumbnail route; the owning suite attachment-thumbnail.test.ts mocks storage and cannot reach the real local-disk stream.
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import sharp from "sharp";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, createDb, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageProvider } from "../storage/types.js";

// A client that leaves while the server opens an image for its thumbnail aborts
// the read before the file stream exists. That stream then errored with no
// listener and ended the server (Fix-line CI 50189366310, e2e shard 2/4). The
// seam below holds the real getObject until the server has seen the client
// leave, so the leave always lands inside the open, as it did under load.
describe("attachment thumbnail when the client leaves while the image is opened", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let server: http.Server | undefined;
  let baseUrl = "";
  const root = mkdtempSync(path.join(tmpdir(), "thumbnail-client-leave-"));
  const real = createLocalDiskStorageProvider(root);
  let holdNextOpen: ((signal: AbortSignal) => Promise<void>) | null = null;
  let opened: (() => void) | null = null;
  const provider: StorageProvider = {
    ...real,
    async getObject(input) {
      const hold = input.signal ? holdNextOpen : null;
      holdNextOpen = null;
      if (!hold || !input.signal) return real.getObject(input);
      await hold(input.signal);
      try {
        return await real.getObject(input);
      } finally {
        opened?.();
      }
    },
  };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("thumbnail-client-leave-", { localOnly: true });
    const db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: "local-board", name: "QA", email: "qa@example.test", emailVerified: false,
      createdAt: new Date(), updatedAt: new Date() });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: "local-board", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(provider)));
    app.use(errorHandler);
    const listening = app.listen(0, "127.0.0.1");
    server = listening;
    await new Promise<void>(resolve => listening.once("listening", () => resolve()));
    baseUrl = `http://127.0.0.1:${(listening.address() as { port: number }).port}`;
    const [company] = await db.insert(companies).values({ name: "Thumbnail QA" }).returning();
    (globalThis as { thumbnailCompanyId?: string }).thumbnailCompanyId = company!.id;
  }, 120_000);

  afterAll(async () => {
    // Each part is undone only if setup got that far.
    if (server?.listening) await new Promise<void>(resolve => server!.close(() => resolve()));
    if (database) await database.cleanup();
    rmSync(root, { recursive: true, force: true });
  });

  it("keeps serving after the client leaves during the open", async () => {
    const companyId = (globalThis as { thumbnailCompanyId?: string }).thumbnailCompanyId!;
    const issue = await request(baseUrl).post(`/api/companies/${companyId}/issues`)
      .send({ title: "An image a client leaves", status: "backlog" }).expect(201);
    const png = await sharp({ create: { width: 640, height: 480, channels: 3, background: "#6688cc" } }).png().toBuffer();
    const attachment = await request(baseUrl).post(`/api/companies/${companyId}/issues/${issue.body.id}/attachments`)
      .attach("file", png, { filename: "photo.png", contentType: "image/png" }).expect(201);
    const contentPath = String(attachment.body.contentPath);

    let entered!: () => void;
    const opening = new Promise<void>(resolve => { entered = resolve; });
    const released = new Promise<void>(resolve => { opened = resolve; });
    holdNextOpen = signal => new Promise<void>((resolve) => {
      entered();
      if (signal.aborted) resolve();
      else signal.addEventListener("abort", () => resolve(), { once: true });
    });
    const client = http.get(`${baseUrl}${contentPath}?size=256`);
    client.on("error", () => {});
    await opening;
    client.destroy();
    await released;

    // A fresh thumbnail size is a fresh read: the server must still be up to serve it.
    const served = await request(baseUrl).get(`${contentPath}?size=64`).buffer(true)
      .parse((res, done) => { const chunks: Buffer[] = []; res.on("data", (c: Buffer) => chunks.push(c)); res.on("end", () => done(null, Buffer.concat(chunks))); })
      .expect(200);
    expect(served.headers["content-type"]).toMatch(/^image\//);
    // A resized thumbnail, not the 640x480 original.
    const size = await sharp(served.body as Buffer).metadata();
    expect(Math.max(size.width ?? 0, size.height ?? 0)).toBeLessThanOrEqual(64);
  });
});
