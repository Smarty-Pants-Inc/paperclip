// test-budget:allow-standalone-db: fork-only caught RED for attachment and issue deletion bypassing the stored-object deletion queue; the owning route suite mocks storage and cannot exercise the real queue and storage.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import {
  assets,
  authUsers,
  companies,
  createDb,
  issueAttachments,
  issues,
  runnerApiResponseReservations,
  startEmbeddedPostgresTestDatabase,
  storedObjectDeletions,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { createDurableRunLogStore } from "../services/run-log-store.js";
import { createStoredObjectDeletion } from "../services/tool-access/connections/stored-object-deletion.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

// Deleting an attachment or an issue queues stored objects for the stored-object deletion worker. The worker's
// keepTraces decision decides what is deleted: an ordinary uploaded file goes, while a runner-api saved response
// (a trace) stays. Both routes used to call storage.deleteObject directly and erase the saved response past that check.
describe("attachment and issue deletion use the stored-object deletion queue", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let storage: ReturnType<typeof createStorageService>;
  let server: ReturnType<express.Express["listen"]> | undefined;
  let baseUrl = "";
  let storageRoot = "";

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("attachment-delete-queue-", { localOnly: true });
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({
      id: "local-board",
      name: "QA",
      email: "qa@example.test",
      emailVerified: false,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    storageRoot = await mkdtemp(path.join(tmpdir(), "attachment-delete-queue-"));
    storage = createStorageService(createLocalDiskStorageProvider(storageRoot));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: "local-board", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, storage));
    app.use(errorHandler);
    const listening = app.listen(0, "127.0.0.1");
    server = listening;
    await new Promise<void>((resolve) => listening.once("listening", () => resolve()));
    baseUrl = `http://127.0.0.1:${(listening.address() as { port: number }).port}`;
  }, 120_000);

  afterAll(async () => {
    if (server?.listening) await new Promise<void>((resolve) => server!.close(() => resolve()));
    if (database) await database.cleanup();
    if (storageRoot) await rm(storageRoot, { recursive: true, force: true });
  });

  const exists = async (companyId: string, objectKey: string) =>
    (await storage.headObject(companyId, objectKey)).exists;

  const queueRows = (companyId: string, objectKey: string) =>
    db.select().from(storedObjectDeletions).where(and(
      eq(storedObjectDeletions.companyId, companyId),
      eq(storedObjectDeletions.objectKey, objectKey),
    ));

  async function drainQueue() {
    const logs = createDurableRunLogStore({ basePath: path.join(storageRoot, "run-logs") });
    await createStoredObjectDeletion(db, {
      runLogStore: () => logs,
      storage: () => storage,
      keepTraces: true,
    }).drain(new AbortController().signal);
  }

  async function issueWithTwoAttachments() {
    const suffix = Math.random().toString(36).slice(2, 8).toUpperCase();
    const [company] = await db.insert(companies).values({ name: "Attachment deletion QA", issuePrefix: `AD${suffix}` }).returning();
    const companyId = company!.id;
    const issueResponse = await request(baseUrl)
      .post(`/api/companies/${companyId}/issues`)
      .send({ title: "Delete attachments safely", status: "backlog" })
      .expect(201);
    const issueId = issueResponse.body.id as string;

    // The ordinary attachment comes through the product's upload route.
    const upload = await request(baseUrl)
      .post(`/api/companies/${companyId}/issues/${issueId}/attachments`)
      .attach("file", Buffer.from("ordinary uploaded file"), { filename: "notes.txt", contentType: "text/plain" })
      .expect(201);
    const [ordinary] = await db.select({
      attachmentId: issueAttachments.id,
      objectKey: assets.objectKey,
    }).from(issueAttachments).innerJoin(assets, eq(assets.id, issueAttachments.assetId))
      .where(eq(issueAttachments.id, upload.body.id as string));
    expect(ordinary!.objectKey).toContain(`${companyId}/issues/${issueId}/`);

    // No product path links an existing runner-api saved-response asset as an issue attachment: the upload
    // route always stores a new object under issues/:issueId (server/src/routes/issues.ts:24050), and
    // issueService.createAttachment always inserts a new asset from that object key
    // (server/src/services/issues.ts:16876). Build the saved response, its capture reservation, and the link row.
    const saved = await storage.putFile({
      companyId,
      namespace: "runner-api",
      originalFilename: "saved-response.json",
      contentType: "application/json",
      body: Buffer.from('{"saved":true}'),
    });
    const [runnerAsset] = await db.insert(assets).values({
      companyId,
      provider: saved.provider,
      objectKey: saved.objectKey,
      contentType: saved.contentType,
      byteSize: saved.byteSize,
      sha256: saved.sha256,
      originalFilename: saved.originalFilename,
    }).returning();
    await db.insert(runnerApiResponseReservations).values({
      companyId,
      runId: null,
      assetId: runnerAsset!.id,
      reservedBytes: runnerAsset!.byteSize,
    });
    const [runnerAttachment] = await db.insert(issueAttachments).values({
      companyId,
      issueId,
      assetId: runnerAsset!.id,
      issueLevel: true,
    }).returning();

    return {
      companyId,
      issueId,
      ordinary: { attachmentId: ordinary!.attachmentId, objectKey: ordinary!.objectKey },
      runner: { attachmentId: runnerAttachment!.id, objectKey: saved.objectKey },
    };
  }

  it("DELETE /attachments/:attachmentId queues both attachments and keeps the runner-api saved response", async () => {
    const f = await issueWithTwoAttachments();

    const deletingRunner = await request(baseUrl).delete(`/api/attachments/${f.runner.attachmentId}`);
    expect(deletingRunner.status, JSON.stringify(deletingRunner.body)).toBe(200);
    expect(deletingRunner.body).toEqual({ ok: true });
    expect(await exists(f.companyId, f.runner.objectKey)).toBe(true);
    expect(await queueRows(f.companyId, f.runner.objectKey)).toMatchObject([{ kind: "saved_response" }]);

    const deletingOrdinary = await request(baseUrl).delete(`/api/attachments/${f.ordinary.attachmentId}`);
    expect(deletingOrdinary.status, JSON.stringify(deletingOrdinary.body)).toBe(200);
    expect(deletingOrdinary.body).toEqual({ ok: true });
    expect(await exists(f.companyId, f.ordinary.objectKey)).toBe(true);
    expect(await queueRows(f.companyId, f.ordinary.objectKey)).toMatchObject([{ kind: "file" }]);

    await drainQueue();
    expect(await exists(f.companyId, f.ordinary.objectKey)).toBe(false);
    expect(await queueRows(f.companyId, f.ordinary.objectKey)).toEqual([]);
    expect(await exists(f.companyId, f.runner.objectKey)).toBe(true);
    expect(await queueRows(f.companyId, f.runner.objectKey)).toMatchObject([{ kind: "saved_response" }]);
  });

  it("DELETE /issues/:id queues both attachments and keeps the runner-api saved response", async () => {
    const f = await issueWithTwoAttachments();

    const deletingIssue = await request(baseUrl).delete(`/api/issues/${f.issueId}`);
    expect(deletingIssue.status, JSON.stringify(deletingIssue.body)).toBe(200);
    expect(await db.select().from(issues).where(eq(issues.id, f.issueId))).toEqual([]);
    expect(await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, f.issueId))).toEqual([]);

    expect(await exists(f.companyId, f.runner.objectKey)).toBe(true);
    expect(await queueRows(f.companyId, f.runner.objectKey)).toMatchObject([{ kind: "saved_response" }]);
    expect(await exists(f.companyId, f.ordinary.objectKey)).toBe(true);
    expect(await queueRows(f.companyId, f.ordinary.objectKey)).toMatchObject([{ kind: "file" }]);

    await drainQueue();
    expect(await exists(f.companyId, f.ordinary.objectKey)).toBe(false);
    expect(await queueRows(f.companyId, f.ordinary.objectKey)).toEqual([]);
    expect(await exists(f.companyId, f.runner.objectKey)).toBe(true);
    expect(await queueRows(f.companyId, f.runner.objectKey)).toMatchObject([{ kind: "saved_response" }]);
  });
});
