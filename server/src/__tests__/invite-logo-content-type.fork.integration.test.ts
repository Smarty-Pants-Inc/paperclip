import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import express from "express";
import request from "supertest";
import { assets, companies, companyLogos, createDb, type Db, invites } from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { companyService } from "../services/companies.js";
import { accessRoutes } from "../routes/access.js";
import { errorHandler } from "../middleware/error-handler.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// Fork: upstream's invite-logo-content-type.test.ts with the real storage on disk in place of its stand-in.
describeEmbeddedPostgres("invite logo XSS protection", () => {
  let db!: Db;
  let cleanupDb!: () => Promise<void>;
  let companyId!: string;
  let htmlAssetId!: string;
  let storageDir!: string;
  const inviteToken = "pcp_invite_xss_regression_token_123456";

  async function store(objectKey: string, body: Buffer) {
    const file = path.join(storageDir, objectKey);
    await mkdir(path.dirname(file), { recursive: true });
    await writeFile(file, body);
  }

  beforeAll(async () => {
    storageDir = await mkdtemp(path.join(tmpdir(), "paperclip-logo-storage-"));
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    vi.stubEnv("PAPERCLIP_STORAGE_LOCAL_DIR", storageDir);
    const pg = await startEmbeddedPostgresTestDatabase("paperclip-logo-content-type-");
    db = createDb(pg.connectionString);
    cleanupDb = pg.cleanup;

    const [company] = await db.insert(companies).values({
      name: "Logo XSS Corp",
      issuePrefix: "LXC",
      status: "active",
    }).returning();
    companyId = company!.id;

    await store(`${companyId}/assets/general/evil.html`, Buffer.from("<script>alert(1)</script>"));
    const [htmlAsset] = await db.insert(assets).values({
      companyId,
      provider: "local_disk",
      objectKey: `${companyId}/assets/general/evil.html`,
      contentType: "text/html",
      byteSize: 25,
      sha256: "a".repeat(64),
      originalFilename: "evil.html",
    }).returning();
    htmlAssetId = htmlAsset!.id;

    await db.insert(invites).values({
      companyId,
      inviteType: "company_join",
      tokenHash: createHash("sha256").update(inviteToken).digest("hex"),
      allowedJoinTypes: "human",
      expiresAt: new Date(Date.now() + 60 * 60 * 1000),
    });
  }, 60_000);

  afterAll(async () => {
    vi.unstubAllEnvs();
    await cleanupDb?.();
    await rm(storageDir, { recursive: true, force: true });
  });

  it("rejects setting a non-image (text/html) asset as company logoAssetId", async () => {
    const svc = companyService(db);
    await expect(
      svc.update(companyId, { logoAssetId: htmlAssetId }),
    ).rejects.toThrow(/image|logo|content type/i);
  });

  it("never serves a legacy text/html logo inline on GET /api/invites/:token/logo", async () => {
    await db.insert(companyLogos).values({
      companyId,
      assetId: htmlAssetId,
    }).onConflictDoUpdate({
      target: companyLogos.companyId,
      set: { assetId: htmlAssetId },
    });

    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "none", source: "none" };
      next();
    });
    app.use("/api", accessRoutes(db, {
      deploymentMode: "authenticated",
      deploymentExposure: "public",
      bindHost: "127.0.0.1",
      allowedHostnames: [],
    }));
    app.use(errorHandler);

    const res = await request(app).get(`/api/invites/${inviteToken}/logo`);
    expect(res.status).toBe(200);
    expect(res.headers["content-type"] ?? "").not.toMatch(/text\/html/i);
    expect(res.headers["content-disposition"] ?? "").toMatch(/^attachment;/i);
    expect(res.headers["content-security-policy"] ?? "").toMatch(/sandbox/i);
  });

  it.each([
    {
      contentType: "image/png",
      filename: "logo.png",
      body: Buffer.from([0x89, 0x50, 0x4e, 0x47]),
      expectedCsp: "sandbox; default-src 'none'",
    },
    {
      contentType: "image/svg+xml",
      filename: "logo.svg",
      body: Buffer.from("<svg xmlns='http://www.w3.org/2000/svg'/>"),
      expectedCsp: "sandbox; default-src 'none'; img-src 'self' data:; style-src 'unsafe-inline'",
    },
  ])("accepts $contentType as company logo and serves inline with sandbox CSP", async ({ contentType, filename, body, expectedCsp }) => {
    await store(`${companyId}/assets/general/${filename}`, body);

    const [imageAsset] = await db.insert(assets).values({
      companyId,
      provider: "local_disk",
      objectKey: `${companyId}/assets/general/${filename}`,
      contentType,
      byteSize: body.length,
      sha256: "b".repeat(64),
      originalFilename: filename,
    }).returning();

    const svc = companyService(db);
    const updated = await svc.update(companyId, { logoAssetId: imageAsset!.id });
    expect(updated?.logoAssetId).toBe(imageAsset!.id);

    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "none", source: "none" };
      next();
    });
    app.use("/api", accessRoutes(db, {
      deploymentMode: "authenticated",
      deploymentExposure: "public",
      bindHost: "127.0.0.1",
      allowedHostnames: [],
    }));
    app.use(errorHandler);

    const res = await request(app).get(`/api/invites/${inviteToken}/logo`);
    expect(res.status).toBe(200);
    expect(res.headers["content-type"]).toBe(contentType);
    expect(res.headers["content-disposition"] ?? "").toMatch(/^inline;/i);
    expect(res.headers["content-security-policy"]).toBe(expectedCsp);
    expect(Buffer.from(res.body).equals(body)).toBe(true);
  });
});
