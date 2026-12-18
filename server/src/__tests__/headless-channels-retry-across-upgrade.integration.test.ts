import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  authUsers,
  companies,
  companyMemberships,
  createDb,
  issues,
  type Db,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported
  ? describe
  : describe.skip;

describeEmbeddedPostgres("headless channel post retry across the unified-labels upgrade", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null =
    null;

  let companyId!: string;
  let ownerUserId!: string;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase(
      "paperclip-headless-ch-retry-upgrade-",
    );
    db = createDb(tempDb.connectionString, { maxConnections: 10 });
  }, 30_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  beforeEach(async () => {
    ownerUserId = `user-owner-${randomUUID()}`;
    const prefix = `H${randomUUID().replace(/-/g, "").slice(0, 6).toUpperCase()}`;

    const [company] = await db
      .insert(companies)
      .values({
        name: `Headless Test Co ${prefix}`,
        issuePrefix: prefix,
        agentIdentityPolicy: "open_local_profiles",
      })
      .returning();
    companyId = company!.id;

    await db.insert(authUsers).values({
      id: ownerUserId,
      name: "Owner User",
      email: `${ownerUserId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });

    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: ownerUserId,
      membershipRole: "owner",
      status: "active",
    });
  });

  it("replays a tagged channel post stored before unified labels by its idempotency key, and still rejects a different payload", async () => {
    const app = express();
    app.use(express.json());
    app.use(
      actorMiddleware(db, {
        deploymentMode: "authenticated",
        resolveSession: async (req) => {
          const uid = req.header("x-test-user-id");
          if (!uid) return null;
          return {
            session: { id: `sess-${uid}`, userId: uid },
            user: { id: uid, name: uid, email: `${uid}@example.test` },
          };
        },
      }),
    );
    app.use(
      "/api",
      headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }),
    );
    app.use(errorHandler);

    const taggedPost = {
      channel: "eng/perf",
      text: "Pre-upgrade tagged post",
      labels: { env: "prod" },
      tagLabels: ["fast-path"],
      idempotencyKey: "pre-upgrade-tagged-1",
    };
    const firstRes = await request(app)
      .post(`/api/companies/${companyId}/channels/posts`)
      .set("x-test-user-id", ownerUserId)
      .send(taggedPost)
      .expect(201);

    // Store the row as the server did before unified labels: kv_labels held
    // only the valued labels (the tag lived in issue_labels alone), and the
    // fingerprint is the one that server stored for exactly this request.
    await db
      .update(issues)
      .set({
        kvLabels: { env: "prod" },
        originFingerprint:
          "de6b54907755d9a0c99771c1256b9acffdde61cb0128e06c0a3f7563220757db",
      })
      .where(eq(issues.id, firstRes.body.id));

    // The client retries with its original idempotency key after the upgrade.
    const replayRes = await request(app)
      .post(`/api/companies/${companyId}/channels/posts`)
      .set("x-test-user-id", ownerUserId)
      .send(taggedPost)
      .expect(200);
    expect(replayRes.body.id).toBe(firstRes.body.id);
    expect(replayRes.body.kvLabels).toEqual({ env: "prod", "fast-path": "" });
    expect(replayRes.body.tagLabels).toEqual(["fast-path"]);

    // A post made now replays on an identical request and still conflicts
    // on a different one, including a different tag.
    const freshPost = { ...taggedPost, idempotencyKey: "post-upgrade-tagged-1" };
    const freshRes = await request(app)
      .post(`/api/companies/${companyId}/channels/posts`)
      .set("x-test-user-id", ownerUserId)
      .send(freshPost)
      .expect(201);
    const freshReplay = await request(app)
      .post(`/api/companies/${companyId}/channels/posts`)
      .set("x-test-user-id", ownerUserId)
      .send(freshPost)
      .expect(200);
    expect(freshReplay.body.id).toBe(freshRes.body.id);
    const otherTag = await request(app)
      .post(`/api/companies/${companyId}/channels/posts`)
      .set("x-test-user-id", ownerUserId)
      .send({ ...freshPost, tagLabels: ["slow-path"] })
      .expect(409);
    expect(otherTag.body.code).toBe("idempotency_conflict");
    const otherText = await request(app)
      .post(`/api/companies/${companyId}/channels/posts`)
      .set("x-test-user-id", ownerUserId)
      .send({ ...freshPost, text: "Different payload" })
      .expect(409);
    expect(otherText.body.code).toBe("idempotency_conflict");
  });
});
