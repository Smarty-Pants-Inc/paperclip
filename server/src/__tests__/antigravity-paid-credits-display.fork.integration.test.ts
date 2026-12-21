// Fork-only. Paid Google AI credits are off unless the connection turned them on, and the board shows the setting the
// runtime uses. A Google sign-in saved without a paid-credits choice (a company that allows paid use leaves it unset)
// lists as off; an explicit false or true lists as saved. The real routes and service read an embedded database.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, createDb, startEmbeddedPostgresTestDatabase, toolConnections } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";

describe("Google sign-in paid credits on the board", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), userId = randomUUID();
  const app = express();
  const base = `/api/companies/${companyId}`;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("antigravity-paid-credits-display-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "PCD", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] };
      next();
    });
    app.use("/api", aiConnectionRoutes(db));
    app.use(errorHandler);
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  it.each([
    { label: "a sign-in saved without a paid-credits choice", stored: {}, listed: false },
    { label: "a sign-in with paid credits off", stored: { usePaidCredits: false }, listed: false },
    { label: "a sign-in with paid credits on", stored: { usePaidCredits: true }, listed: true },
  ])("lists $label with usePaidCredits $listed", async ({ stored, listed }) => {
    // A real, credential-free shared grant, then the connection fields the save path writes for a Google sign-in. The
    // save path leaves usePaidCredits out when the company allows paid use and nobody chose.
    const { body: { connectionId } } = await request(app).post(`${base}/ai-connections`).send({
      name: "Google", ownership: "shared", provider: "openai", method: "api_key", allAgents: true,
      routing: { kind: "local", protocol: "responses", baseUrl: "http://localhost:5555", auth: "none" },
    }).expect(201);
    await db.update(toolConnections).set({ config: {
      ai: { provider: "google", method: "subscription", ...stored }, aiIsolatedSubscription: true,
    } }).where(eq(toolConnections.id, connectionId));
    const { body } = await request(app).get(`${base}/ai-connections`).expect(200);
    expect((body.connections as Array<Record<string, unknown>>).find(account => account.id === connectionId)).toMatchObject({
      provider: "google", method: "subscription", usePaidCredits: listed,
    });
  });
});
