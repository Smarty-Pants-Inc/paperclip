// Fork-only. Paid Google AI credits are off unless the person turned them on. A Google sign-in saved while the company
// allows paid use, and a company that then chooses Subscription only, must still run: the billing guard admits a
// sign-in whose paid credits are off, and still refuses one whose paid credits are on. The real save, company update,
// run admission (the connection selection a run makes) and board list run on an embedded database.
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, toolConnections, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { errorHandler } from "../middleware/index.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { companyService } from "../services/companies.js";

// The migration that records off for companies already on Subscription only before this change.
const backfill = path.resolve(import.meta.dirname, "../../../packages/db/src/migrations/0613_google_sign_in_credits_off.sql");

const signIn = JSON.stringify({
  client_id: "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com", client_secret: "fixture-client-secret",
  refresh_token: "fixture-refresh-token", token_uri: "https://oauth2.googleapis.com/token",
  scopes: ["https://www.googleapis.com/auth/cloud-platform", "https://www.googleapis.com/auth/userinfo.email", "https://www.googleapis.com/auth/aicode"],
});

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: Db;
let home: string;

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paid-credits-subscription-only-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  database = await startEmbeddedPostgresTestDatabase("paid-credits-subscription-only-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => {
  await db?.$client.end();
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

describe("Google sign-in paid credits on the board", () => {
  const companyId = randomUUID(), userId = randomUUID();
  const app = express();
  const base = `/api/companies/${companyId}`;

  beforeAll(async () => {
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

  it.each([
    { label: "a sign-in saved without a paid-credits choice", stored: {}, listed: false },
    { label: "a sign-in with paid credits off", stored: { usePaidCredits: false }, listed: false },
    { label: "a sign-in with paid credits on", stored: { usePaidCredits: true }, listed: true },
  ])("lists $label with usePaidCredits $listed", async ({ stored, listed }) => {
    // A real, credential-free shared grant, then Google sign-in fields including the legacy unset case.
    const { body: { connectionId } } = await request(app).post(`${base}/ai-connections`).send({
      name: "Google", ownership: "shared", provider: "openai", method: "api_key", allAgents: true,
      routing: { kind: "local", protocol: "responses", baseUrl: "http://localhost:5555", auth: "none" },
    }).expect(201);
    await db.update(toolConnections).set({ config: {
      ai: { provider: "google", method: "subscription", ...stored }, aiIsolatedSubscription: true,
    } }).where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.id, connectionId)));
    const { body } = await request(app).get(`${base}/ai-connections`).expect(200);
    expect((body.connections as Array<Record<string, unknown>>).find(account => account.id === connectionId)).toMatchObject({
      provider: "google", method: "subscription", usePaidCredits: listed,
    });
  });
});

describe("Google sign-in paid credits under Subscription only", () => {
  let sequence = 0;

  /** A company with the default billing policy (paid use allowed), its owner and an Antigravity agent. */
  async function company() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paid credits", issuePrefix: `PCS${++sequence}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Antigravity agent", adapterType: "paperclip_runner" });
    const connections = aiConnectionService(db);
    const save = () => connections.save(companyId, userId, { provider: "google", method: "subscription", name: "Google",
      ownership: "shared", agentIds: [], allAgents: true } as never, signIn);
    // The binding an agent holds for a shared Google sign-in, as the board saves it.
    const admit = ({ connectionId, grantId }: Awaited<ReturnType<typeof save>>) => connections.select({
      companyId, userId, agentId, adapterType: "antigravity_runtime",
      binding: { connectionId, grantId, provider: "google", method: "subscription", mode: "shared" },
    } as never);
    const listed = async (connectionId: string) => (await connections.list(companyId, userId)).find(account => account.id === connectionId);
    return { companyId, userId, connections, save, admit, listed };
  }

  it("runs a Google sign-in saved under the default policy after the company chooses Subscription only", async () => {
    const f = await company();
    const binding = await f.save();
    await companyService(db).update(f.companyId, { aiBillingPolicy: "subscription_only" });
    await expect(f.admit(binding)).resolves.toMatchObject({ connection: { id: binding.connectionId } });
    expect(await f.listed(binding.connectionId)).toMatchObject({ provider: "google", method: "subscription", usePaidCredits: false });
  }, 60_000);

  it("records off for an earlier sign-in without a choice, and still refuses paid credits that are on", async () => {
    const f = await company();
    // A sign-in saved before every save recorded a choice: the stored connection has no usePaidCredits.
    const earlier = await f.save();
    await db.update(toolConnections).set({ config: sql`${toolConnections.config} #- '{ai,usePaidCredits}'` })
      .where(and(eq(toolConnections.companyId, f.companyId), eq(toolConnections.id, earlier.connectionId)));
    const paid = await f.save();
    await f.connections.updateSettings(f.companyId, f.userId, paid.connectionId, { usePaidCredits: true }, { canManageShared: true });
    await companyService(db).update(f.companyId, { aiBillingPolicy: "subscription_only" });
    await expect(f.admit(earlier)).resolves.toMatchObject({ connection: { id: earlier.connectionId } });
    expect(await f.listed(earlier.connectionId)).toMatchObject({ usePaidCredits: false });
    await expect(f.admit(paid)).rejects.toMatchObject({ status: 422, details: expect.objectContaining({ code: "ai_billing_policy_subscription_only" }) });
    expect(await f.listed(paid.connectionId)).toMatchObject({ usePaidCredits: true });
  }, 60_000);

  it("runs an earlier sign-in of a company already on Subscription only once the backfill migration records off", async () => {
    const f = await company();
    // The state before this change: sign-ins saved without a choice, then Subscription only chosen.
    const earlier = await f.save();
    const paid = await f.save();
    await f.connections.updateSettings(f.companyId, f.userId, paid.connectionId, { usePaidCredits: true }, { canManageShared: true });
    await db.update(toolConnections).set({ config: sql`${toolConnections.config} #- '{ai,usePaidCredits}'` })
      .where(and(eq(toolConnections.companyId, f.companyId), eq(toolConnections.id, earlier.connectionId)));
    await db.update(companies).set({ aiBillingPolicy: "subscription_only" }).where(eq(companies.id, f.companyId));
    const refused = { status: 422, details: expect.objectContaining({ code: "ai_billing_policy_subscription_only" }) };
    await expect(f.admit(earlier)).rejects.toMatchObject(refused);

    await db.execute(sql.raw(await readFile(backfill, "utf8")));
    await expect(f.admit(earlier)).resolves.toMatchObject({ connection: { id: earlier.connectionId } });
    expect(await f.listed(earlier.connectionId)).toMatchObject({ usePaidCredits: false });
    // An explicit choice is left as it is, and the guard still refuses paid credits that are on.
    await expect(f.admit(paid)).rejects.toMatchObject(refused);
    expect(await f.listed(paid.connectionId)).toMatchObject({ usePaidCredits: true });
  }, 60_000);
});
