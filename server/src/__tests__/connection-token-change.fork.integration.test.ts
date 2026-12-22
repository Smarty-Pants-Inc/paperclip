import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  companies, companySecrets, companySecretVersions, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";

const original = randomUUID();
const replacement = randomUUID();
const digest = (value: string) => createHash("sha256").update(value).digest("hex");
const field = "credentials.authorization";

describe("Change sign-in method on a connected custom app", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const board = express();
  let link: string;
  const received: string[] = [];
  // A private, one-tool MCP endpoint. Only the two synthetic keys work.
  const app = createServer(async (req, res) => {
    const key = [original, replacement].find((value) => req.headers.authorization === `Bearer ${value}`);
    if (!key) return res.writeHead(403).end();
    if (req.method !== "POST") return res.writeHead(405).end();
    let body = "";
    for await (const chunk of req) body += chunk;
    const { id, method, params } = JSON.parse(body);
    if (id == null) return res.writeHead(202).end();
    if (method === "tools/list") received.push(key === original ? "original" : "replacement");
    const result = method === "initialize"
      ? { protocolVersion: params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "Kites", version: "1" } }
      : { tools: [{ name: "list_kites", description: "List kites", inputSchema: { type: "object" } }] };
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id, result }));
  });

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("connection-key-", { localOnly: true });
    db = createDb(database.connectionString);
    board.use(express.json(), actorMiddleware(db, { deploymentMode: "local_trusted" }));
    board.use("/api", toolAccessRoutes(db, { deploymentMode: "local_trusted", deploymentExposure: "private" }), secretRoutes(db));
    board.use(errorHandler);
    app.listen(0, "127.0.0.1");
    await once(app, "listening");
    const address = app.address();
    if (!address || typeof address === "string") throw new Error("No MCP port");
    link = `http://127.0.0.1:${address.port}/mcp`;
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    if (app.listening) await new Promise<void>((resolve) => app.close(() => resolve()));
    await database?.cleanup();
  });

  async function connect(grantKind: "organization" | "user" = "organization") {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Kites", issuePrefix: `KT${companyId.slice(0, 6).toUpperCase()}` });
    const path = `/api/companies/${companyId}/tools/apps`;
    const input = { name: "Kites", link, authMode: "bearer", grantKind };
    const { body } = await request(board).post(`${path}/connect`)
      .send({ ...input, credentialValues: { [field]: original } }).expect(201);
    const id: string = body.connectionId;
    const finish = () => request(board).post(`${path}/${id}/finish`)
      .send({ access: "all_agents", enabledCatalogEntryIds: body.catalog.map((entry: { id: string }) => entry.id) }).expect(200);
    await finish();
    const change = (value: string) => request(board).post(`${path}/connect`)
      .send({ ...input, applicationId: body.application.id, reconnectConnectionId: id, credentialValues: { [field]: value } });
    const url = `/api/tool-connections/${id}`;
    const check = async (expected: string) => {
      received.length = 0;
      const response = await request(board).post(`${url}/health-check`);
      expect(response.status, response.body.details?.code).toBe(200);
      expect([...new Set(received)]).toEqual([expected]);
    };
    const secrets = () => db.select({ id: companySecrets.id, key: companySecrets.key, name: companySecrets.name,
      latestVersion: companySecrets.latestVersion }).from(companySecrets).where(eq(companySecrets.companyId, companyId));
    const versions = async () => {
      const rows = await db.select({ id: companySecrets.id, version: companySecretVersions.version,
        status: companySecretVersions.status, hash: companySecretVersions.valueSha256 })
        .from(companySecrets).innerJoin(companySecretVersions, eq(companySecrets.id, companySecretVersions.secretId))
        .where(eq(companySecrets.companyId, companyId)).orderBy(companySecretVersions.version);
      return rows.map(({ hash, ...row }) => ({ ...row,
        value: hash === digest(original) ? "original" : hash === digest(replacement) ? "replacement" : "unknown" }));
    };
    const [secret] = await secrets();
    const expectRotated = async () => {
      await check("replacement");
      expect(await versions()).toEqual([
        { id: secret.id, version: 1, value: "original", status: "previous" },
        { id: secret.id, version: 2, value: "replacement", status: "current" },
      ]);
      const expected = [{ ...secret, latestVersion: 2 }];
      expect(await secrets()).toEqual(expected);
      if (grantKind === "organization") {
        const list = await request(board).get(`/api/companies/${companyId}/secrets`).expect(200);
        expect(list.body).toMatchObject(expected);
      }
    };
    return { id, url, change, finish, check, secrets, versions, secret, expectRotated };
  }

  it("creates just one App key at version 1", async () => {
    const { secrets, versions, secret, check } = await connect();
    expect(await secrets()).toEqual([{ ...secret, key: expect.stringMatching(/^tool_app\..+\.credentials_authorization$/), latestVersion: 1 }]);
    expect(await versions()).toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
    await check("original");
  });

  it.each(["organization", "user"] as const)("versions the same %s key when Check link accepts the token", async (kind) => {
    const { id, change, finish, expectRotated } = await connect(kind);
    const result = await change(replacement).expect(201);
    expect(result.body.connectionId).toBe(id);
    await finish();
    await expectRotated();
  });

  it("keeps the working key when Check link rejects the new token", async () => {
    const { change, secret, secrets, versions, check } = await connect();
    await change(randomUUID()).expect(502);
    expect(await secrets()).toEqual([secret]);
    expect(await versions()).toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
    await check("original");
  });

  it("still versions the key through Secrets → Replace value", async () => {
    const { secret, expectRotated } = await connect();
    await request(board).post(`/api/secrets/${secret.id}/rotate`).send({ value: replacement }).expect(200);
    await expectRotated();
  });

  it("archives the connection and removes its owned key on disconnect", async () => {
    const { url, secrets } = await connect();
    const result = await request(board).delete(url).expect(200);
    expect(result.body).toMatchObject({ status: "archived", removal: { secretsRevoked: 1 } });
    expect(await secrets()).toEqual([]);
  });
});
