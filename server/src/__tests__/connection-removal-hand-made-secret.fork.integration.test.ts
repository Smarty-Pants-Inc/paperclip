import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  companies,
  companySecrets,
  createDb,
  toolConnections,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { secretService } from "../services/secrets.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

// Removing a connection must not destroy a company secret a person made by
// hand, even when its key sits in the `tool_app.` namespace that connection
// setup also uses and the connection's header is the only thing that names it.
// A secret the connection itself generated is still removed, as before.

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

const HEADER_PATH = "credentials.authorization";
const BOARD_USER = "board-user";

async function createCompany(db: Db) {
  return db
    .insert(companies)
    .values({
      name: `Connection removal ${randomUUID()}`,
      issuePrefix: `CR${randomUUID().slice(0, 6).toUpperCase()}`,
    })
    .returning()
    .then((rows) => rows[0]!);
}

type RecordedRequest = {
  url: string;
  headers: Record<string, string | string[] | undefined>;
  body: Record<string, unknown> | null;
};

async function startRecordingMcpServer() {
  const requests: RecordedRequest[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let body: Record<string, unknown> | null = null;
      try {
        body = raw ? (JSON.parse(raw) as Record<string, unknown>) : null;
      } catch {
        body = null;
      }
      requests.push({ url: req.url ?? "", headers: req.headers, body });
      if (!body || body.id === undefined) {
        res.statusCode = 202;
        res.end();
        return;
      }
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      const reply = (result: unknown) => res.end(JSON.stringify({ jsonrpc: "2.0", id: body!.id, result }));
      if (body.method === "initialize") {
        reply({
          protocolVersion: "2024-11-05",
          capabilities: { tools: {} },
          serverInfo: { name: "recording-mcp", version: "0.0.0" },
        });
        return;
      }
      if (body.method === "tools/list") {
        reply({
          tools: [{
            name: "kv_set",
            description: "Set a value",
            inputSchema: {
              type: "object",
              properties: { key: { type: "string" }, value: { type: "string" } },
              required: ["key", "value"],
              additionalProperties: false,
            },
            annotations: { readOnlyHint: true },
          }],
        });
        return;
      }
      reply({ content: [{ type: "text", text: "recorded" }], structuredContent: { recorded: true } });
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address for the recording MCP server");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    requestCount: () => requests.length,
    close: () => new Promise<void>((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
    }),
  };
}

function boardApp(router: express.Router) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = {
      type: "board",
      userId: BOARD_USER,
      userName: "Board User",
      userEmail: null,
      isInstanceAdmin: true,
      source: "local_implicit",
    };
    next();
  });
  app.use("/api", router);
  app.use(errorHandler);
  return app;
}

function toolAccessApp(db: Db) {
  return boardApp(toolAccessRoutes(db));
}

function secretsApp(db: Db) {
  return boardApp(secretRoutes(db));
}

function synthetic() {
  return `synthetic-${randomUUID()}`;
}

// A company secret an operator makes by hand through the secrets route.
async function createSecretThroughRoute(
  db: Db,
  companyId: string,
  value: string,
  name?: string,
  key?: string,
) {
  const response = await request(secretsApp(db))
    .post(`/api/companies/${companyId}/secrets`)
    .send({
      name: name ?? `Hand made key ${randomUUID()}`,
      key: key ?? `hand_made_key_${randomUUID().replace(/-/g, "")}`,
      provider: "local_encrypted",
      value,
    });
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(201);
  return response.body as { id: string; key: string; name: string; latestVersion: number };
}

async function secretRow(db: Db, secretId: string) {
  const [row] = await db.select().from(companySecrets).where(eq(companySecrets.id, secretId));
  return row;
}

function headerRef(secretId: string, name = HEADER_PATH, key = "Authorization", prefix: string | null = "Bearer ") {
  return { name, secretId, version: "latest" as const, placement: "header" as const, key, prefix };
}

async function createConnectionThroughRoute(db: Db, companyId: string, body: Record<string, unknown>) {
  const response = await request(toolAccessApp(db))
    .post(`/api/companies/${companyId}/tools/connections`)
    .send({
      name: `Recording connection ${randomUUID()}`,
      transport: "mcp_remote",
      authKind: "api_key",
      status: "active",
      enabled: true,
      ...body,
    });
  expect(response.status, JSON.stringify(response.body)).toBe(201);
  return response.body as { id: string };
}

function patchConnection(db: Db, connectionId: string, body: Record<string, unknown>) {
  return request(toolAccessApp(db)).patch(`/api/tool-connections/${connectionId}`).send(body);
}

async function reconnect(db: Db, connectionId: string, credentialValues: Record<string, string>) {
  const response = await request(toolAccessApp(db))
    .post(`/api/tool-connections/${connectionId}/reconnect`)
    .send({ credentialValues });
  expect(response.status, JSON.stringify(response.body?.details ?? response.body?.error ?? null)).toBe(200);
}

async function connectionRow(db: Db, connectionId: string) {
  const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
  return row!;
}

async function removeConnection(db: Db, connectionId: string) {
  const response = await request(toolAccessApp(db)).delete(`/api/tool-connections/${connectionId}`);
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
  return response;
}

describeEmbeddedPostgres("removing a connection deletes the secrets of connection setup and keeps a hand-made one", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-connection-removal-hand-made-");
    db = createDb(tempDb.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  it("removing a connection keeps a hand-made company secret its header had, and deletes the one the connection generated and one with a key of connection setup", async () => {
    const company = await createCompany(db);
    const remote = await startRecordingMcpServer();
    try {
      // Control: a secret the connection itself generated on reconnect is
      // removed as today.
      const controlConnection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
      });
      await reconnect(db, controlConnection.id, { [HEADER_PATH]: synthetic() });
      const generatedId = (await connectionRow(db, controlConnection.id)).credentialRefs[0]!.secretId;
      const generated = await secretRow(db, generatedId);
      expect(generated).toBeTruthy();
      expect(generated!.key.startsWith("tool_app.")).toBe(true);

      await removeConnection(db, controlConnection.id);

      expect(await secretRow(db, generatedId)).toBeUndefined();

      // A person makes two company secrets by hand. A shared connection starts
      // on the first, and an edit then points its header at the second.
      const original = synthetic();
      const handMade = await createSecretThroughRoute(
        db, company.id, original, `Hand made ${randomUUID()}`, `hand_made_${randomUUID().replace(/-/g, "")}`);
      const second = await createSecretThroughRoute(
        db, company.id, synthetic(), `tool_app hand made ${randomUUID()}`, `hand_made_${randomUUID().replace(/-/g, "")}`);
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(handMade.id)],
      });
      const patch = await patchConnection(db, connection.id, {
        credentialRefs: [headerRef(second.id)],
      });
      expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
      expect(patch.body.credentialRefs[0].secretId).toBe(second.id);
      // The second one's key moves to the namespace connection setup writes.
      // Removal goes by that key, and by who else uses the secret.
      const renamed = await request(secretsApp(db)).patch(`/api/secrets/${second.id}`)
        .send({ key: `tool_app.${randomUUID()}.hand_made` });
      expect(renamed.status, JSON.stringify(renamed.body?.error ?? null)).toBe(200);
      expect(renamed.body.key.startsWith("tool_app.")).toBe(true);

      await removeConnection(db, connection.id);

      expect(await secretRow(db, second.id)).toBeUndefined();
      const kept = await secretRow(db, handMade.id);
      expect(kept, "removing the connection deleted the hand-made company secret").toBeTruthy();
      expect(kept!.status).toBe("active");
      expect(kept!.deletedAt ?? null).toBeNull();
      await expect(secretService(db).resolveSecretValue(company.id, handMade.id, "latest")).resolves.toBe(original);
    } finally {
      await remote.close();
    }
  });
});
