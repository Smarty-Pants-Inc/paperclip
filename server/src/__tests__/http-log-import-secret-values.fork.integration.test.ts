import { randomUUID } from "node:crypto";
import { Writable } from "node:stream";
import express from "express";
import pino from "pino";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb } from "@paperclipai/db";
import { HTTP_LOG_REDACT_PATHS } from "../middleware/http-log-redaction.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createHttpLogger } from "../middleware/logger.js";
import { agentRoutes } from "../routes/agents.js";
import { companyRoutes } from "../routes/companies.js";
import { environmentRoutes } from "../routes/environments.js";
import { teamsCatalogRoutes } from "../routes/teams-catalog.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real company import, team install, environment and agent routes on a real database, behind the real HTTP logger:
// a request they refuse must not copy secret values keyed by caller-chosen names (an import's `secretValues`, an
// environment's `envVars`, an adapter config's `env`) into its failure log line. The values are fake.
const FAKE_SECRET = "FAKE-NOT-A-SECRET-123";
const support = await getEmbeddedPostgresTestSupport();
const describePg = support.supported ? describe : describe.skip;

describePg("failure logs of company imports and team installs", () => {
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-import-log-redaction-");
    db = createDb(tempDb.connectionString, { maxConnections: 4, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.insert(companies).values({ id: companyId, name: "Import log", issuePrefix: `L${companyId.slice(0, 6)}`, requireBoardApprovalForNewAgents: false });
  }, 120_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  function appLoggingTo(chunks: string[]) {
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "local-board", source: "local_implicit", isInstanceAdmin: true } as typeof req.actor;
      next();
    });
    app.use("/api/companies", companyRoutes(db));
    app.use("/api", teamsCatalogRoutes(db));
    app.use("/api", environmentRoutes(db));
    app.use("/api", agentRoutes(db, {}));
    app.use(errorHandler);
    return app;
  }

  it.each([
    ["a company import the route refuses", (id: string) => `/api/companies/${id}/imports/apply`, {
      source: { type: "inline", files: {} },
      target: { mode: "existing_company", companyId: randomUUID() },
      secretValues: { OPENAI_API_KEY: FAKE_SECRET },
    }, 403],
    ["a team install for an unknown team", (id: string) => `/api/companies/${id}/teams/catalog/no-such-team/install`, {
      secretValues: { OPENAI_API_KEY: FAKE_SECRET },
    }, 404],
    ["an environment the route rejects", (id: string) => `/api/companies/${id}/environments`, {
      name: "probe", driver: "no-such-driver", envVars: { OPENAI_API_KEY: FAKE_SECRET },
    }, 400],
    ["an agent with an unknown adapter", (id: string) => `/api/companies/${id}/agents`, {
      name: "probe", role: "engineer", adapterType: "no-such-adapter", adapterConfig: { env: { OPENAI_API_KEY: FAKE_SECRET } },
    }, 422],
  ] as const)("keeps secret values out of the failure log of %s", async (_label, path, body, expectedStatus) => {
    const chunks: string[] = [];
    const response = await request(appLoggingTo(chunks)).post(path(companyId)).send(body);

    expect(response.status).toBe(expectedStatus);
    const output = chunks.join("");
    expect(output, "the fake secret value").not.toContain(FAKE_SECRET);
    const failures = output.trim().split("\n").filter(Boolean).map((line) => JSON.parse(line))
      .filter((entry) => entry.reqBody !== undefined);
    expect(failures).toHaveLength(1);
    // A company import is a person-text route: its whole failure body is suppressed, secret values with it.
    if (path(companyId).includes("/imports/")) {
      expect(failures[0].reqBody).toBe("[REDACTED]");
      return;
    }
    if ("secretValues" in body) expect(failures[0].reqBody.secretValues).toBe("[REDACTED]");
    // Variable names stay for diagnosis; their values are redacted.
    if ("envVars" in body) expect(failures[0].reqBody.envVars).toEqual({ OPENAI_API_KEY: "[REDACTED]" });
    if ("adapterConfig" in body) expect(failures[0].reqBody.adapterConfig.env).toEqual({ OPENAI_API_KEY: "[REDACTED]" });
    // The rest of the body stays for diagnosis.
    if ("target" in body) expect(failures[0].reqBody.target.mode).toBe("existing_company");
    if ("name" in body) expect(failures[0].reqBody.name).toBe("probe");
  });
});
