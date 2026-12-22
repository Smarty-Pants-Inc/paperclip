import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companySecretVersions,
  companySecrets,
  createDb,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { secretRoutes } from "../routes/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;
const ONEPASSWORD_OUTPUT_MASK = "<concealed by 1Password>";
const ONEPASSWORD_OUTPUT_MASK_REFUSAL = "value is the 1Password output mask; write the secret from op read on stdin";

describeEmbeddedPostgres("company import: 1Password output mask refusal changes nothing", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-company-import-output-mask-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    const started = await startEmbeddedPostgresTestDatabase("company-import-output-mask");
    stopDb = started.cleanup;
    db = createDb(started.connectionString);
  });

  afterEach(async () => {
    await db.execute(sql`truncate companies cascade`);
  });

  afterAll(async () => {
    await stopDb?.();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  function createApp(companyId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board",
        userId: "local-board",
        source: "local_implicit",
        isInstanceAdmin: true,
        companyIds: [companyId],
      };
      next();
    });
    app.use("/api/companies", companyRoutes(db));
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function importBundle(companyId: string, apiKeyValue: string) {
    return {
      source: {
        type: "inline",
        files: {
          "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
          "agents/imported-twin/AGENTS.md": '---\nname: "Imported twin"\nrole: engineer\n---\nTwin.',
          ".paperclip.yaml": [
            "schema: paperclip/v1",
            "agents:",
            "  imported-twin:",
            "    adapter:",
            "      type: claude_local",
            "      config: {}",
            "    inputs:",
            "      env:",
            "        ANTHROPIC_API_KEY:",
            "          kind: secret",
            "          requirement: required",
            "",
          ].join("\n"),
        },
      },
      include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId },
      collisionStrategy: "replace",
      nameOverrides: { "imported-twin": "Renamed by import" },
      secretValues: { "agent:imported-twin:ANTHROPIC_API_KEY": apiKeyValue },
    };
  }

  it("returns 422 and leaves the agent name, agent count and secret rows unchanged; a corrected retry makes ONE agent", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Import mask target",
      issuePrefix: `M${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    const [existingAgent] = await db.insert(agents).values({
      companyId,
      name: "Imported twin",
      adapterType: "claude_local",
      adapterConfig: {},
    }).returning();
    const app = createApp(companyId);

    const seededSecret = await request(app)
      .post(`/api/companies/${companyId}/secrets`)
      .send({
        name: "Existing unrelated secret",
        key: "existing_unrelated",
        provider: "local_encrypted",
        value: "existing-secret-value",
      });
    expect(seededSecret.status).toBe(201);

    const secretsBefore = await db.select().from(companySecrets).where(eq(companySecrets.companyId, companyId));
    const versionsBefore = await db
      .select()
      .from(companySecretVersions)
      .innerJoin(companySecrets, eq(companySecretVersions.secretId, companySecrets.id))
      .where(eq(companySecrets.companyId, companyId));
    expect(secretsBefore).toHaveLength(1);
    expect(versionsBefore).toHaveLength(1);

    const refused = await request(app)
      .post("/api/companies/import")
      .send(importBundle(companyId, ONEPASSWORD_OUTPUT_MASK));

    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body).toEqual({
      error: ONEPASSWORD_OUTPUT_MASK_REFUSAL,
      details: { valueLength: ONEPASSWORD_OUTPUT_MASK.length },
    });

    const agentsAfterRefusal = await db.select().from(agents).where(eq(agents.companyId, companyId));
    expect(agentsAfterRefusal).toHaveLength(1);
    expect(agentsAfterRefusal[0]?.id).toBe(existingAgent!.id);
    expect(agentsAfterRefusal[0]?.name).toBe("Imported twin");

    const secretsAfterRefusal = await db.select().from(companySecrets).where(eq(companySecrets.companyId, companyId));
    expect(secretsAfterRefusal).toEqual(secretsBefore);
    const versionsAfterRefusal = await db
      .select()
      .from(companySecretVersions)
      .innerJoin(companySecrets, eq(companySecretVersions.secretId, companySecrets.id))
      .where(eq(companySecrets.companyId, companyId));
    expect(versionsAfterRefusal).toEqual(versionsBefore);

    const corrected = await request(app)
      .post("/api/companies/import")
      .send(importBundle(companyId, "corrected-secret-value"));

    expect(corrected.status, JSON.stringify(corrected.body)).toBe(200);
    const agentsAfterRetry = await db.select().from(agents).where(eq(agents.companyId, companyId));
    expect(agentsAfterRetry).toHaveLength(1);
    expect(agentsAfterRetry[0]?.id).toBe(existingAgent!.id);
    expect(agentsAfterRetry[0]?.name).toBe("Renamed by import");
    const secretsAfterRetry = await db.select().from(companySecrets).where(eq(companySecrets.companyId, companyId));
    expect(secretsAfterRetry).toHaveLength(2);
  });
});
