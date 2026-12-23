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
const PREFIXED_ONEPASSWORD_OUTPUT_MASK = `x${ONEPASSWORD_OUTPUT_MASK}`;
const ONEPASSWORD_OUTPUT_MASK_REFUSAL = "value is the 1Password output mask; write the secret from op read on stdin";

describeEmbeddedPostgres("company import: adapter config 1Password output mask refusal", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-company-import-adapter-config-output-mask-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    const started = await startEmbeddedPostgresTestDatabase("company-import-adapter-config-output-mask");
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
            "      type: hermes_gateway",
            "      config:",
            "        apiBaseUrl: \"http://127.0.0.1:8642\"",
            `        apiKey: "${apiKeyValue}"`,
            "",
          ].join("\n"),
        },
      },
      include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId },
      collisionStrategy: "replace",
      nameOverrides: { "imported-twin": "Renamed by import" },
    };
  }

  async function seedCompanyWithExistingAgent() {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Import adapter mask target",
      issuePrefix: `M${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    const [existingAgent] = await db.insert(agents).values({
      companyId,
      name: "Imported twin",
      adapterType: "claude_local",
      adapterConfig: {},
    }).returning();
    return { companyId, existingAgent: existingAgent! };
  }

  it("refuses an adapter config secret field that is the exact 1Password output mask before any write", async () => {
    const { companyId, existingAgent } = await seedCompanyWithExistingAgent();
    const app = createApp(companyId);

    const refused = await request(app)
      .post("/api/companies/import")
      .send(importBundle(companyId, ONEPASSWORD_OUTPUT_MASK));

    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body).toEqual({
      error: ONEPASSWORD_OUTPUT_MASK_REFUSAL,
      details: { valueLength: Buffer.byteLength(ONEPASSWORD_OUTPUT_MASK, "utf8") },
    });
    expect(JSON.stringify(refused.body)).not.toContain(ONEPASSWORD_OUTPUT_MASK);

    const agentsAfterRefusal = await db.select().from(agents).where(eq(agents.companyId, companyId));
    expect(agentsAfterRefusal).toHaveLength(1);
    expect(agentsAfterRefusal[0]?.id).toBe(existingAgent.id);
    expect(agentsAfterRefusal[0]?.name).toBe("Imported twin");
    expect(await db.select().from(companySecrets).where(eq(companySecrets.companyId, companyId))).toEqual([]);
    const versionsAfterRefusal = await db
      .select({ id: companySecretVersions.id })
      .from(companySecretVersions)
      .innerJoin(companySecrets, eq(companySecretVersions.secretId, companySecrets.id))
      .where(eq(companySecrets.companyId, companyId));
    expect(versionsAfterRefusal).toEqual([]);
  });

  it("accepts a prefixed near-match adapter config secret field, as persistence allows it", async () => {
    const { companyId, existingAgent } = await seedCompanyWithExistingAgent();
    const app = createApp(companyId);

    const accepted = await request(app)
      .post("/api/companies/import")
      .send(importBundle(companyId, PREFIXED_ONEPASSWORD_OUTPUT_MASK));

    expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);
    const [updatedAgent] = await db.select().from(agents).where(eq(agents.id, existingAgent.id));
    expect(updatedAgent?.name).toBe("Renamed by import");
    expect(updatedAgent?.adapterType).toBe("hermes_gateway");
    expect(updatedAgent?.adapterConfig).toMatchObject({
      apiBaseUrl: "http://127.0.0.1:8642",
      apiKey: { type: "secret_ref" },
    });
    expect((updatedAgent?.adapterConfig as Record<string, unknown>).apiKey).not.toHaveProperty("value", PREFIXED_ONEPASSWORD_OUTPUT_MASK);
    const storedSecrets = await db.select().from(companySecrets).where(eq(companySecrets.companyId, companyId));
    expect(storedSecrets).toHaveLength(1);
  });
});
