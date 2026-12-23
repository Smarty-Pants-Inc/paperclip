import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  companySecretVersions,
  companySecrets,
  createDb,
} from "@paperclipai/db";
import { secretRoutes } from "../routes/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { routeApp, seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;
const ONEPASSWORD_OUTPUT_MASK = "<concealed by 1Password>";
const ONEPASSWORD_OUTPUT_MASK_REFUSAL = "value is the 1Password output mask; write the secret from op read on stdin";

describeEmbeddedPostgres("secrets routes: 1Password output mask refusal", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-secrets-output-mask-routes-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    const started = await startEmbeddedPostgresTestDatabase("secrets-output-mask-routes");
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

  it("refuses a secret create whose value is the exact 1Password output mask, and stores nothing", async () => {
    const { companyId, actor } = await seedCompanyWithBoardAccess(db, "Mask create");
    const app = routeApp(db, actor, (database) => secretRoutes(database));

    const response = await request(app)
      .post(`/api/companies/${companyId}/secrets`)
      .send({
        name: `masked-${randomUUID()}`,
        provider: "local_encrypted",
        value: ONEPASSWORD_OUTPUT_MASK,
      });

    expect(response.status).toBe(422);
    expect(response.body).toEqual({
      error: ONEPASSWORD_OUTPUT_MASK_REFUSAL,
      details: { valueLength: ONEPASSWORD_OUTPUT_MASK.length },
    });

    const stored = await db.select().from(companySecrets).where(eq(companySecrets.companyId, companyId));
    expect(stored).toEqual([]);
    const versions = await db.select({ id: companySecretVersions.id })
      .from(companySecretVersions)
      .innerJoin(companySecrets, eq(companySecretVersions.secretId, companySecrets.id))
      .where(eq(companySecrets.companyId, companyId));
    expect(versions).toEqual([]);
  });

  it("refuses a secret rotate to the exact 1Password output mask, and keeps the stored value", async () => {
    const { companyId, actor } = await seedCompanyWithBoardAccess(db, "Mask rotate");
    const app = routeApp(db, actor, (database) => secretRoutes(database));
    const original = "original-secret-value";

    const created = await request(app)
      .post(`/api/companies/${companyId}/secrets`)
      .send({
        name: `rotate-masked-${randomUUID()}`,
        provider: "local_encrypted",
        value: original,
      });
    expect(created.status).toBe(201);

    const response = await request(app)
      .post(`/api/secrets/${created.body.id}/rotate`)
      .send({ value: ONEPASSWORD_OUTPUT_MASK });

    expect(response.status).toBe(422);
    expect(response.body).toEqual({
      error: ONEPASSWORD_OUTPUT_MASK_REFUSAL,
      details: { valueLength: ONEPASSWORD_OUTPUT_MASK.length },
    });

    const [stored] = await db.select().from(companySecrets).where(eq(companySecrets.id, created.body.id));
    expect(stored?.latestVersion).toBe(1);
    const versions = await db
      .select()
      .from(companySecretVersions)
      .where(eq(companySecretVersions.secretId, created.body.id));
    expect(versions).toHaveLength(1);
  });

  it("refuses a user secret value write that is the exact 1Password output mask, and stores nothing", async () => {
    const { companyId, actor } = await seedCompanyWithBoardAccess(db, "Mask user secret");
    const app = routeApp(db, actor, (database) => secretRoutes(database));

    const definitionResponse = await request(app)
      .post(`/api/companies/${companyId}/user-secret-definitions`)
      .send({
        key: "github_token",
        name: "GitHub token",
        provider: "local_encrypted",
      });
    expect(definitionResponse.status).toBe(201);

    const response = await request(app)
      .post(`/api/companies/${companyId}/me/user-secrets`)
      .send({
        definitionId: definitionResponse.body.id,
        value: ONEPASSWORD_OUTPUT_MASK,
      });

    expect(response.status).toBe(422);
    expect(response.body).toEqual({
      error: ONEPASSWORD_OUTPUT_MASK_REFUSAL,
      details: { valueLength: ONEPASSWORD_OUTPUT_MASK.length },
    });

    const stored = await db
      .select()
      .from(companySecrets)
      .where(eq(companySecrets.userSecretDefinitionId, definitionResponse.body.id));
    expect(stored).toEqual([]);
    const versions = await db.select({ id: companySecretVersions.id })
      .from(companySecretVersions)
      .innerJoin(companySecrets, eq(companySecretVersions.secretId, companySecrets.id))
      .where(eq(companySecrets.userSecretDefinitionId, definitionResponse.body.id));
    expect(versions).toEqual([]);
  });
});
