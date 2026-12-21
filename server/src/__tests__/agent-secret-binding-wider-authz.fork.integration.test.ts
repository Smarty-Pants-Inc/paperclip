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
  authUsers,
  companies,
  companyMemberships,
  companySecretBindings,
  createDb,
  projects,
} from "@paperclipai/db";
import { accessService } from "../services/access.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentRoutes } from "../routes/agents.js";
import { companyRoutes } from "../routes/companies.js";
import { secretService } from "../services/secrets.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping wider agent secret binding authorization tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("wider agent secret binding authorization", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-secret-binding-wider-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-secret-binding-wider-");
    db = createDb(tempDb.connectionString);
  }, 120_000);

  afterEach(async () => {
    await db.execute(sql`TRUNCATE TABLE companies, "user" CASCADE`);
  });

  afterAll(async () => {
    await tempDb?.cleanup();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  async function seed() {
    const companyId = randomUUID();
    const userId = randomUUID();
    const agentId = randomUUID();
    const ceoAgentId = randomUUID();
    await db.insert(authUsers).values({
      id: userId,
      name: "Board Owner",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Wider secret binding company",
      issuePrefix: `W${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false,
    });
    const [membership] = await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      membershipRole: "owner",
      status: "active",
    }).returning();
    await accessService(db).setMemberPermissions(
      companyId,
      membership!.id,
      [{ permissionKey: "tasks:assign" }, { permissionKey: "agents:configure" }, { permissionKey: "agents:create" }],
      userId,
    );
    await db.insert(agents).values([
      {
        id: agentId,
        companyId,
        name: "Hiring agent",
        role: "engineer",
        status: "active",
        adapterType: "codex_local",
        adapterConfig: {},
        runtimeConfig: {},
        permissions: { canCreateAgents: true },
      },
      {
        id: ceoAgentId,
        companyId,
        name: "CEO agent",
        role: "ceo",
        status: "active",
        adapterType: "codex_local",
        adapterConfig: {},
        runtimeConfig: {},
        permissions: { canCreateAgents: true },
      },
    ]);
    const secret = await secretService(db).create(companyId, {
      name: "Company API key",
      key: "COMPANY_API_KEY",
      provider: "local_encrypted",
      value: "fixture-secret-value",
    });
    return { companyId, userId, agentId, ceoAgentId, secretId: secret.id };
  }

  function createApp(actor: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = actor;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use("/api/companies", companyRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function agentActor(fixture: Awaited<ReturnType<typeof seed>>, agentId = fixture.agentId) {
    return {
      type: "agent",
      agentId,
      companyId: fixture.companyId,
      keyScope: { kind: "standard" },
      source: "agent_key",
    };
  }

  function boardActor(fixture: Awaited<ReturnType<typeof seed>>) {
    return {
      type: "board",
      userId: fixture.userId,
      companyIds: [fixture.companyId],
      source: "session",
    };
  }

  function localBoardActor() {
    return { type: "board", userId: "local-board", source: "local_implicit" };
  }

  function secretRef(secretId: string, version: string | number = "latest") {
    return {
      type: "secret_ref",
      secretId,
      version,
      projectionClass: "unclassified",
      projectionAllowlistKey: null,
    };
  }

  function projectImportBody(companyId: string, secretId: string) {
    return {
      source: {
        type: "inline",
        files: {
          "COMPANY.md": "---\nname: Import\nincludes:\n  - projects/app/PROJECT.md\n---\n",
          "projects/app/PROJECT.md": "---\nname: App\nslug: app\n---\n\n# App\n",
          ".paperclip.yaml": [
            "schema: paperclip/v1",
            "projects:",
            "  app:",
            "    env:",
            "      OPENAI_API_KEY:",
            "        type: secret_ref",
            `        secretId: ${secretId}`,
            "        version: latest",
            "",
          ].join("\n"),
        },
      },
      include: { company: false, agents: false, projects: true, issues: false },
      target: { mode: "existing_company", companyId },
      collisionStrategy: "rename",
    };
  }

  function agentImportBody(companyId: string, secretId: string) {
    return {
      source: {
        type: "inline",
        files: {
          "COMPANY.md": "---\nname: Import\nincludes:\n  - agents/coder/AGENTS.md\n---\n",
          "agents/coder/AGENTS.md": "---\nname: Coder\nslug: coder\nkind: agent\n---\n\n# Coder\n",
          ".paperclip.yaml": [
            "schema: paperclip/v1",
            "agents:",
            "  coder:",
            "    adapter:",
            "      type: codex_local",
            "      config:",
            "        env:",
            "          OPENAI_API_KEY:",
            "            type: secret_ref",
            `            secretId: ${secretId}`,
            "            version: latest",
            "",
          ].join("\n"),
        },
      },
      include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId },
      collisionStrategy: "rename",
    };
  }

  it("refuses an agent adding a company secret binding to its adapterConfig.env and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture)))
      .patch(`/api/agents/${fixture.agentId}`)
      .send({ adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } } });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    const [agent] = await db.select().from(agents).where(eq(agents.id, fixture.agentId));
    expect((agent?.adapterConfig as Record<string, unknown> | undefined)?.env ?? null).toBeNull();
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("refuses an agent hiring an agent with a company secret binding and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/agent-hires`)
      .send({
        name: "Hired child",
        role: "engineer",
        adapterType: "codex_local",
        adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } },
      });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    expect(await db.select().from(agents).where(eq(agents.companyId, fixture.companyId))).toHaveLength(2);
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("refuses an agent directly creating an agent with a company secret binding and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/agents`)
      .send({
        name: "Created child",
        role: "engineer",
        adapterType: "codex_local",
        adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } },
      });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    expect(await db.select().from(agents).where(eq(agents.companyId, fixture.companyId))).toHaveLength(2);
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("refuses an agent CEO importing a project with a company secret env binding and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture, fixture.ceoAgentId)))
      .post(`/api/companies/${fixture.companyId}/imports/apply`)
      .send(projectImportBody(fixture.companyId, fixture.secretId));

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    expect(await db.select().from(projects).where(eq(projects.companyId, fixture.companyId))).toEqual([]);
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("refuses an agent CEO importing an agent with a company secret env binding and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture, fixture.ceoAgentId)))
      .post(`/api/companies/${fixture.companyId}/imports/apply`)
      .send(agentImportBody(fixture.companyId, fixture.secretId));

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    expect(await db.select().from(agents).where(eq(agents.companyId, fixture.companyId))).toHaveLength(2);
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("allows a board user to bind a company secret on an agent, on a hire, and on a direct create", async () => {
    const fixture = await seed();
    const patched = await request(createApp(boardActor(fixture)))
      .patch(`/api/agents/${fixture.agentId}`)
      .send({ adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } } });
    expect(patched.status, JSON.stringify(patched.body)).toBe(200);
    const [agent] = await db.select().from(agents).where(eq(agents.id, fixture.agentId));
    expect((agent?.adapterConfig as { env?: Record<string, unknown> }).env?.OPENAI_API_KEY)
      .toMatchObject({ type: "secret_ref", secretId: fixture.secretId });

    const hired = await request(createApp(boardActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/agent-hires`)
      .send({
        name: "Board hired child",
        role: "engineer",
        adapterType: "codex_local",
        adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } },
      });
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    expect((hired.body.agent.adapterConfig as { env?: Record<string, unknown> }).env?.OPENAI_API_KEY)
      .toMatchObject({ type: "secret_ref", secretId: fixture.secretId });

    const created = await request(createApp(boardActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/agents`)
      .send({
        name: "Board created child",
        role: "engineer",
        adapterType: "codex_local",
        adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } },
      });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    expect((created.body.adapterConfig as { env?: Record<string, unknown> }).env?.OPENAI_API_KEY)
      .toMatchObject({ type: "secret_ref", secretId: fixture.secretId });
  });

  it("allows a person's hire with a company secret binding and a board import with bindings", async () => {
    const fixture = await seed();
    const hired = await request(createApp(localBoardActor()))
      .post(`/api/companies/${fixture.companyId}/agent-hires`)
      .send({
        name: "Person hired child",
        role: "engineer",
        adapterType: "codex_local",
        adapterConfig: { env: { OPENAI_API_KEY: secretRef(fixture.secretId) } },
      });
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);

    const importedProject = await request(createApp(boardActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/imports/apply`)
      .send(projectImportBody(fixture.companyId, fixture.secretId));
    expect(importedProject.status, JSON.stringify(importedProject.body)).toBe(200);
    expect(await db.select().from(projects).where(eq(projects.companyId, fixture.companyId))).toHaveLength(1);

    const importedAgent = await request(createApp(boardActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/imports/apply`)
      .send(agentImportBody(fixture.companyId, fixture.secretId));
    expect(importedAgent.status, JSON.stringify(importedAgent.body)).toBe(200);
    expect(await db.select().from(agents).where(eq(agents.companyId, fixture.companyId))).toHaveLength(4);
  });

  it("allows an agent to keep an unchanged secret binding", async () => {
    const fixture = await seed();
    const initialEnv = { OPENAI_API_KEY: secretRef(fixture.secretId) };
    const boardPatch = await request(createApp(boardActor(fixture)))
      .patch(`/api/agents/${fixture.agentId}`)
      .send({ adapterConfig: { env: initialEnv } });
    expect(boardPatch.status, JSON.stringify(boardPatch.body)).toBe(200);

    const agentPatch = await request(createApp(agentActor(fixture)))
      .patch(`/api/agents/${fixture.agentId}`)
      .send({
        adapterConfig: {
          env: initialEnv,
        },
      });
    expect(agentPatch.status, JSON.stringify(agentPatch.body)).toBe(200);
    const [agent] = await db.select().from(agents).where(eq(agents.id, fixture.agentId));
    expect((agent?.adapterConfig as { env?: Record<string, unknown> }).env?.OPENAI_API_KEY)
      .toMatchObject({ type: "secret_ref", secretId: fixture.secretId });
  });
});
