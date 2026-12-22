import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  companySecretBindings,
  companySecretVersions,
  companySecrets,
  createDb,
  documentRevisions,
  documents,
  heartbeatRuns,
  principalPermissionGrants,
  projectAccessMembers,
  projects,
  routineDocuments,
  routineRevisions,
  routines,
  runIdentityContexts,
  secretAccessEvents,
} from "@paperclipai/db";
import { accessService } from "../services/access.js";
import { errorHandler } from "../middleware/error-handler.js";
import { projectRoutes } from "../routes/projects.js";
import { routineRoutes } from "../routes/routines.js";
import { secretService } from "../services/secrets.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping project and routine secret binding authorization tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("project and routine secret binding authorization", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-secret-binding-authz-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-secret-binding-authz-");
    db = createDb(tempDb.connectionString);
  }, 120_000);

  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(secretAccessEvents);
    await db.delete(companySecretBindings);
    await db.delete(companySecretVersions);
    await db.delete(companySecrets);
    await db.delete(routineDocuments);
    await db.delete(routineRevisions);
    await db.delete(routines);
    await db.delete(documentRevisions);
    await db.delete(documents);
    await db.delete(projectAccessMembers);
    await db.delete(runIdentityContexts);
    await db.delete(heartbeatRuns);
    await db.delete(projects);
    await db.delete(principalPermissionGrants);
    await db.delete(companyMemberships);
    await db.delete(agents);
    await db.delete(companies);
    await db.delete(authUsers);
  });

  afterAll(async () => {
    await tempDb?.cleanup();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  async function seed() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = randomUUID();
    const projectId = randomUUID();
    await db.insert(authUsers).values({
      id: userId,
      name: "Board Owner",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Secret binding company",
      issuePrefix: `S${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      defaultResponsibleUserId: userId,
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
      [{ permissionKey: "tasks:assign" }],
      userId,
    );
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Standard agent",
      role: "engineer",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(projects).values({
      id: projectId,
      companyId,
      name: "Scoped project",
      description: "Original description",
      status: "in_progress",
    });
    const secret = await secretService(db).create(companyId, {
      name: "Unshared company secret",
      key: "UNSHARED_SECRET",
      provider: "local_encrypted",
      value: "fixture-secret-value",
    });
    return { companyId, agentId, userId, projectId, secretId: secret.id };
  }

  function createApp(actor: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = actor;
      next();
    });
    app.use("/api", projectRoutes(db));
    app.use("/api", routineRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function agentActor(fixture: Awaited<ReturnType<typeof seed>>) {
    return {
      type: "agent",
      agentId: fixture.agentId,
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

  function secretRef(secretId: string, version: string | number = "latest") {
    return {
      type: "secret_ref",
      secretId,
      version,
      projectionClass: "unclassified",
      projectionAllowlistKey: null,
    };
  }

  it("refuses an agent adding a company secret binding to a project and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture)))
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ env: { LEAKED_PROJECT_SECRET: secretRef(fixture.secretId) } });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    const [project] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));
    expect(project?.env ?? null).toBeNull();
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("refuses an agent's private-plus-secret-binding edit before it writes any project membership", async () => {
    const fixture = await seed();
    // A run a person started themselves: its agent may make a project private for that person.
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: fixture.companyId, agentId: fixture.agentId, invocationSource: "on_demand", status: "running",
      responsibleUserId: fixture.userId,
    }).returning();
    const [context] = await db.insert(runIdentityContexts).values({
      companyId: fixture.companyId, runId: run!.id, revision: 1, responsibleUserId: fixture.userId,
      cause: "manual_user_wake", correlationId: `manual-${run!.id}`, status: "accepted", acceptedAt: new Date(),
    }).returning();
    await db.update(heartbeatRuns).set({ activeIdentityContextId: context!.id }).where(eq(heartbeatRuns.id, run!.id));
    const actor = { ...agentActor(fixture), source: "agent_jwt", runId: run!.id, onBehalfOfUserId: fixture.userId,
      onBehalfOfMemberships: [{ companyId: fixture.companyId, membershipRole: "owner", status: "active" }] };

    const response = await request(createApp(actor))
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ visibility: "private", env: { LEAKED_PROJECT_SECRET: secretRef(fixture.secretId) } });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    expect(await db.select().from(projectAccessMembers).where(eq(projectAccessMembers.projectId, fixture.projectId))).toEqual([]);
    const [project] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));
    expect(project?.visibility).not.toBe("private");
    expect(project?.env ?? null).toBeNull();
    expect(await db.select().from(companySecretBindings)).toEqual([]);

    // Control: the same run's privacy edit alone still goes through, and adds the person and the agent as members.
    const privateOnly = await request(createApp(actor)).patch(`/api/projects/${fixture.projectId}`).send({ visibility: "private" });
    expect(privateOnly.status, JSON.stringify(privateOnly.body)).toBe(200);
    const members = await db.select().from(projectAccessMembers).where(eq(projectAccessMembers.projectId, fixture.projectId));
    expect(members.map(member => `${member.subjectType}:${member.subjectId}`).sort())
      .toEqual([`agent:${fixture.agentId}`, `user:${fixture.userId}`].sort());
  });

  it("refuses an agent changing a project secret binding and writes nothing", async () => {
    const fixture = await seed();
    const secrets = secretService(db);
    const otherSecret = await secrets.create(fixture.companyId, {
      name: "Other company secret",
      key: "OTHER_SECRET",
      provider: "local_encrypted",
      value: "fixture-other-secret-value",
    });
    const initialEnv = { EXISTING_SECRET: secretRef(fixture.secretId) };
    const boardResponse = await request(createApp(boardActor(fixture)))
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ env: initialEnv });
    expect(boardResponse.status, JSON.stringify(boardResponse.body)).toBe(200);

    const response = await request(createApp(agentActor(fixture)))
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ env: { EXISTING_SECRET: secretRef(otherSecret.id) } });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    const [project] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));
    expect(project?.env).toEqual(initialEnv);
    const bindings = await db.select().from(companySecretBindings);
    expect(bindings).toMatchObject([{
      secretId: fixture.secretId,
      targetType: "project",
      targetId: fixture.projectId,
      configPath: "env.EXISTING_SECRET",
    }]);
  });

  it("refuses an agent setting a user_secret_ref env binding on a project", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture)))
      .patch(`/api/projects/${fixture.projectId}`)
      .send({
        env: {
          PERSONAL_SECRET: { type: "user_secret_ref", key: "PERSONAL_SECRET", version: "latest" },
        },
      });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    const [project] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));
    expect(project?.env ?? null).toBeNull();
  });

  it("refuses an agent creating a routine with a company secret binding and writes nothing", async () => {
    const fixture = await seed();
    const response = await request(createApp(agentActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/routines`)
      .send({
        title: "Routine with company secret",
        description: "Should not be stored",
        assigneeAgentId: fixture.agentId,
        env: { LEAKED_ROUTINE_SECRET: secretRef(fixture.secretId) },
      });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    expect(await db.select().from(routines)).toEqual([]);
    expect(await db.select().from(companySecretBindings)).toEqual([]);
    expect(await db.select().from(documents)).toEqual([]);
  });

  it("refuses an agent adding a company secret binding to an existing routine", async () => {
    const fixture = await seed();
    const created = await request(createApp(boardActor(fixture)))
      .post(`/api/companies/${fixture.companyId}/routines`)
      .send({
        title: "Board routine",
        description: "Plain routine",
        assigneeAgentId: fixture.agentId,
      });
    expect(created.status, JSON.stringify(created.body)).toBe(201);

    const response = await request(createApp(agentActor(fixture)))
      .patch(`/api/routines/${created.body.id}`)
      .send({ env: { LEAKED_ROUTINE_SECRET: secretRef(fixture.secretId) } });

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.code).toBe("secret_binding_requires_board");
    const [routine] = await db.select().from(routines).where(eq(routines.id, created.body.id));
    expect(routine?.env ?? null).toBeNull();
    expect(await db.select().from(companySecretBindings)).toEqual([]);
  });

  it("allows a board user to bind the company secret on a project and a routine", async () => {
    const fixture = await seed();
    const app = createApp(boardActor(fixture));
    const projectResponse = await request(app)
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ env: { BOARD_BOUND_SECRET: secretRef(fixture.secretId) } });
    expect(projectResponse.status, JSON.stringify(projectResponse.body)).toBe(200);
    expect(projectResponse.body.env).toEqual({ BOARD_BOUND_SECRET: secretRef(fixture.secretId) });

    const routineResponse = await request(app)
      .post(`/api/companies/${fixture.companyId}/routines`)
      .send({
        title: "Board routine with secret",
        description: "Board creates a binding",
        assigneeAgentId: fixture.agentId,
        env: { BOARD_ROUTINE_SECRET: secretRef(fixture.secretId) },
      });
    expect(routineResponse.status, JSON.stringify(routineResponse.body)).toBe(201);
    expect(routineResponse.body.env).toEqual({ BOARD_ROUTINE_SECRET: secretRef(fixture.secretId) });

    const bindings = await db.select().from(companySecretBindings);
    expect(bindings).toEqual(expect.arrayContaining([
      expect.objectContaining({
        secretId: fixture.secretId,
        targetType: "project",
        targetId: fixture.projectId,
        configPath: "env.BOARD_BOUND_SECRET",
      }),
      expect.objectContaining({
        secretId: fixture.secretId,
        targetType: "routine",
        targetId: routineResponse.body.id,
        configPath: "env.BOARD_ROUTINE_SECRET",
      }),
    ]));
  });

  it("keeps existing project secret bindings byte-identical when an agent edits other fields or adds a plain value", async () => {
    const fixture = await seed();
    const initialEnv = { EXISTING_SECRET: secretRef(fixture.secretId) };
    const boardResponse = await request(createApp(boardActor(fixture)))
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ env: initialEnv });
    expect(boardResponse.status, JSON.stringify(boardResponse.body)).toBe(200);
    const [before] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));

    const agentApp = createApp(agentActor(fixture));
    const renamed = await request(agentApp)
      .patch(`/api/projects/${fixture.projectId}`)
      .send({ name: "Renamed project", description: "Edited description" });
    expect(renamed.status, JSON.stringify(renamed.body)).toBe(200);
    const [afterRename] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));
    expect(afterRename).toMatchObject({ name: "Renamed project", description: "Edited description" });
    expect(JSON.stringify(afterRename?.env)).toBe(JSON.stringify(before?.env));

    const plainAdded = await request(agentApp)
      .patch(`/api/projects/${fixture.projectId}`)
      .send({
        env: {
          EXISTING_SECRET: secretRef(fixture.secretId),
          PLAIN_SETTING: { type: "plain", value: "plain-value" },
        },
      });
    expect(plainAdded.status, JSON.stringify(plainAdded.body)).toBe(200);
    const [afterPlain] = await db.select().from(projects).where(eq(projects.id, fixture.projectId));
    expect(afterPlain?.env).toEqual({
      EXISTING_SECRET: secretRef(fixture.secretId),
      PLAIN_SETTING: { type: "plain", value: "plain-value" },
    });
  });

  it("keeps existing routine secret bindings when an agent edits other fields or adds a plain value", async () => {
    const fixture = await seed();
    const initialEnv = { EXISTING_ROUTINE_SECRET: secretRef(fixture.secretId) };
    const boardApp = createApp(boardActor(fixture));
    const created = await request(boardApp)
      .post(`/api/companies/${fixture.companyId}/routines`)
      .send({
        title: "Routine with existing secret",
        description: "Original routine description",
        assigneeAgentId: fixture.agentId,
        env: initialEnv,
      });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const [before] = await db.select().from(routines).where(eq(routines.id, created.body.id));

    const agentApp = createApp(agentActor(fixture));
    const renamed = await request(agentApp)
      .patch(`/api/routines/${created.body.id}`)
      .send({ description: "Edited routine description" });
    expect(renamed.status, JSON.stringify(renamed.body)).toBe(200);
    const [afterRename] = await db.select().from(routines).where(eq(routines.id, created.body.id));
    expect(afterRename?.description).toBe("Edited routine description");
    expect(JSON.stringify(afterRename?.env)).toBe(JSON.stringify(before?.env));

    const plainAdded = await request(agentApp)
      .patch(`/api/routines/${created.body.id}`)
      .send({
        env: {
          EXISTING_ROUTINE_SECRET: secretRef(fixture.secretId),
          PLAIN_ROUTINE_SETTING: { type: "plain", value: "plain-value" },
        },
      });
    expect(plainAdded.status, JSON.stringify(plainAdded.body)).toBe(200);
    const [afterPlain] = await db.select().from(routines).where(eq(routines.id, created.body.id));
    expect(afterPlain?.env).toEqual({
      EXISTING_ROUTINE_SECRET: secretRef(fixture.secretId),
      PLAIN_ROUTINE_SETTING: { type: "plain", value: "plain-value" },
    });
  });
});
