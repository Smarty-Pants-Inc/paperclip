// Fork: an agent binds into a project's or a routine's env only a company secret its own agent already holds, or one
// the target already had. People are unchanged. Real database and the real project and routine routes; the request's
// actor is set the way the auth middleware sets it for an agent key or a board user. Made-up values only.
import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, companyMemberships, companySecretBindings, createDb, principalPermissionGrants, projects, routines,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { projectRoutes } from "../routes/projects.js";
import { routineRoutes } from "../routes/routines.js";
import { secretService } from "../services/secrets.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

describeEmbeddedPostgres("an agent binding a company secret into a project's or a routine's env", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-agent-env-secret-binding-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-agent-env-secret-binding-");
    db = createDb(tempDb.connectionString);
  }, 60_000);

  afterAll(async () => {
    await tempDb?.cleanup();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  function app(actor: Express.Request["actor"]) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = actor;
      next();
    });
    server.use("/api", projectRoutes(db));
    server.use("/api", routineRoutes(db));
    server.use(errorHandler);
    return server;
  }

  const ref = (secretId: string) => ({ type: "secret_ref" as const, secretId, version: "latest" as const });

  async function seed() {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Env Binding Co ${companyId.slice(0, 8)}`,
      issuePrefix: `E${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: randomUUID(),
    });
    const secret = (value: string) => secretService(db).create(companyId, { name: `s-${randomUUID()}`, provider: "local_encrypted", value });
    const writerSecret = await secret("made-up-writer-value");
    const ownSecret = await secret("made-up-own-value");
    const insertAgent = async (name: string, env: Record<string, unknown>) => (await db.insert(agents).values({
      companyId, name, role: "engineer", adapterType: "process", adapterConfig: { env },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {},
    }).returning())[0]!;
    // The writer holds a secret bound to it alone; the caller holds its own.
    await insertAgent("Writer", { WRITER_KEY: ref(writerSecret.id) });
    const caller = await insertAgent("Caller", { OWN_KEY: ref(ownSecret.id) });
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: caller.id, status: "active", membershipRole: "member" });
    for (const permissionKey of ["projects:write", "tasks:assign"]) {
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: caller.id, permissionKey });
    }
    const [project] = await db.insert(projects).values({ companyId, name: "Open project", status: "in_progress" }).returning();
    const asCaller = app({ type: "agent", agentId: caller.id, companyId, source: "agent_key" });
    const asBoard = app({ type: "board", userId: "local-board", source: "local_implicit", isInstanceAdmin: true });
    return { companyId, writerSecret, ownSecret, caller, project: project!, asCaller, asBoard };
  }

  async function bound(companyId: string, targetType: "project" | "routine", targetId: string) {
    const rows = await db.select({ secretId: companySecretBindings.secretId }).from(companySecretBindings).where(and(
      eq(companySecretBindings.companyId, companyId),
      eq(companySecretBindings.targetType, targetType),
      eq(companySecretBindings.targetId, targetId),
    ));
    return rows.map((row) => row.secretId).sort();
  }

  async function projectEnv(companyId: string, projectId: string) {
    const [row] = await db.select({ env: projects.env }).from(projects)
      .where(and(eq(projects.companyId, companyId), eq(projects.id, projectId)));
    return row?.env ?? null;
  }

  async function routineEnv(companyId: string, routineId: string) {
    const [row] = await db.select({ env: routines.env }).from(routines)
      .where(and(eq(routines.companyId, companyId), eq(routines.id, routineId)));
    return row?.env ?? null;
  }

  it("refuses an agent's project PATCH binding another agent's secret, and stores nothing", async () => {
    const { companyId, writerSecret, project, asCaller } = await seed();
    const res = await request(asCaller).patch(`/api/projects/${project.id}`)
      .send({ env: { ACME_ADMIN_KEY: ref(writerSecret.id) } });
    expect(res.status).toBe(403);
    expect(res.body.error).toContain("env.ACME_ADMIN_KEY");
    expect(res.body.error).toContain("ask a person to set it on the project, or fetch the value where it is kept");
    expect(await projectEnv(companyId, project.id)).toBeNull();
    expect(await bound(companyId, "project", project.id)).toEqual([]);
  });

  it("accepts a board user's project PATCH with the same secret", async () => {
    const { companyId, writerSecret, project, asBoard } = await seed();
    const res = await request(asBoard).patch(`/api/projects/${project.id}`)
      .send({ env: { ACME_ADMIN_KEY: ref(writerSecret.id) } });
    expect(res.status).toBe(200);
    expect(await bound(companyId, "project", project.id)).toEqual([writerSecret.id]);
  });

  it("accepts an agent's project PATCH binding a secret its own agent holds", async () => {
    const { companyId, ownSecret, project, asCaller } = await seed();
    const res = await request(asCaller).patch(`/api/projects/${project.id}`)
      .send({ env: { OWN_KEY: ref(ownSecret.id) } });
    expect(res.status).toBe(200);
    expect(await bound(companyId, "project", project.id)).toEqual([ownSecret.id]);
  });

  it("lets an agent change a project that keeps a board-set binding the agent does not hold", async () => {
    const { companyId, writerSecret, ownSecret, project, asCaller, asBoard } = await seed();
    expect((await request(asBoard).patch(`/api/projects/${project.id}`)
      .send({ env: { ACME_ADMIN_KEY: ref(writerSecret.id) } })).status).toBe(200);
    const res = await request(asCaller).patch(`/api/projects/${project.id}`)
      .send({ env: { ACME_ADMIN_KEY: ref(writerSecret.id), OWN_KEY: ref(ownSecret.id) } });
    expect(res.status).toBe(200);
    expect(await bound(companyId, "project", project.id)).toEqual([writerSecret.id, ownSecret.id].sort());
  });

  it("refuses an agent creating a project whose env binds another agent's secret, and creates none", async () => {
    const { companyId, writerSecret, asCaller } = await seed();
    const res = await request(asCaller).post(`/api/companies/${companyId}/projects`)
      .send({ name: "Project With Writer Key", env: { ACME_ADMIN_KEY: ref(writerSecret.id) } });
    expect(res.status).toBe(403);
    expect(await db.select({ id: projects.id }).from(projects)
      .where(and(eq(projects.companyId, companyId), eq(projects.name, "Project With Writer Key")))).toEqual([]);
  });

  it("refuses an agent creating its own routine whose env binds another agent's secret, and creates none", async () => {
    const { companyId, writerSecret, caller, project, asCaller } = await seed();
    const res = await request(asCaller).post(`/api/companies/${companyId}/routines`).send({
      projectId: project.id, title: "Routine With Writer Key", assigneeAgentId: caller.id, status: "paused",
      env: { ACME_ADMIN_KEY: ref(writerSecret.id) },
    });
    expect(res.status).toBe(403);
    expect(res.body.error).toContain("env.ACME_ADMIN_KEY");
    expect(await db.select({ id: routines.id }).from(routines)
      .where(and(eq(routines.companyId, companyId), eq(routines.title, "Routine With Writer Key")))).toEqual([]);
  });

  it("refuses an agent's change of its own routine that binds another agent's secret, and keeps the routine's env", async () => {
    const { companyId, writerSecret, ownSecret, caller, project, asCaller } = await seed();
    const created = await request(asCaller).post(`/api/companies/${companyId}/routines`).send({
      projectId: project.id, title: "Own routine", assigneeAgentId: caller.id, status: "paused",
      env: { OWN_KEY: ref(ownSecret.id) },
    });
    expect(created.status).toBe(201);
    const res = await request(asCaller).patch(`/api/routines/${created.body.id}`)
      .send({ env: { OWN_KEY: ref(ownSecret.id), ACME_ADMIN_KEY: ref(writerSecret.id) } });
    expect(res.status).toBe(403);
    expect(Object.keys(await routineEnv(companyId, created.body.id) ?? {})).toEqual(["OWN_KEY"]);
    expect(await bound(companyId, "routine", created.body.id)).toEqual([ownSecret.id]);
  });

  it("refuses an agent restoring a routine revision that brings back a secret the agent does not hold", async () => {
    const { companyId, writerSecret, caller, project, asCaller, asBoard } = await seed();
    const created = await request(asBoard).post(`/api/companies/${companyId}/routines`)
      .send({ projectId: project.id, title: "Board routine", assigneeAgentId: caller.id, status: "paused" });
    expect(created.status).toBe(201);
    expect((await request(asBoard).patch(`/api/routines/${created.body.id}`)
      .send({ env: { ACME_ADMIN_KEY: ref(writerSecret.id) } })).status).toBe(200);
    expect((await request(asBoard).patch(`/api/routines/${created.body.id}`).send({ env: {} })).status).toBe(200);
    const revisions = await request(asBoard).get(`/api/routines/${created.body.id}/revisions`);
    expect(revisions.status).toBe(200);
    const list = (Array.isArray(revisions.body) ? revisions.body : revisions.body.revisions) as Array<{ id: string; revisionNumber: number }>;
    const withKey = list.find((revision) => revision.revisionNumber === 2);
    expect(withKey).toBeTruthy();

    const res = await request(asCaller).post(`/api/routines/${created.body.id}/revisions/${withKey!.id}/restore`).send({});
    expect(res.status).toBe(403);
    expect(await bound(companyId, "routine", created.body.id)).toEqual([]);
  });
});
