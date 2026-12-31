// Fork: an agent key binds into an agent's config only a company secret its own agent already holds, or one the
// target already had. Real database and the real agent routes; the request's actor is set the way the auth
// middleware sets it for an agent key or the local board.
import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companyMemberships, companySecretBindings, createDb, principalPermissionGrants } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { secretService } from "../services/secrets.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

describeEmbeddedPostgres("agent key binding a company secret", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-agent-key-secret-binding-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-agent-key-secret-binding-");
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
    server.use("/api", agentRoutes(db));
    server.use(errorHandler);
    return server;
  }

  const ref = (secretId: string) => ({ type: "secret_ref" as const, secretId, version: "latest" as const });

  async function seed() {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Binding Co ${companyId.slice(0, 8)}`,
      issuePrefix: `B${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    const secret = (value: string) => secretService(db).create(companyId, { name: `s-${randomUUID()}`, provider: "local_encrypted", value });
    const writerSecret = await secret("writer-value");
    const ownSecret = await secret("own-value");
    const insertAgent = async (name: string, adapterType: string, env: Record<string, unknown>) => (await db.insert(agents).values({
      companyId, name, role: "engineer", adapterType, adapterConfig: { env }, runtimeConfig: {}, permissions: { canCreateAgents: true },
    }).returning())[0]!;
    const writer = await insertAgent("Writer", "process", { WRITER_KEY: ref(writerSecret.id) });
    const caller = await insertAgent("Caller", "process", { OWN_KEY: ref(ownSecret.id) });
    const target = await insertAgent("Target", "claude_local", {});
    // The caller holds agents:configure company-wide, as most agents on our server do.
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: caller.id, status: "active", membershipRole: "member" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: caller.id, permissionKey: "agents:configure" });
    const asCaller = app({ type: "agent", agentId: caller.id, companyId, source: "agent_key" });
    return { companyId, writerSecret, ownSecret, writer, caller, target, asCaller };
  }

  async function targetState(companyId: string, targetId: string) {
    const [row] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, targetId)));
    const bindings = await db.select({ secretId: companySecretBindings.secretId }).from(companySecretBindings).where(and(
      eq(companySecretBindings.companyId, companyId),
      eq(companySecretBindings.targetType, "agent"),
      eq(companySecretBindings.targetId, targetId),
    ));
    return { env: (row!.adapterConfig as { env?: Record<string, unknown> }).env ?? {}, boundSecretIds: bindings.map((b) => b.secretId) };
  }

  it("refuses binding another agent's secret into a third agent, and stores nothing", async () => {
    const { companyId, writerSecret, target, asCaller } = await seed();
    const res = await request(asCaller).patch(`/api/agents/${target.id}`)
      .send({ adapterConfig: { env: { ANTHROPIC_API_KEY: ref(writerSecret.id) } } });
    expect(res.status).toBe(403);
    expect(res.body.error).toContain("env.ANTHROPIC_API_KEY");
    expect(res.body.error).toContain("/api/agents/me/secret-proposals");
    expect(res.body.error).toContain("ask a person to attach it in the agent's settings, or fetch the value where it is kept");
    expect(res.body.error).toContain("A long-lived agent key cannot make proposals");
    expect(await targetState(companyId, target.id)).toEqual({ env: {}, boundSecretIds: [] });
  });

  it("allows binding a secret the calling agent holds", async () => {
    const { companyId, ownSecret, target, asCaller } = await seed();
    const res = await request(asCaller).patch(`/api/agents/${target.id}`)
      .send({ adapterConfig: { env: { ANTHROPIC_API_KEY: ref(ownSecret.id) } } });
    expect(res.status).toBe(200);
    expect((await targetState(companyId, target.id)).boundSecretIds).toEqual([ownSecret.id]);
  });

  it("allows an agent to change a target that keeps a binding the agent does not hold", async () => {
    const { companyId, writerSecret, target, asCaller } = await seed();
    const asBoard = app({ type: "board", userId: "local-board", source: "local_implicit", isInstanceAdmin: true });
    const bound = await request(asBoard).patch(`/api/agents/${target.id}`)
      .send({ adapterConfig: { env: { ANTHROPIC_API_KEY: ref(writerSecret.id) } } });
    expect(bound.status).toBe(200);
    const res = await request(asCaller).patch(`/api/agents/${target.id}`).send({ adapterConfig: { model: "claude-sonnet-4-5" } });
    expect(res.status).toBe(200);
    expect((await targetState(companyId, target.id)).boundSecretIds).toEqual([writerSecret.id]);
  });

  it("refuses a hire carrying another agent's secret, and creates no agent", async () => {
    const { companyId, writerSecret, asCaller } = await seed();
    const res = await request(asCaller).post(`/api/companies/${companyId}/agent-hires`).send({
      name: "Hire With Writer Key", role: "engineer", adapterType: "claude_local",
      adapterConfig: { env: { ANTHROPIC_API_KEY: ref(writerSecret.id) } },
    });
    expect(res.status).toBe(403);
    expect(await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.name, "Hire With Writer Key")))).toEqual([]);
  });
});
