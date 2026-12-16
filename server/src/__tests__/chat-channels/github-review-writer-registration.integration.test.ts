import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentApiKeys,
  agents,
  authUsers,
  chatEndpointResources,
  chatEndpoints,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueWorkProducts,
  issues,
  toolApplications,
  toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../helpers/embedded-postgres.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { workProductService } from "../../services/work-products.js";
import {
  resolveRegisteredPullRequestWriter,
  type RegisteredWriterResolution,
} from "../../services/chat-channels/github/review-writer-owner.js";

// Who registered a pull request, against real Postgres with the real
// migrations, the real auth middleware and the real create route.

const support = await getEmbeddedPostgresTestSupport();
type Db = ReturnType<typeof createDb>;

(support.supported ? describe : describe.skip)("GitHub review return: registered writer", { concurrent: false }, () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let second: Db;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "review-writer-registration-secret");
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "default");
    database = await startEmbeddedPostgresTestDatabase("paperclip-review-writer-registration-");
    db = createDb(database.connectionString);
    second = createDb(database.connectionString);
    await import("../../routes/issues.js");
  }, 120_000);

  afterAll(async () => {
    vi.unstubAllEnvs();
    await second?.$client.end({ timeout: 5 });
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  }, 60_000);

  let pull = 0;
  const nextPullUrl = () => `https://github.com/example-org/review-return/pull/${++pull}`;

  async function seed() {
    const companyId = randomUUID(), ownerId = `owner-${randomUUID()}`;
    const writerId = randomUUID(), otherAgentId = randomUUID();
    const taskId = randomUUID(), otherTaskId = randomUUID();
    const issueRunId = randomUUID(), companyRunId = randomUUID(), otherTaskRunId = randomUUID(), otherAgentRunId = randomUUID();
    const now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Review return", issuePrefix: `R${companyId.slice(0, 5).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: ownerId, name: "Owner", email: `${ownerId}@example.test`, emailVerified: true,
      createdAt: now, updatedAt: now });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: ownerId, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values([
      { id: writerId, companyId, name: "Writer", role: "engineer", adapterType: "codex_local", status: "running" },
      { id: otherAgentId, companyId, name: "Other", role: "engineer", adapterType: "codex_local", status: "running" },
    ]);
    await db.insert(issues).values([
      { id: taskId, companyId, title: "Writer task", status: "in_progress", assigneeAgentId: writerId, responsibleUserId: ownerId },
      { id: otherTaskId, companyId, title: "Other task", status: "in_progress", assigneeAgentId: otherAgentId, responsibleUserId: ownerId },
    ]);
    await db.insert(heartbeatRuns).values([
      { id: issueRunId, companyId, agentId: writerId, status: "running", scopeKind: "issue", issueId: taskId,
        contextSnapshot: { issueId: taskId }, responsibleUserId: ownerId },
      { id: companyRunId, companyId, agentId: writerId, status: "running", contextSnapshot: {}, responsibleUserId: ownerId },
      { id: otherTaskRunId, companyId, agentId: writerId, status: "running", scopeKind: "issue", issueId: otherTaskId,
        contextSnapshot: { issueId: otherTaskId }, responsibleUserId: ownerId },
      { id: otherAgentRunId, companyId, agentId: otherAgentId, status: "running", scopeKind: "issue", issueId: otherTaskId,
        contextSnapshot: { issueId: otherTaskId }, responsibleUserId: ownerId },
    ]);
    const keyToken = `pcp_${randomUUID()}`;
    await db.insert(agentApiKeys).values({ companyId, agentId: writerId, responsibleUserId: ownerId, name: "writer key",
      keyHash: createHash("sha256").update(keyToken).digest("hex") });
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async () => null }));
    const { issueRoutes } = await import("../../routes/issues.js");
    app.use("/api", issueRoutes(db, {} as any));
    app.use(errorHandler);
    const jwt = (agentId: string, runId: string) => createLocalAgentJwt(agentId, companyId, "codex_local", runId, ownerId)!;
    return { companyId, ownerId, writerId, otherAgentId, taskId, otherTaskId, issueRunId, companyRunId, otherTaskRunId,
      otherAgentRunId, keyToken, app, jwt };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function registerViaRoute(f: Fixture, input: { auth: string; runHeader?: string; taskId?: string; url: string;
    createdByRunId?: string; status?: string }) {
    let call = request(f.app).post(`/api/issues/${input.taskId ?? f.taskId}/work-products`)
      .set("Authorization", `Bearer ${input.auth}`);
    if (input.runHeader) call = call.set("X-Paperclip-Run-Id", input.runHeader);
    const response = await call.send({ type: "pull_request", provider: "github", title: "Writer PR", url: input.url,
      status: input.status ?? "active", ...(input.createdByRunId ? { createdByRunId: input.createdByRunId } : {}) });
    return response;
  }

  async function provenanceOf(id: string) {
    const [row] = await db.select({ p: issueWorkProducts.registrationProvenance }).from(issueWorkProducts)
      .where(eq(issueWorkProducts.id, id));
    return row?.p ?? null;
  }

  async function resolve(companyId: string, url: string, bound?: Parameters<typeof resolveRegisteredPullRequestWriter>[1]["bound"]) {
    return await db.transaction(async tx => resolveRegisteredPullRequestWriter(tx, { companyId, canonicalUrl: url, bound }));
  }

  it("signs a registration made by the writer's own issue run JWT, and only that", async () => {
    const f = await seed();
    const url = nextPullUrl();
    const signed = await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url });
    expect(signed.status, JSON.stringify(signed.body)).toBe(201);
    expect(signed.body).not.toHaveProperty("registrationProvenance");
    expect(await provenanceOf(signed.body.id)).toEqual({ source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId,
      issueId: f.taskId, canonicalUrl: url });
    expect(await resolve(f.companyId, url)).toEqual({ kind: "ok", owner: { workProductId: signed.body.id, issueId: f.taskId,
      agentId: f.writerId, runId: f.issueRunId, canonicalUrl: url } });

    // Agent key: the run id is an unsigned header.
    const keyUrl = nextPullUrl();
    const viaKey = await registerViaRoute(f, { auth: f.keyToken, runHeader: f.issueRunId, url: keyUrl });
    expect(viaKey.status, JSON.stringify(viaKey.body)).toBe(201);
    expect(viaKey.body.createdByRunId).toBe(f.issueRunId);
    expect(await provenanceOf(viaKey.body.id)).toBeNull();
    expect(await resolve(f.companyId, keyUrl)).toMatchObject({ kind: "terminal", reason: "owner_unsigned" });

    // A company-scope run JWT is not a run of this task (a fresh task, so no
    // other run holds it).
    const g = await seed();
    const companyUrl = nextPullUrl();
    const viaCompanyRun = await registerViaRoute(g, { auth: g.jwt(g.writerId, g.companyRunId), url: companyUrl });
    expect(viaCompanyRun.status, JSON.stringify(viaCompanyRun.body)).toBe(201);
    expect(viaCompanyRun.body.createdByRunId).toBe(g.companyRunId);
    expect(await provenanceOf(viaCompanyRun.body.id)).toBeNull();
    expect(await resolve(g.companyId, companyUrl)).toMatchObject({ kind: "terminal", reason: "owner_unsigned" });

    // A non-canonical URL is never a registration.
    const looseUrl = `${nextPullUrl()}/files`;
    const viaLoose = await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url: looseUrl });
    expect(viaLoose.status, JSON.stringify(viaLoose.body)).toBe(201);
    expect(await provenanceOf(viaLoose.body.id)).toBeNull();
  });

  it("never signs a board write, a forged body field or a direct table write", async () => {
    const f = await seed();
    const svc = workProductService(db);
    const boardUrl = nextPullUrl();
    // A board write names the writer's run; provenance needs the signer.
    const board = await svc.createForIssue(f.taskId, f.companyId, { type: "pull_request", provider: "github", title: "Board",
      url: boardUrl, status: "active", createdByRunId: f.issueRunId,
      registrationProvenance: { source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId,
        canonicalUrl: boardUrl } } as never, null);
    expect(await provenanceOf(board!.id)).toBeNull();
    expect(await resolve(f.companyId, boardUrl)).toMatchObject({ kind: "terminal", reason: "owner_unsigned" });

    // A route body field is not accepted either.
    const bodyUrl = nextPullUrl();
    const forged = await request(f.app).post(`/api/issues/${f.taskId}/work-products`)
      .set("Authorization", `Bearer ${f.keyToken}`).set("X-Paperclip-Run-Id", f.issueRunId)
      .send({ type: "pull_request", provider: "github", title: "Forged", url: bodyUrl, status: "active",
        registrationProvenance: { source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId,
          canonicalUrl: bodyUrl } });
    expect(forged.status, JSON.stringify(forged.body)).toBe(201);
    expect(await provenanceOf(forged.body.id)).toBeNull();

    // Direct inserts: the trigger re-checks the run in the same statement.
    const cases: Array<{ name: string; runId: string; agentId: string; issueId: string; mutate?: (p: Record<string, string>) => void }> = [
      { name: "run of another task", runId: f.otherTaskRunId, agentId: f.writerId, issueId: f.taskId },
      { name: "agent that is not the run's", runId: f.issueRunId, agentId: f.otherAgentId, issueId: f.taskId },
      { name: "company-scope run", runId: f.companyRunId, agentId: f.writerId, issueId: f.taskId },
      { name: "url mismatch", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId, mutate: p => { p.canonicalUrl += "0"; } },
      { name: "source mismatch", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId, mutate: p => { p.source = "agent_key"; } },
    ];
    for (const c of cases) {
      const url = nextPullUrl();
      const p: Record<string, string> = { source: "agent_jwt", runId: c.runId, agentId: c.agentId, issueId: c.issueId, canonicalUrl: url };
      c.mutate?.(p);
      const [row] = await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: c.issueId, type: "pull_request",
        provider: "github", title: c.name, url, status: "active", createdByRunId: c.runId,
        registrationProvenance: p as never }).returning();
      expect(row!.registrationProvenance, c.name).toBeNull();
    }
    // A valid direct insert keeps only the five fields.
    const url = nextPullUrl();
    const [kept] = await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.taskId, type: "pull_request",
      provider: "github", title: "valid", url, status: "active", createdByRunId: f.issueRunId,
      registrationProvenance: { source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId,
        canonicalUrl: url, extra: "dropped" } as never }).returning();
    expect(kept!.registrationProvenance).toEqual({ source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId,
      issueId: f.taskId, canonicalUrl: url });
  });

  it("clears provenance on any identity change and never lets an update set it", async () => {
    const f = await seed();
    const url = nextPullUrl();
    const created = await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url });
    const id = created.body.id as string;
    const signed = await provenanceOf(id);
    expect(signed).not.toBeNull();
    const svc = workProductService(db);

    await svc.update(id, { title: "Renamed", status: "ready_for_review", summary: "unrelated" }, null);
    expect(await provenanceOf(id)).toEqual(signed);
    await db.update(issueWorkProducts).set({ registrationProvenance: null }).where(eq(issueWorkProducts.id, id));
    expect(await provenanceOf(id), "a direct null write is pinned").toEqual(signed);

    const identityChanges: Array<[string, Partial<typeof issueWorkProducts.$inferInsert>]> = [
      ["url", { url: nextPullUrl() }],
      ["issue", { issueId: f.otherTaskId }],
      ["run", { createdByRunId: f.otherTaskRunId }],
      ["type", { type: "branch" }],
      ["provider", { provider: "gitlab" }],
    ];
    for (const [name, change] of identityChanges) {
      const fresh = await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url: nextPullUrl() });
      expect(await provenanceOf(fresh.body.id), name).not.toBeNull();
      await db.update(issueWorkProducts).set(change).where(eq(issueWorkProducts.id, fresh.body.id));
      expect(await provenanceOf(fresh.body.id), name).toBeNull();
      // Restoring the field does not restore the signature, and no update can set it.
      const [row] = await db.select().from(issueWorkProducts).where(eq(issueWorkProducts.id, fresh.body.id));
      await db.update(issueWorkProducts).set({ registrationProvenance: { source: "agent_jwt", runId: f.issueRunId,
        agentId: f.writerId, issueId: row!.issueId, canonicalUrl: row!.url! } }).where(eq(issueWorkProducts.id, fresh.body.id));
      expect(await provenanceOf(fresh.body.id), name).toBeNull();
    }

    // ON DELETE SET NULL of the registering run is an update of created_by_run_id: cleared.
    const runGone = await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url: nextPullUrl() });
    expect(await provenanceOf(runGone.body.id)).not.toBeNull();
    await db.update(issueWorkProducts).set({ createdByRunId: null }).where(eq(issueWorkProducts.id, runGone.body.id));
    expect(await provenanceOf(runGone.body.id)).toBeNull();
  });

  it("counts every product with the URL, archived and unsigned included, and never retargets", async () => {
    const f = await seed();
    const jwt = f.jwt(f.writerId, f.issueRunId);
    const insertRaw = (values: Partial<typeof issueWorkProducts.$inferInsert> & { url: string }) =>
      db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.otherTaskId, type: "pull_request",
        provider: "github", title: "other", status: "active", ...values }).returning().then(rows => rows[0]!);

    expect(await resolve(f.companyId, nextPullUrl())).toEqual({ kind: "terminal", reason: "owner_missing", detail: { candidates: 0 } });

    // valid + invalid (another provider)
    const a = nextPullUrl();
    await registerViaRoute(f, { auth: jwt, url: a });
    await insertRaw({ url: a, provider: "git" });
    expect(await resolve(f.companyId, a)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous", detail: { candidates: 2 } });

    // valid + archived
    const b = nextPullUrl();
    await registerViaRoute(f, { auth: jwt, url: b });
    await insertRaw({ url: b, status: "archived" });
    expect(await resolve(f.companyId, b)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous" });

    // legacy unsigned + signed
    const c = nextPullUrl();
    await insertRaw({ url: c, issueId: f.taskId, createdByRunId: f.issueRunId });
    await registerViaRoute(f, { auth: jwt, url: c });
    expect(await resolve(f.companyId, c)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous" });

    // two signed registrations by two writers
    const d = nextPullUrl();
    await registerViaRoute(f, { auth: jwt, url: d });
    const otherSigned = await registerViaRoute(f, { auth: f.jwt(f.otherAgentId, f.otherAgentRunId), taskId: f.otherTaskId, url: d });
    expect(otherSigned.status, JSON.stringify(otherSigned.body)).toBe(201);
    expect(await provenanceOf(otherSigned.body.id)).not.toBeNull();
    expect(await resolve(f.companyId, d)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous" });

    // one signed row that is archived or quarantined has no owner
    const e = nextPullUrl();
    const archived = await registerViaRoute(f, { auth: jwt, url: e, status: "archived" });
    expect(await provenanceOf(archived.body.id)).not.toBeNull();
    expect(await resolve(f.companyId, e)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous", detail: { why: "not_active" } });

    // Another company's product with the same URL does not count.
    const g = nextPullUrl();
    const other = await seed();
    await registerViaRoute(other, { auth: other.jwt(other.writerId, other.issueRunId), url: g });
    const mine = await registerViaRoute(f, { auth: jwt, url: g });
    const resolved = await resolve(f.companyId, g);
    expect(resolved).toMatchObject({ kind: "ok", owner: { workProductId: mine.body.id } });

    // The bound owner never moves: a re-registration after the old one is removed is owner_changed.
    const bound = (resolved as Extract<RegisteredWriterResolution, { kind: "ok" }>).owner;
    await workProductService(db).remove(mine.body.id, null);
    const again = await registerViaRoute(f, { auth: jwt, url: g });
    expect(again.status).toBe(201);
    expect(await resolve(f.companyId, g, bound)).toMatchObject({ kind: "terminal", reason: "owner_changed" });
    expect(await resolve(f.companyId, g, { ...bound, workProductId: again.body.id })).toMatchObject({ kind: "ok" });

    // Uses the bounded index, with exact URL equality.
    const plan = await db.execute(sql`EXPLAIN (FORMAT JSON) SELECT id FROM issue_work_products
      WHERE company_id = ${f.companyId}::uuid AND type = 'pull_request' AND url IS NOT NULL
        AND hashtextextended(url, 0) = hashtextextended(${g}, 0) AND url = ${g}`) as unknown as Array<Record<string, unknown>>;
    await db.execute(sql`SET enable_seqscan = off`);
    const forced = await db.execute(sql`EXPLAIN (FORMAT JSON) SELECT id FROM issue_work_products
      WHERE company_id = ${f.companyId}::uuid AND type = 'pull_request' AND url IS NOT NULL
        AND hashtextextended(url, 0) = hashtextextended(${g}, 0) AND url = ${g}`) as unknown as Array<Record<string, unknown>>;
    await db.execute(sql`RESET enable_seqscan`);
    expect(plan.length).toBeGreaterThan(0);
    expect(JSON.stringify(forced)).toContain("issue_work_products_company_pr_url_hash_idx");
  });

  it("a writer's open registration makes the gate wait; the gate's lock makes the writer wait", async () => {
    const f = await seed();
    const url = nextPullUrl();
    await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url });

    // 1. An uncommitted second registration holds the shared key: the gate waits.
    let releaseWriter!: () => void;
    const writerHolds = new Promise<void>(resolve => { releaseWriter = resolve; });
    let writerInserted!: () => void;
    const inserted = new Promise<void>(resolve => { writerInserted = resolve; });
    const writer = second.transaction(async tx => {
      await tx.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.otherTaskId, type: "pull_request",
        provider: "github", title: "late", url, status: "active" });
      writerInserted();
      await writerHolds;
    });
    await inserted;
    expect(await resolve(f.companyId, url)).toEqual({ kind: "wait", reason: "registration_busy" });
    releaseWriter();
    await writer;
    expect(await resolve(f.companyId, url)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous", detail: { candidates: 2 } });

    // 2. While a gate holds the key, a registration of that URL waits for it;
    //    the gate's own recount is not affected, and the next gate sees the new row.
    const url2 = nextPullUrl();
    await registerViaRoute(f, { auth: f.jwt(f.writerId, f.issueRunId), url: url2 });
    let releaseGate!: () => void;
    const gateHolds = new Promise<void>(resolve => { releaseGate = resolve; });
    let gateLocked!: (r: RegisteredWriterResolution) => void;
    const locked = new Promise<RegisteredWriterResolution>(resolve => { gateLocked = resolve; });
    const gate = db.transaction(async tx => {
      gateLocked(await resolveRegisteredPullRequestWriter(tx, { companyId: f.companyId, canonicalUrl: url2 }));
      await gateHolds;
    });
    expect(await locked).toMatchObject({ kind: "ok" });
    const blocked = await second.transaction(async tx => {
      await tx.execute(sql`SET LOCAL lock_timeout = '300ms'`);
      return await tx.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.otherTaskId, type: "pull_request",
        provider: "github", title: "blocked", url: url2, status: "active" }).then(() => "inserted", (error: unknown) => {
        const cause = (error as { cause?: { code?: string } }).cause;
        return (error as { code?: string }).code ?? cause?.code ?? String(error);
      });
    }).catch((error: unknown) => (error as { code?: string }).code ?? (error as { cause?: { code?: string } }).cause?.code ?? String(error));
    expect(blocked).toBe("55P03");
    // An unrelated URL and an unrelated column update never wait on the gate.
    const elsewhere = await second.transaction(async tx => {
      await tx.execute(sql`SET LOCAL lock_timeout = '300ms'`);
      await tx.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.otherTaskId, type: "pull_request",
        provider: "github", title: "elsewhere", url: nextPullUrl(), status: "active" });
      await tx.update(issueWorkProducts).set({ title: "renamed while gated" })
        .where(sql`${issueWorkProducts.companyId} = ${f.companyId}::uuid AND ${issueWorkProducts.url} = ${url2}`);
      return "ok";
    });
    expect(elsewhere).toBe("ok");
    // A status change of that registration decides whether it is live, so it waits too.
    const statusChange = await second.transaction(async tx => {
      await tx.execute(sql`SET LOCAL lock_timeout = '300ms'`);
      return await tx.update(issueWorkProducts).set({ status: "archived" })
        .where(sql`${issueWorkProducts.companyId} = ${f.companyId}::uuid AND ${issueWorkProducts.url} = ${url2}`)
        .then(() => "updated", (error: unknown) => (error as { code?: string }).code ?? (error as { cause?: { code?: string } }).cause?.code ?? String(error));
    }).catch((error: unknown) => (error as { code?: string }).code ?? (error as { cause?: { code?: string } }).cause?.code ?? String(error));
    expect(statusChange).toBe("55P03");
    const late = second.transaction(async tx => {
      await tx.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.otherTaskId, type: "pull_request",
        provider: "github", title: "after gate", url: url2, status: "active" });
    });
    releaseGate();
    await gate;
    await late;
    expect(await resolve(f.companyId, url2)).toMatchObject({ kind: "terminal", reason: "owner_ambiguous", detail: { candidates: 2 } });
  });

  it("registers and moves a 100 KB URL; the lookup refuses a non-canonical one", async () => {
    const f = await seed();
    const longUrl = `https://github.com/example-org/review-return/pull/1?${"q".repeat(100_000)}`;
    const svc = workProductService(db);
    const created = await svc.createForIssue(f.taskId, f.companyId, { type: "pull_request", provider: "github", title: "long",
      url: longUrl, status: "active" }, null);
    expect(created?.url).toBe(longUrl);
    const moved = await svc.update(created!.id, { url: `${longUrl}r` }, null);
    expect(moved?.url).toBe(`${longUrl}r`);
    expect(await resolve(f.companyId, longUrl)).toMatchObject({ kind: "terminal", reason: "owner_missing",
      detail: { why: "invalid_reference" } });
  });

  it("opposing URL moves, imports and admissions never deadlock or fail a generic write", async () => {
    const f = await seed();
    const svc = workProductService(db);
    const svc2 = workProductService(second);
    const u1 = nextPullUrl(), u2 = nextPullUrl();
    const r1 = (await svc.createForIssue(f.taskId, f.companyId, { type: "pull_request", provider: "github", title: "r1", url: u1,
      status: "active" }, null))!;
    const r2 = (await svc.createForIssue(f.otherTaskId, f.companyId, { type: "pull_request", provider: "github", title: "r2", url: u2,
      status: "active" }, null))!;
    // A deadlock never resolves on its own: Postgres aborts one side with 40P01
    // after deadlock_timeout, so any cycle shows up in `errors`.
    const errors: string[] = [];
    const outcomes = new Map<string, number>();
    const record = (kind: string) => outcomes.set(kind, (outcomes.get(kind) ?? 0) + 1);
    const ROUNDS = Number(process.env.PAPERCLIP_REGISTRATION_LOCK_ROUNDS ?? 500);
    for (let round = 0; round < ROUNDS; round += 1) {
      const flip = round % 2 === 0;
      const results = await Promise.allSettled([
        svc.update(r1.id, { url: flip ? u2 : u1 }, null),
        svc2.update(r2.id, { url: flip ? u1 : u2 }, null),
        svc.createManyForImport([{ companyId: f.companyId, issueId: f.taskId, projectId: null, type: "pull_request",
          provider: "github", externalId: null, title: `import ${round}`, url: flip ? u1 : u2, status: "active",
          reviewState: "none", isPrimary: false, healthStatus: "unknown", summary: null, metadata: null,
          executionWorkspaceId: null, runtimeServiceId: null, createdByRunId: null, sourceTrust: null } as never], null, f.companyId),
        second.transaction(async tx => {
          for (const url of flip ? [u2, u1] : [u1, u2]) {
            record((await resolveRegisteredPullRequestWriter(tx, { companyId: f.companyId, canonicalUrl: url })).kind);
          }
        }),
        db.transaction(async tx => {
          record((await resolveRegisteredPullRequestWriter(tx, { companyId: f.companyId, canonicalUrl: flip ? u1 : u2 })).kind);
        }),
      ]);
      for (const result of results) {
        if (result.status === "rejected") {
          const error = result.reason as { code?: string; cause?: { code?: string }; message?: string };
          errors.push(`${round}: ${error.code ?? error.cause?.code ?? ""} ${error.message ?? String(error)}`);
        }
      }
    }
    expect(errors).toEqual([]);
    expect((outcomes.get("terminal") ?? 0) + (outcomes.get("wait") ?? 0) + (outcomes.get("ok") ?? 0)).toBe(ROUNDS * 3);
  }, 300_000);

  it("bumps a resource's authority revision only on an authority change, and pins direct writes", async () => {
    const f = await seed();
    const endpointId = randomUUID();
    const appId = randomUUID(), connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: appId, companyId: f.companyId, applicationKey: `chat:github:${endpointId}`,
      name: "GitHub", type: "chat", status: "active" });
    await db.insert(toolConnections).values({ id: connectionId, companyId: f.companyId, applicationId: appId, name: "GitHub",
      uid: `chat-github-${endpointId}`, connectionPurpose: "channel", transport: "chat_sdk", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId: f.companyId, connectionId, provider: "github",
      publicId: `gh-${endpointId}`, assignedAgentId: f.writerId, status: "active" });
    const [resource] = await db.insert(chatEndpointResources).values({ companyId: f.companyId, endpointId, type: "repository",
      providerResourceId: "123", label: "example-org/review-return", enabled: true,
      metadata: { providerRepositoryId: "123" } }).returning();
    const revision = async () => (await db.select({ r: chatEndpointResources.authorityRevision }).from(chatEndpointResources)
      .where(eq(chatEndpointResources.id, resource!.id)))[0]!.r;
    const set = (values: Partial<typeof chatEndpointResources.$inferInsert>) =>
      db.update(chatEndpointResources).set(values).where(eq(chatEndpointResources.id, resource!.id));
    expect(await revision()).toBe(0);
    await set({ enabled: true });
    expect(await revision(), "no-op toggle").toBe(0);
    await set({ enabled: false });
    await set({ enabled: true });
    expect(await revision(), "disable then re-enable").toBe(2);
    await set({ label: "renamed", detail: "x", metadata: { providerRepositoryId: "123", note: "unrelated" } });
    expect(await revision(), "unrelated edits").toBe(2);
    await set({ metadata: { providerRepositoryId: "456" } });
    expect(await revision(), "repository id").toBe(3);
    await set({ availability: "unavailable" });
    expect(await revision()).toBe(4);
    await set({ authorityRevision: 0 });
    expect(await revision(), "direct write pinned").toBe(4);
    await set({ authorityRevision: 99, enabled: false });
    expect(await revision(), "supplied value ignored on a bump").toBe(5);
    const [fresh] = await db.insert(chatEndpointResources).values({ companyId: f.companyId, endpointId, type: "repository",
      providerResourceId: "789", label: "example-org/other", enabled: true, authorityRevision: 7,
      metadata: { providerRepositoryId: "789" } }).returning();
    expect(fresh!.authorityRevision, "an insert starts at 0").toBe(0);
  });
});
