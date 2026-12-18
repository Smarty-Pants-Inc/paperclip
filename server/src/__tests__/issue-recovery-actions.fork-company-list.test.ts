// test-budget:allow-standalone-db: exercise signed runs and inherited task privacy without changing the upstream suite.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createDb, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { authorizationReadScope } from "../services/authorization-read-scope.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { seedIssueReadVisibilityFixture } from "./helpers/issue-read-visibility-fixture.js";

describe("company recovery action reads", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const app = express();

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    database = await startEmbeddedPostgresTestDatabase("company-recovery-actions-");
    db = createDb(database.connectionString);
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use(authorizationReadScope);
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))));
    app.use(errorHandler);
  }, 60_000);

  afterAll(async () => {
    vi.unstubAllEnvs();
    await database?.cleanup();
  });

  async function seed() {
    const f = await seedIssueReadVisibilityFixture(db);
    const { companyId, boundaryRootId, unreadablePrivateIds, grantedPrivateIds } = f;
    const privateChild = unreadablePrivateIds[1]!;
    const grantedChild = grantedPrivateIds[1]!;
    const identifier = `V${companyId.slice(0, 6).toUpperCase()}-1`;
    await db.update(issues).set({ identifier }).where(eq(issues.id, boundaryRootId));
    const now = Date.now();
    async function action(issueId: string, minutes: number, status = "active", ownerType = "system", company = companyId) {
      const updatedAt = new Date(now - minutes * 60_000);
      const resolvedAt = ["resolved", "cancelled"].includes(status) ? updatedAt : null;
      const id = randomUUID();
      const data = { id, kind: "active_run_watchdog", cause: "native_provider_process_crashed", status, ownerType,
        createdAt: updatedAt, updatedAt, resolvedAt };
      await db.insert(issueRecoveryActions).values({ ...data, companyId: company, sourceIssueId: issueId,
        fingerprint: randomUUID(), nextAction: "internal instruction", evidence: { note: "private evidence" },
        ownerAgentId: ownerType === "agent" ? f.readerAgentId : null });
      return { ...data, issueId, issueIdentifier: issueId === boundaryRootId ? identifier : null,
        createdAt: updatedAt.toISOString(), updatedAt: updatedAt.toISOString(), resolvedAt: resolvedAt?.toISOString() ?? null };
    }
    await action(f.foreignIds[0]!, 1, "active", "board", f.foreignCompanyId);
    const hidden = await action(privateChild, 2);
    const root = await action(boundaryRootId, 3);
    const granted = await action(grantedChild, 4, "escalated", "agent");
    const outside = await action(f.publicIds[2]!, 7, "active", "board");
    const closed = await action(boundaryRootId, 5, "resolved", "board");
    await action(privateChild, 6, "cancelled", "user");
    await action(boundaryRootId, 25 * 60, "resolved");

    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: f.lowTrustRootAgentId,
      status: "running", contextSnapshot: { issueId: boundaryRootId } });
    function reader(agentId: string, id: string, scope?: Parameters<typeof createLocalAgentJwt>[5]) {
      const token = createLocalAgentJwt(agentId, companyId, "process", id, null, scope);
      if (!token) throw new Error("Missing test JWT configuration");
      return (path: string) => request(app).get(`/api${path}`).set("Authorization", `Bearer ${token}`);
    }
    return { ...f, privateChild, grantedChild, hidden, root, granted, outside, closed, path: `/companies/${companyId}/recovery-actions`,
      get: reader(f.readerAgentId, f.runId), restricted: reader(f.lowTrustRootAgentId, runId),
      skillTest: reader(f.readerAgentId, f.runId, { kind: "skill_test", issueId: boundaryRootId }) };
  }

  it("counts an unreadable private child once, includes a granted child, and excludes other companies entirely", async () => {
    const { get, path, privateChild, grantedChild, hidden, root, granted, outside, foreignCompanyId } = await seed();
    await get(`/issues/${privateChild}/recovery-actions`).expect(404);
    await get(`/issues/${grantedChild}/recovery-actions`).expect(200);
    const response = await get(path).expect(200);
    expect(response.body).toEqual({ actions: [root, granted, outside], hiddenCount: 1, nextOffset: null });
    expect((await get(path).query({ since: hidden.updatedAt }).expect(200)).body)
      .toEqual({ actions: [], hiddenCount: 1, nextOffset: null });
    await get(`/companies/${foreignCompanyId}/recovery-actions`).expect(403);
  });

  it("applies a low-trust run's task boundary just like single-issue reads", async () => {
    const { restricted, get, path, boundaryRootId, outside, root } = await seed();
    await restricted(`/issues/${boundaryRootId}/recovery-actions`).expect(200);
    await get(`/issues/${outside.issueId}/recovery-actions`).expect(200);
    await restricted(`/issues/${outside.issueId}/recovery-actions`).expect(404);
    const response = await restricted(path).expect(200);
    expect(response.body).toEqual({ actions: [root], hiddenCount: 3, nextOffset: null });
  });

  it("does not grant a single-task skill test a company-wide read", async () => {
    const { skillTest, path } = await seed();
    await skillTest(path).expect(403);
  });

  it("pages visible actions in update order, filters by time and never changes stored actions", async () => {
    const { get, path, root, granted, outside, closed, companyId } = await seed();
    // The individual issue route can cancel stale holds on terminal issues. This list must not.
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, outside.issueId));
    const stored = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, companyId))
      .orderBy(issueRecoveryActions.id);
    const before = await stored();
    expect((await get(`${path}?status=open&limit=1`).expect(200)).body)
      .toEqual({ actions: [root], hiddenCount: 1, nextOffset: 1 });
    expect((await get(`${path}?limit=2&offset=1`).expect(200)).body)
      .toEqual({ actions: [granted, outside], hiddenCount: 1, nextOffset: null });
    expect((await get(path).query({ since: root.updatedAt }).expect(200)).body)
      .toEqual({ actions: [root], hiddenCount: 1, nextOffset: null });
    expect((await get(`${path}?status=recent`).expect(200)).body)
      .toEqual({ actions: [closed], hiddenCount: 1, nextOffset: null });
    for (const query of ["limit=0", "offset=-1", "status=all", "since=invalid"]) {
      await get(`${path}?${query}`).expect(400);
    }
    expect(await stored()).toEqual(before);
  });
});
