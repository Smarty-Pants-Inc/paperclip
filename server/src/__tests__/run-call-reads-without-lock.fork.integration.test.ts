import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { issueComments, nativeRunFinalizations } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { idleAdmissionMiddleware, trackIdleRequestHandlers } from "../middleware/idle-admission.js";
import { issueRoutes } from "../routes/issues.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { bindNativeExecutionLease, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// Fork: the reads that a running run asks for most hold no row lock, so a slow one can't keep the run's lease from being
// renewed. A lock leaves its transaction's number on the row, also after the commit, and a read-only transaction leaves
// none: the number on the lease's row stays the same over the whole call. It changes when a statement of the call is judged
// unclear, as by a new word in its text. What other test files write on a shared server doesn't change it.
describeEmbeddedPostgres("the reads of a running run through the real routes", () => {
  const fixture = nativeRestartFixture();
  beforeEach(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "test-only"); });
  afterEach(() => { vi.unstubAllEnvs(); });

  it("take no row lock", async () => {
    const { db, issueId, runId } = await fixture.seedRun("READS");
    const { agentId, companyId, runtimeRoot } = fixture.current;
    const lease = { runId, companyId, leaseOwner: "native-execution:reader", controllerGeneration: 1 };
    await db.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId(), controllerGeneration: 1, controllerPid: 1,
      controllerProcessStartedAt: new Date(0), leaseOwner: lease.leaseOwner, leaseExpiresAt: new Date(Date.now() + 600_000) })
      .where(eq(nativeRunFinalizations.runId, runId));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, body: "a comment to read" }).returning();
    setNativeExecutionActive(runId, true);
    bindNativeExecutionLease(lease);
    const app = express();
    app.use(idleAdmissionMiddleware);
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "reads")))));
    app.use(errorHandler);
    trackIdleRequestHandlers(app);
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const headers = { authorization: `Bearer ${createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId)}` };
    const read = async (path: string) => {
      const response = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/api${path}`, { headers });
      await response.arrayBuffer();
      return response.status;
    };
    const lastLock = async () => (await db.select({ by: sql<string>`xmax::text` }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runId)))[0]!.by;
    try {
      const paths = [`/issues/${issueId}`, `/issues/${issueId}/heartbeat-context`, `/issues/${issueId}/comments`,
        `/issues/${issueId}/comments?limit=50&order=desc`, `/issues/${issueId}/recent-comments`, `/issues/${issueId}/comments/${comment!.id}`,
        `/companies/${companyId}/issues`, `/companies/${companyId}/issues?assigneeAgentId=${agentId}`, `/companies/${companyId}/issues?q=recover%20reads`];
      const found: Record<string, unknown> = {};
      for (const path of paths) {
        await read(path); // Work that only a first call does.
        const before = await lastLock();
        found[path] = { status: await read(path), locked: await lastLock() !== before };
      }
      expect(found).toEqual(Object.fromEntries(paths.map(path => [path, { status: 200, locked: false }])));
      // The same measure sees the lock of a statement that keeps it.
      const before = await lastLock();
      await db.transaction(tx => tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId)).for("share"));
      expect(await lastLock()).not.toBe(before);
    } finally {
      setNativeExecutionActive(runId, false, companyId);
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 120_000);
});
