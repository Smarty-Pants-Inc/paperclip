import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { heartbeatRuns, issueAttachments, nativeRunFinalizations } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { admitOnlyLiveRunCalls, liveRunCallLastBoundary, setLiveRunDurableOwnership } from "../http/live-run-call-admission.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { idleAdmissionMiddleware, trackIdleRequestHandlers } from "../middleware/idle-admission.js";
import { issueRoutes } from "../routes/issues.js";
import { resolveLocalRuntimeApiUrl, runtimeApiInternals } from "../runtime-api.js";
import { currentControllerBootId, currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { heartbeatService } from "../services/heartbeat.js";
import { admittedRunCallsSettled, isRunHandedOffForShutdown } from "../services/heartbeat/shutdown-handoff.js";
import { setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { nativeExecutionLeaseHeldByThisController } from "../services/native-runtime/native-execution-lease.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { executeRunnerApi } from "../services/native-runtime/runner-api-client.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace } from "./helpers/native-restart.js";

// The Runner can disconnect after upload but before registration. Its HTTP connection ending is not proof that
// the handler is done. Keep the old controller alive through the successor's actual reattach claim.
describeEmbeddedPostgres("a native attachment across controller hand-over", () => {
  const fixture = nativeRestartFixture();
  beforeEach(() => {
    // The restart fixture registers its own bare tunnel listener. Only the HTTP server below serves this run.
    runtimeApiInternals.resetForTests();
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  });
  afterEach(() => { setLiveRunDurableOwnership(null); runtimeApiInternals.resetForTests(); vi.unstubAllEnvs(); });

  it.each(["storage", "insert", "connected-storage"] as const)("cuts a call stuck at %s without blocking reattach or writing later", async stage => {
    const { db, issueId, runId, native } = await fixture.seedRun(`DRAIN-${stage}`);
    const { agentId, companyId, runtimeRoot, successor } = fixture.current;
    await db.update(heartbeatRuns).set({ processPid: process.pid, processStartedAt: new Date(0), runnerProfileJson: {
      nativeWorkspaceSync: remotePreparedWorkspace(), sessionCheckpoint: {
        identity: { companyId, agentId, issueId, runId, sessionId: native.normalizedSessionId },
        providerSessionId: "same-session", process: { providerPid: process.pid },
      },
    } }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId(), controllerGeneration: 1,
      controllerHostHash: currentProcessSpaceHash(), controllerPid: 2_147_000_000, controllerProcessStartedAt: new Date(0),
      leaseOwner: "native-execution:outgoing", leaseExpiresAt: new Date(Date.now() + 60_000),
    }).where(eq(nativeRunFinalizations.runId, runId));
    setNativeExecutionActive(runId, true);
    setLiveRunDurableOwnership(id => nativeExecutionLeaseHeldByThisController(db, id));
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "uploads")));
    const put = storage.putFile.bind(storage);
    const stored = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    storage.putFile = async input => {
      const result = await put(input);
      if (input.originalFilename === "cut.txt") {
        stored.resolve();
        if (stage !== "insert") await release.promise;
      }
      return result;
    };
    const closed = Promise.withResolvers<void>(), ended = Promise.withResolvers<void>();
    const app = express();
    app.use(idleAdmissionMiddleware);
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", liveRunCallLastBoundary);
    let cut = false;
    app.use((_req, res, next) => {
      if (cut) {
        res.once("close", closed.resolve);
        const end = res.end;
        res.end = function (this: typeof res, ...args: Parameters<typeof end>) {
          ended.resolve();
          return end.apply(this, args);
        } as typeof end;
      }
      next();
    });
    app.use("/api", issueRoutes(db, storage));
    app.use(errorHandler);
    trackIdleRequestHandlers(app);
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const abort = new AbortController();
    const upload = (filename: string) => executeRunnerApi({ operationId: "POST /api/companies/{companyId}/issues/{issueId}/attachments",
      pathParams: { issueId }, files: [{ path: filename }] }, { companyId, issueId, runId, workMode: "standard" }, {
      apiUrl: resolveLocalRuntimeApiUrl(), token: createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId)!,
      readFile: async () => ({ filename, bytes: Buffer.from("attachment"), contentType: "text/plain" }),
      saveResponse: async () => { throw new Error("unexpected binary response"); },
      fetch: (url, init) => fetch(url, { ...init, signal: abort.signal }),
    });
    const attachments = () => db.select().from(issueAttachments).where(eq(issueAttachments.issueId, issueId));
    let lock: Promise<void> | undefined;
    try {
      // Cover calls admitted before SIGTERM (early hand-off races the request drain) and during the run drain.
      if (stage !== "storage") admitOnlyLiveRunCalls(server);
      expect(await upload("control.txt")).toMatchObject({ ok: true, status: 201 });
      expect(await attachments()).toHaveLength(1);
      if (stage === "insert") {
        const locked = Promise.withResolvers<void>();
        lock = db.transaction(async tx => {
          await tx.execute(sql`lock table assets in share mode`);
          locked.resolve();
          await release.promise;
        });
        await locked.promise;
      }
      cut = true;
      const posting = upload("cut.txt");
      await stored.promise;
      if (stage === "insert") {
        await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity where datname=current_database()
          and wait_event_type='Lock' and query ilike '%insert into "assets"%'`)).length).toBe(1);
      }
      admitOnlyLiveRunCalls(server);
      if (stage !== "connected-storage") {
        abort.abort();
        expect(await posting).toMatchObject({ error: "api_transport_failure", outcome: "unknown" });
        await closed.promise;
      }
      const handingOff = heartbeatService(db).handOffNativeRunsForShutdown("SIGTERM");
      await expect.poll(() => isRunHandedOffForShutdown(runId)).toBe(true);
      // Exercise the same hand-over deadline with a short budget. Never release the storage/SQL wait to let
      // the successor through. The old transaction locks the heartbeat row before attempting its asset insert.
      const settledBeforeCut = await admittedRunCallsSettled([runId], 100);
      const claim = handingOff.then(async ids => {
        expect(ids).toContain(runId);
        return claimNativeRestartRecoveries({ db, controller: successor, runIds: [runId], restartKind: "graceful" });
      });
      const deadline = AbortSignal.timeout(5_000);
      await expect(Promise.race([claim, new Promise((_, reject) => deadline.addEventListener("abort",
        () => reject(new Error("successor still blocked by the cut upload")), { once: true }))]))
        .resolves.toEqual([expect.objectContaining({ kind: "reattach_remote_runner", runId, controllerGeneration: 2 })]);
      release.resolve();
      await lock;
      await ended.promise;
      expect(await attachments()).toHaveLength(1);
      expect(settledBeforeCut).toBe(false);
      if (stage === "connected-storage") expect(await posting).toMatchObject({ ok: false, outcome: "unknown" });
    } finally {
      release.resolve();
      await lock;
      abort.abort();
      setNativeExecutionActive(runId, false);
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    }
  }, 60_000);
});
