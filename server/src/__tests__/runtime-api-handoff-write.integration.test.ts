import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { assets, heartbeatRunEvents, heartbeatRuns, issueAttachments, nativeRunFinalizations, storedObjectDeletions } from "@paperclipai/db";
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
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { createDurableRunLogStore } from "../services/run-log-store.js";
import { createNativeRunTrace, NATIVE_RUN_SPAN_EVENT_TYPE } from "../services/native-runtime/native-run-trace.js";
import { admittedRunCallsSettled, isRunHandedOffForShutdown } from "../services/heartbeat/shutdown-handoff.js";
import { bindNativeExecutionLease, markNativeExecutionLeaseReleased, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { nativeExecutionLeaseHeldByThisController } from "../services/native-runtime/native-execution-lease.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { executeRunnerApi } from "../services/native-runtime/runner-api-client.js";
import { createStoredObjectDeletion } from "../services/tool-access/connections/stored-object-deletion.js";
import { closeHttpListenerForShutdown } from "../shutdown.js";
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

  it.each(["storage", "insert", "connected-storage", "delete", "cut-delete", "finalizer", "stop", "release", "reply"] as const)("preserves attachment ownership across %s", async stage => {
    if (stage === "stop") vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const waitAtInsert = stage === "insert" || stage === "stop" || stage === "release";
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
    bindNativeExecutionLease({ runId, companyId, leaseOwner: "native-execution:outgoing", controllerGeneration: 1 });
    setLiveRunDurableOwnership(async (_run, lease) => !!lease && nativeExecutionLeaseHeldByThisController(db, lease));
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "uploads")));
    const put = storage.putFile.bind(storage);
    const stored = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    storage.putFile = async input => {
      const result = await put(input);
      if (input.originalFilename === "cut.txt") {
        stored.resolve();
        if (!waitAtInsert) await release.promise;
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
      // Persist a real native span around the successful Runner operation. Read back both the original
      // run's log and its native event row, not an in-memory recorder or the successor's recovery event.
      const basePath = join(runtimeRoot, "run-logs");
      const logs = createDurableRunLogStore({ basePath });
      const log = await logs.begin({ companyId, agentId, runId, newRun: true });
      await db.update(heartbeatRuns).set({ logStore: log.store, logRef: log.logRef }).where(eq(heartbeatRuns.id, runId));
      const trace = createNativeRunTrace({ runId, onEvent: async event => {
        await appendHeartbeatRunEvent(db, { companyId, agentId, runId, ...event,
          owner: { authorityRunId: runId, bootId: currentControllerBootId(), generation: 1 } });
        await logs.append(log, { stream: "system", chunk: JSON.stringify(event), ts: new Date().toISOString() });
      } });
      expect(await trace.measure("runner.api.upload", () => upload("control.txt"))).toMatchObject({ ok: true, status: 201 });
      await trace.finish("ok");
      await logs.flush?.(log);
      const readTrace = async () => {
        const [original] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
        expect(original).toMatchObject({ logStore: log.store, logRef: log.logRef });
        const { content } = await createDurableRunLogStore({ basePath }).read({ store: log.store, logRef: original!.logRef! });
        const rows = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
          eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, NATIVE_RUN_SPAN_EVENT_TYPE))).orderBy(heartbeatRunEvents.seq);
        return { content, rows };
      };
      const before = await readTrace();
      expect(before.content).toContain("runner.api.upload");
      expect(before.rows).toContainEqual(expect.objectContaining({ runId, payload: expect.objectContaining({ span: "runner.api.upload", outcome: "ok" }) }));
      expect(await attachments()).toHaveLength(1);
      if (stage === "delete" || stage === "cut-delete") {
        // Pause after the real storage removal, before the route can do any further SQL. It must already
        // have atomically removed the reference and left durable cleanup for a successor.
        const [attachment] = await attachments();
        const [asset] = await db.select().from(assets).where(eq(assets.id, attachment!.assetId));
        const remove = storage.deleteObject.bind(storage);
        storage.deleteObject = async (...args) => {
          await remove(...args);
          stored.resolve();
          await release.promise;
        };
        const deleting = fetch(`${resolveLocalRuntimeApiUrl()}/api/attachments/${attachment!.id}`, {
          method: "DELETE", headers: { authorization: `Bearer ${createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId)}` },
        });
        await stored.promise;
        const pending = () => db.select().from(storedObjectDeletions).where(and(eq(storedObjectDeletions.companyId, companyId),
          eq(storedObjectDeletions.objectKey, asset!.objectKey)));
        try {
          expect((await storage.headObject(companyId, asset!.objectKey)).exists).toBe(false);
          expect(await attachments()).toHaveLength(0);
          expect(await pending()).toMatchObject([{ companyId, kind: "asset" }]);
          if (stage === "cut-delete") {
            const handingOff = heartbeatService(db).handOffNativeRunsForShutdown("SIGTERM");
            await expect.poll(() => isRunHandedOffForShutdown(runId)).toBe(true);
            expect(await admittedRunCallsSettled([{ companyId, runId }], 100)).toBe(false);
            expect(await handingOff).toContain(runId);
            expect(await claimNativeRestartRecoveries({ db, controller: successor, runIds: [runId], restartKind: "graceful" }))
              .toMatchObject([{ kind: "reattach_remote_runner", runId, controllerGeneration: 2 }]);
          }
        } finally { release.resolve(); }
        const reply = await deleting;
        if (stage === "delete") expect(reply.status).toBe(200);
        else {
          expect(await pending()).toHaveLength(1);
          await createStoredObjectDeletion(db, { runLogStore: () => logs, storage: () => storage }).drain(new AbortController().signal);
          expect(await readTrace()).toEqual(before);
        }
        expect(await pending()).toHaveLength(0);
        return;
      }
      if (waitAtInsert) {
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
      if (stage === "reply") {
        // A call still within budget keeps its actual 201 response and its committed attachment when the
        // final listener close starts. This is not the normal execution-lease release case below.
        const closing = closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 100, log: console });
        await expect.poll(() => server.listening).toBe(false);
        release.resolve();
        expect(await posting).toMatchObject({ ok: true, status: 201 });
        await closing;
        expect(await attachments()).toHaveLength(2);
        return;
      }
      if (stage === "finalizer") {
        // Normal release and finalizer acquisition preserve the controller boot and generation. Delay local
        // release notification so that the database proof, not just a process flag, has to refuse registration.
        await db.update(nativeRunFinalizations).set({ leaseOwner: `native-finalizer:${randomUUID()}` })
          .where(eq(nativeRunFinalizations.runId, runId));
        release.resolve();
        const reply = await posting;
        expect(await attachments()).toHaveLength(1);
        expect(reply).toMatchObject({ ok: false });
        return;
      }
      if (waitAtInsert) {
        await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity where datname=current_database()
          and wait_event_type='Lock' and query ilike '%insert into "assets"%'`)).length).toBe(1);
      }
      if (stage === "release") {
        markNativeExecutionLeaseReleased({ companyId, runId });
        // The blocked writer must be gone before the normal release needs its coordinator lock.
        await db.transaction(async tx => {
          await tx.execute(sql`set local lock_timeout = '5s'`);
          await tx.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null })
            .where(eq(nativeRunFinalizations.runId, runId));
        });
        expect(await posting).toMatchObject({ ok: false });
        expect(await attachments()).toHaveLength(1);
        return;
      }
      if (stage === "stop") {
        // At the INSERT the upload already owns the run row. Stop takes the coordinator first; if it can
        // obtain it now, each side would wait for the other. A real NOWAIT probe avoids relying on a victim.
        const coordinator = await db.transaction(async tx => tx.select({ id: nativeRunFinalizations.runId })
          .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update", { noWait: true }))
          .then(() => "acquired", error => error.cause?.code ?? error.code);
        release.resolve();
        await lock;
        expect(await posting).toMatchObject({ ok: true, status: 201 });
        expect(coordinator).toBe("55P03");
        return;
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
      const settledBeforeCut = await admittedRunCallsSettled([{ companyId, runId }], 100);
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
      expect(await readTrace()).toEqual(before);
      expect(settledBeforeCut).toBe(false);
      if (stage === "connected-storage") expect(await posting).toMatchObject({ ok: false, outcome: "unknown" });
    } finally {
      release.resolve();
      await lock;
      abort.abort();
      setNativeExecutionActive(runId, false, companyId);
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    }
  }, 60_000);
});
