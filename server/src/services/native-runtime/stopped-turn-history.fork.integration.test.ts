// Fork: Stop through the board route with a real Runner, PostgreSQL and sandbox files. Only the provider and model are stand-ins.
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRunEvents, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const shared = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
describeEmbeddedPostgres("the end of a stopped turn in the run history", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, endWork = async () => {};
  afterEach(async () => {
    await endWork();
    endWork = async () => {};
    await t?.close();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
  });

  boxIt.each((["writing", "silent", "late"] as const).flatMap(mode => [["Pi", mode], ["Codex", mode]] as const))(
    "%s: one end when the provider is %s", async (provider, mode) => {
    // Construct the fixture before enabling the shared worker, as in stopped-turn-without-answer.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    t = await refusingSandboxTask(fixture, { codex: provider === "Codex" });
    t.provider.reopenRecordedFolder = true;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
    app.use("/api", agentRoutes(t.db), issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).closed,
      { timeout: 60_000 }).toBe(1);
    await recordWarmSessionOwnerClosed(t.db, { companyId: t.companyId, runId: first!.id, controllerBootId: currentControllerBootId() });
    await t.holdTurnOfNextProvider([], mode);
    await t.say("Check the ledger too.");
    void t.heartbeat.resumeQueuedRuns();
    const running = async () => (await t.runs()).at(-1)!;
    const history = (runId: string) => t.db.select({ type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload, seq: heartbeatRunEvents.seq })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, runId))).orderBy(heartbeatRunEvents.seq);
    await expect.poll(async () => (await history((await running()).id)).some(event => event.type === "turn.accepted"), { timeout: 60_000 }).toBe(true);
    const stopped = await running();
    endWork = await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, fixture.current.temporary.connectionString);
    const accepted = (await history(stopped.id)).find(event => event.type === "turn.accepted");
    const turnId = (accepted?.payload?.prpEvent as { turnId: string }).turnId;
    expect(turnId).toBeTruthy();
    const stop = await request(app).post(`/api/heartbeat-runs/${stopped.id}/cancel`).send({});
    expect(stop.status).toBeLessThan(300);
    await expect.poll(async () => (await t.stopLog("interrupts")).length, { timeout: 30_000 }).toBeGreaterThan(0);
    if (mode === "late") await t.answerStop();
    const body = "Only April, please.";
    await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body }).expect(res => { expect(res.status).toBeLessThan(300); });
    const coordinator = async () => (await t.db.select({ owner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, t.companyId), eq(nativeRunFinalizations.runId, stopped.id))))[0];
    await expect.poll(async () => (await coordinator())?.owner, { timeout: 180_000, interval: 200 }).toBeNull();
    await expect.poll(() => t.heard(body), { timeout: 120_000 }).toBe(1);
    expect((await t.runs()).find(run => run.id === stopped.id)?.status).toBe("cancelled");
    if (mode === "writing") expect((await t.stopLog("deltas")).length).toBeGreaterThan(0);
    const events = await history(stopped.id);
    // Count the Runner's fact, not its second presentation in the activity stream.
    const reported = events.filter(e => ["turn.completed", "turn.cancelled", "turn.interrupted", "turn.failed"].includes(e.type) && e.payload?.prpEvent);
    const closed = events.filter(e => e.type === "native.turn.ended_by_stop");
    if (mode === "late") {
      expect(reported).toMatchObject([{ payload: { prpEvent: { turnId } } }]);
      expect(closed).toEqual([]);
    } else {
      expect(reported).toEqual([]);
      expect(closed).toMatchObject([{ payload: { turnId, providerTerminalObserved: false } }]);
    }
  }, 400_000);
});
