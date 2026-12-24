// Fork: a person presses Stop, and a moment later the provider cuts the same turn off by itself. The run ends as cancelled, by nobody, and only the
// Stop's mark is left. Neither the release of the run nor the regular look at assigned work, minutes later, takes the stopped work up again. The
// person's next message is answered. Real routes, queue, executor, Runner and store; the provider of the sandbox and the model are stand-ins.
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeAll, expect } from "vitest";
import { heartbeatRunEvents } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { currentProcessStartedAtMs } from "../controller-process-identity.js";

describeEmbeddedPostgres("a turn that its provider cuts off right after a person's Stop", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeAll(async () => { await currentProcessStartedAtMs(); });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const stop = async (runId: string) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId],
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false } as never; next(); });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
  };
  const seen = async () => JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.contextSnapshot?.wakeReason, (run.resultJson?.cancellation as { source?: string } | undefined)?.source]));

  boxIt.each(["this server", "another server"] as const)("stays stopped, and the next message is answered (the run is on %s)", async where => {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    await t.endlessTurns(true);
    if (where === "another server") { const other = await t.otherServer(); void t.say("Check March.", {}, other.wakeup).catch(() => undefined); }
    else { await t.say("Check March."); void t.heartbeat.resumeQueuedRuns(); }
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000, interval: 100 }).toBe(1);
    const runId = (await t.runs())[0]!.id;
    await expect.poll(async () => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).some(event => event.eventType === "turn.started"),
      { timeout: 40_000, interval: 100 }).toBe(true);
    // The Stop's own answer can come after the cut.
    const pressed = stop(runId);
    await new Promise(done => setTimeout(done, 2_000));
    await t.endlessTurns(false);
    await t.cutTurn();
    // The server that doesn't have the run accepts the Stop and hands it on.
    expect([200, 202]).toContain((await pressed).status);
    await expect.poll(async () => (await t.runs())[0]!.status, { timeout: 90_000, interval: 200 }).toBe("cancelled");
    await t.heartbeat.drainActiveRunExecutions();
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs())[0]!.resultJson?.cancellation, await seen()).toMatchObject({ source: "unknown" });
    expect(await t.runs(), await seen()).toHaveLength(1);
    // Eleven minutes later.
    for (const query of [sql`update heartbeat_runs set created_at = created_at - interval '11 minutes', started_at = started_at - interval '11 minutes', finished_at = finished_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes'`,
      sql`update issues set created_at = created_at - interval '11 minutes', updated_at = updated_at - interval '11 minutes'`]) await t.db.execute(query);
    expect(await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId }), await seen()).toMatchObject({ verdict: { kind: "ok", clause: "waiting", reason: "user_stop" } });
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.runs(), await seen()).toHaveLength(1);
    await t.say("And April.");
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.runs()).at(-1)!.status; }, { timeout: 90_000, interval: 500 }).toBe("succeeded");
    expect(await t.runs(), await seen()).toHaveLength(2);
  }, 300_000);
});
