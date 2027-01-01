// Fork: a run that takes over a conversation can save its predecessor's turn under its own name before it begins its own turn.
// If its later save failed, a Stop during the next start must still save what is in the sandbox.
import { and, eq, inArray } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { recordWarmSessionOwnerClosed } from "./native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("saving the conversation when a person stops the next start", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each(["before", "during", "after"] as const)("checks a current save made %s the last turn", async when => {
    const t = await refusingSandboxTask(fixture);
    try {
      t.provider.reopenRecordedFolder = true;
      const { db, companyId, issueId, environmentId } = t;
      const [previous] = await t.wake();
      expect(previous?.status).toBe("succeeded");
      const runId = previous!.id;
      await expect.poll(async () => (await closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" })).closed,
        { timeout: 60_000 }).toBe(1);
      await recordWarmSessionOwnerClosed(db, { companyId, runId, controllerBootId: currentControllerBootId() });
      const current = () => db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
        eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")));
      const events = await db.select({ type: heartbeatRunEvents.eventType, at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, ["turn.started", "turn.completed"])));
      const began = events.find(event => event.type === "turn.started")!.at.getTime();
      const ended = events.find(event => event.type === "turn.completed")!.at.getTime();
      const [save] = await current();
      expect(save?.runId).toBe(runId);
      expect(save!.createdAt.getTime()).toBeGreaterThan(ended);
      // Change only the recorded time of the save. The sandbox still has the whole turn.
      if (when !== "after") {
        const at = when === "before" ? began - 1 : Math.floor((began + ended) / 2);
        if (when === "during") expect(at).toBeGreaterThan(began);
        expect(at).toBeLessThan(ended);
        await db.update(nativeHarnessBackups).set({ createdAt: new Date(at) }).where(eq(nativeHarnessBackups.id, save!.id));
      }

      await t.holdNextResume();
      await t.say("Check May.");
      await t.heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await t.opens()).map(open => open.event), { timeout: 90_000 }).toContain("resume");
      const start = (await t.runs()).at(-1)!;
      expect(start.id).not.toBe(runId);
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as never;
        next();
      });
      app.use("/api", agentRoutes(db));
      await request(app).post(`/api/heartbeat-runs/${start.id}/cancel`).send({}).expect(200);
      const runs = await t.drain();
      expect(runs.map(run => run.status)).toEqual(["succeeded", "cancelled"]);
      expect(runs[1]!.resultJson?.providerStartEndedByStop).toBe(true);
      expect((await current()).map(row => row.runId)).toEqual([when === "after" ? runId : start.id]);
      if (when === "after") {
        expect((await current()).map(row => row.id)).toEqual([save!.id]);
        expect(await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, start.id))).toHaveLength(0);
      }
    } finally {
      await t.close();
    }
  }, 240_000);
});
