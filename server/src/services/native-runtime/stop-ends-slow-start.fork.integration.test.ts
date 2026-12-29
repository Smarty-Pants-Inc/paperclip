// Fork: an agent's program can need long to open a saved conversation, and the Runner now leaves it up to 48 seconds. A person's Stop
// ends that start at once instead of waiting for it. Real Stop route, queue, PostgreSQL, executor, Runner and sandbox files; the
// sandbox provider and the model are stand-ins. The program never answers here.
import { readFileSync } from "node:fs";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const runner = process.env.PAPERCLIP_TEST_NEWER_RUNNERD ?? defaultCapabilityRunnerdBinary();

describeEmbeddedPostgres("a Stop while the agent's program starts slowly", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);

  // An older Runner doesn't hear a Stop during a start: with it the Stop waits for the Runner's own limit, as before.
  (boxSupported && readFileSync(runner).includes("startStopVersion") ? realProcessIt : realProcessIt.skip)("ends the start, and her message was given to nobody", async () => {
    const t = await refusingSandboxTask(fixture);
    try {
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_BINARY_PATH", runner);
      await t.wake();
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded"]);
      expect((await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).closed).toBe(1);
      await t.holdNextResume();
      const working = t.say("Check May.").then(() => t.drain());
      await expect.poll(async () => (await t.opens()).map(open => open.event), { timeout: 60_000, interval: 50 }).toContain("resume");
      const slow = (await t.runs()).at(-1)!.id;

      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never; next(); });
      app.use("/api", agentRoutes(t.db));
      app.use(errorHandler);
      const pressed = performance.now(), answer = await request(app).post(`/api/heartbeat-runs/${slow}/cancel`).send({});
      await working;
      // Well under the 25 and 48 seconds after which a Runner gives a start up by itself.
      expect({ status: answer.status, atOnce: performance.now() - pressed < 15_000 }, `after ${Math.round(performance.now() - pressed)} ms`).toEqual({ status: 200, atOnce: true });
      expect((await t.runs()).find(run => run.id === slow)!.status).not.toBe("running");
      expect(await t.heard("Check May.")).toBe(0);
    } finally { await t.close(); }
  }, 240_000);
});
