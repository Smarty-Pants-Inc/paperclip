// Fork: a newer push ends the review, not the person's queued message. The sandbox provider,
// model and object store are local stand-ins; PostgreSQL, Runner, queue and file recovery are real.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";

describeEmbeddedPostgres("a message written during a review that a newer push replaces", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each([
    { shared: false, stopFirst: false }, { shared: true, stopFirst: false },
    { shared: false, stopFirst: true }, { shared: true, stopFirst: true },
  ])("starts once on the saved files (shared work: $shared, Stop before the message: $stopFirst)", async ({ shared, stopFirst }) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    const t = await refusingSandboxTask(fixture);
    const board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    const message = "Look at April too.";
    try {
      t.provider.reopenRecordedFolder = true;
      await t.writeMonthOnNextTurn();
      await t.holdNextTurn();
      await board.comment("Review the change.");
      await expect.poll(async () => {
        await t.heartbeat.resumeQueuedRuns();
        return t.heard("Review the change.");
      }, { timeout: 60_000 }).toBe(1);
      const [review] = await t.runs();

      if (stopFirst) {
        // The model hasn't acknowledged the turn yet. The page's Stop is held for it.
        const page = express();
        page.use(express.json());
        page.use((req, _res, next) => {
          req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
          next();
        });
        page.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
        page.use(errorHandler);
        await request(page).post(`/api/heartbeat-runs/${review!.id}/cancel`).send({}).expect(202);
        expect((await t.runs())[0]!.resultJson).toMatchObject({ personStopHeld: {} });
      }

      await board.comment(message);
      expect(await t.heard(message)).toBe(0);
      expect((await t.runs()).map(run => run.status)).toEqual(["running"]);
      await t.writeMonthOnNextTurn();
      // The system callback in app.ts, not an operator cancellation.
      await t.heartbeat.cancelRun(review!.id, "A replacement GitHub review is queued for the current head",
        { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });

      // Drive only ordinary server passes. No new message or manual Retry.
      async function pass() {
        await t.heartbeat.reapOrphanedRuns();
        await t.heartbeat.sweepPendingCleanupLeases();
        await t.heartbeat.resumeQueuedRuns();
      }
      await expect.poll(async () => {
        await pass();
        return (await t.holds()).some(hold => {
          const save = hold.evidence.systemRecovery as { sourceRunId: string; state: string } | undefined;
          return save?.sourceRunId === review!.id && save.state === "complete";
        });
      }, { timeout: 180_000, interval: 1_000 }).toBe(true);
      await pass();
      await t.drain();
      await pass();
      expect(await t.heard(message)).toBe(1);
      expect((await t.runs()).map(run => run.status)).toEqual(["cancelled", "succeeded"]);

      // Both turns appended to the same file, not to separate copies of the workspace.
      expect(t.boxes.size).toBe(1);
      const [box] = t.boxes.values();
      const root = box!.outside("/box");
      const files = (await readdir(root, { recursive: true })).filter(name => name.endsWith("/month.txt"));
      expect(files).toHaveLength(1);
      expect(await readFile(join(root, files[0]!), "utf8")).toBe("MarchMarch");
    } finally {
      await t.close();
    }
  }, 300_000);
});
