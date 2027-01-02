// Fork: a newer push ends the review, not the person's queued message. The sandbox provider,
// model and object store are local stand-ins; PostgreSQL, Runner, queue and file recovery are real.
import { randomUUID } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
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
  type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
  const message = "Look at April too.";

  /** A review that has written a file and is still in its turn. */
  async function runningReview(t: Task, board: ReturnType<typeof sandboxBoard>) {
    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    await t.holdNextTurn();
    await board.comment("Review the change.");
    await expect.poll(async () => {
      await t.heartbeat.resumeQueuedRuns();
      return t.heard("Review the change.");
    }, { timeout: 60_000 }).toBe(1);
    return (await t.runs())[0]!;
  }
  /** Stop on the task's page. The model hasn't acknowledged the turn yet, so the press is held for it, and the run goes on. */
  async function pressStop(t: Task, runId: string, userId: string) {
    const page = express();
    page.use(express.json());
    page.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId] };
      next();
    });
    page.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    page.use(errorHandler);
    return request(page).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
  }
  // The system callback in app.ts, not an operator cancellation.
  const replace = (t: Task, runId: string) => t.heartbeat.cancelRun(runId, "A replacement GitHub review is queued for the current head",
    { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });
  /** Only ordinary server passes. No new message or manual Retry. */
  async function pass(t: Task) {
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.sweepPendingCleanupLeases();
    await t.heartbeat.resumeQueuedRuns();
  }
  /** The review's files are saved, and the passes after that have been here. */
  async function savedAndSettled(t: Task, runId: string) {
    await expect.poll(async () => {
      await pass(t);
      return (await t.holds()).some(hold => {
        const save = hold.evidence.systemRecovery as { sourceRunId: string; state: string } | undefined;
        return save?.sourceRunId === runId && save.state === "complete";
      });
    }, { timeout: 180_000, interval: 1_000 }).toBe(true);
    await pass(t);
    await t.drain();
    await pass(t);
  }

  boxIt.each([
    { shared: false, stopFirst: false }, { shared: true, stopFirst: false },
    { shared: false, stopFirst: true }, { shared: true, stopFirst: true },
  ])("starts once on the saved files (shared work: $shared, Stop before the message: $stopFirst)", async ({ shared, stopFirst }) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    const t = await refusingSandboxTask(fixture);
    const board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    try {
      const review = await runningReview(t, board);
      if (stopFirst) {
        expect((await pressStop(t, review.id, t.owner)).status).toBe(202);
        expect((await t.runs())[0]!.resultJson).toMatchObject({ personStopHeld: {} });
      }

      await board.comment(message);
      expect(await t.heard(message)).toBe(0);
      expect((await t.runs()).map(run => run.status)).toEqual(["running"]);
      await t.writeMonthOnNextTurn();
      await replace(t, review.id);
      await savedAndSettled(t, review.id);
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

  // The replacement ends the run, and its record names the system only. The person's press stands beside it.
  boxIt.each([
    { who: "its author", when: "before", shared: false }, { who: "its author", when: "before", shared: true },
    { who: "its author", when: "during", shared: false }, { who: "its author", when: "during", shared: true },
    { who: "somebody else", when: "before", shared: false }, { who: "somebody else", when: "before", shared: true },
  ])("after the message $who presses Stop, $when the replacement: only the author's own Stop holds it (shared work: $shared)", async ({ who, when, shared }) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    const t = await refusingSandboxTask(fixture);
    const board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    const own = who === "its author";
    let userId = t.owner;
    try {
      if (!own) {
        userId = randomUUID();
        await t.db.insert(authUsers).values({ id: userId, name: "Colleague", email: `${userId}@example.test`, emailVerified: true,
          createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
      }
      const review = await runningReview(t, board);
      await board.comment(message);
      if (when === "before") {
        expect((await pressStop(t, review.id, userId)).status).toBe(202);
        await replace(t, review.id);
      } else {
        // The box's Runner doesn't answer. The replacement's first write and then the press wait for the run's row, in this order.
        const [box] = t.boxes.values();
        expect(box!.signalRunners("SIGSTOP")).toBeGreaterThan(0);
        try {
          const waiting = async () => Number((await t.db.execute<{ n: string }>(sql`select count(*) as n from pg_stat_activity where wait_event_type = 'Lock'`))[0]!.n);
          let replaced: ReturnType<typeof replace> | undefined, pressed: ReturnType<typeof pressStop> | undefined;
          await t.db.transaction(async tx => {
            await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, review.id)).for("update");
            const others = await waiting();
            replaced = replace(t, review.id);
            await expect.poll(waiting, { timeout: 30_000, interval: 50 }).toBeGreaterThan(others);
            pressed = pressStop(t, review.id, userId);
            await expect.poll(waiting, { timeout: 30_000, interval: 50 }).toBeGreaterThan(others + 1);
          });
          await Promise.all([pressed, replaced]);
        } finally { box!.signalRunners("SIGCONT"); }
      }
      expect((await t.runs())[0]).toMatchObject({ errorCode: "github_review_superseded", resultJson: { personStop: { userId },
        cancellation: { source: "control_plane", initiator: { type: "system" } } } });
      await savedAndSettled(t, review.id);
      expect(await t.heard(message)).toBe(own ? 0 : 1);
      expect((await t.runs()).map(run => run.status)).toEqual(own ? ["cancelled"] : ["cancelled", "succeeded"]);
      // Held, not lost: the author's message still waits in its own request.
      const waiting = await t.db.select({ runId: agentWakeupRequests.runId }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      expect(waiting).toEqual(own ? [{ runId: null }] : []);
    } finally {
      await t.close();
    }
  }, 300_000);
});
