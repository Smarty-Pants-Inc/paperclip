// Fork: an agent has two questions open when its turn is cut off. The person answers one of them. Real routes, queue, PostgreSQL, executor and
// Runner; the sandbox provider is a stand-in at its plug-in RPC edge, and the model behind the Runner ends one turn as cancelled by itself.
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../services/environment-cleanup-work.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { registerWorkspaceRecoveryWork } from "../services/workspace-recovery-work.js";
import { advanceStoredTime } from "./helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "./helpers/server-background-work.fork.js";

describeEmbeddedPostgres("one of two open questions is answered after a cut-off turn", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  const person = () => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: t.owner }; next(); });
    app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1], { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app);
  };
  const ask = async (prompt: string, label: string) => (await person().post(`/api/issues/${t.issueId}/interactions`).send({ kind: "ask_user_questions", title: prompt,
    continuationPolicy: "wake_assignee", payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{ id: "meal", prompt, required: true,
      answerMode: "single_select", options: [{ id: "a", label }, { id: "b", label: "Nothing" }] }] } } }).expect(201)).body.id as string;
  const answer = async (card: string) => {
    await person().post(`/api/issues/${t.issueId}/interactions/${card}/respond`).send({ answers: [{ questionId: "meal", optionIds: ["a"] }] }).expect(200);
  };
  /** Until no run is on its way any more. */
  const settled = async () => { for (let i = 0; i < 2; i++) await t.drain(); };
  /** The runs after the one that was cut off: the card each of them is for, and how it ended. */
  const after = async () => (await t.runs()).slice(2).map(run => [run.contextSnapshot?.interactionId, run.status]);

  boxIt.each([["a task", false, "before"], ["a task", false, "after"], ["a chat with the agent", true, "before"], ["a chat with the agent", true, "after"]] as const)(
    "%s (chat: %s): each answer starts its own turn, %s recovery's first pass", async (_name, chat, when) => {
      if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
      expect((await t.wake()).map(run => run.status)).toEqual(["succeeded"]);
      await t.cutNextTurn("cancelled");
      await t.say("Check April too.");
      const lunch = await ask("Which lunch?", "Tomato soup"), dinner = await ask("Which dinner?", "Plum stew");
      expect((await t.drain()).map(run => run.status)).toEqual(["succeeded", "cancelled"]);
      expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status).toBe("blocked");
      if (when === "after") await settleUnrecoverableExecutions(t.db);

      await answer(lunch);
      await settled();
      expect(await after()).toEqual([[lunch, "succeeded"]]);
      expect([await t.heard("Tomato soup"), await t.heard("Plum stew")]).toEqual([1, 0]);
      await answer(dinner);
      await settled();
      expect(await after()).toEqual([[lunch, "succeeded"], [dinner, "succeeded"]]);
      expect([await t.heard("Tomato soup"), await t.heard("Plum stew")]).toEqual([1, 1]);
    }, 240_000);

  // Right after the break the answer can't start by itself. Recovery hands it on once the files are saved.
  boxIt.each([["the files of the turn can't be saved yet", false], ["the old box can't be stopped yet", true]] as const)(
    "%s: the first answer waits for that alone, then each answer gets its own turn", async (_name, boxStays) => {
      const isBlocked = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status === "blocked";
      const ended = async (card: string) => (await after()).some(([id, status]) => id === card && !["queued", "running"].includes(String(status)));
      t.provider.reopenRecordedFolder = true;
      await t.wake();
      await t.cutNextTurn("cancelled");
      let refused = 0;
      const refuses = (what: "a file" | "a stop") => { if (what === (boxStays ? "a stop" : "a file")) refused++; return true; };
      t.provider.refuse = ({ direction }) => direction === "out" && refuses("a file");
      if (boxStays) t.provider.stop = async () => { refuses("a stop"); throw new Error("The box can't be stopped yet."); };
      await t.say("Check April too.");
      const lunch = await ask("Which lunch?", "Tomato soup"), dinner = await ask("Which dinner?", "Plum stew");
      await t.drain();
      await serverWorksUntil(t, isBlocked, 100_000);
      expect(await isBlocked()).toBe(true);

      // The server tries again by itself, up to five minutes later. That time passes at once here.
      const fiveMinutesPass = () => advanceStoredTime(t.db, 5 * 60_000 + 1_000);
      refused = 0;
      await answer(lunch);
      await fiveMinutesPass();
      await serverWorksUntil(t, async () => refused > 0, 30_000);
      expect([refused > 0, await after()]).toEqual([true, []]);
      t.provider.refuse = () => false;
      t.provider.stop = undefined;
      await fiveMinutesPass();
      await serverWorksUntil(t, () => ended(lunch), 60_000);
      expect(await after()).toEqual([[lunch, "succeeded"]]);
      expect([await t.heard("Tomato soup"), await t.heard("Plum stew")]).toEqual([1, 0]);
      await answer(dinner);
      await settled();
      expect(await after()).toEqual([[lunch, "succeeded"], [dinner, "succeeded"]]);
      expect([await t.heard("Tomato soup"), await t.heard("Plum stew")]).toEqual([1, 1]);
    }, 280_000);

  /** The server's own background work, as index.ts registers it: it puts the box away and saves its files. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined }), run = () => true, { heartbeat } = t;
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run),
      heartbeat.registerRunDispatchWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run), heartbeat.registerNativeEnvironmentSettlementWork(work, run),
      heartbeat.registerNativeResultCommitWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    return work;
  }

  boxIt("the answer waits behind a running turn, and the person sends it now: the turn stops, and the answer's own turn follows", async () => {
    await t.wake();
    await t.answersStop();
    await t.endlessNextTurn();
    await t.say("Check April too.");
    const lunch = await ask("Which lunch?", "Tomato soup");
    await ask("Which dinner?", "Plum stew");
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
    await answer(lunch);
    const queue = (await person().get(`/api/issues/${t.issueId}/queued-comments`).expect(200)).body;
    expect(queue).toMatchObject({ state: "deferred", entries: [{ source: { interactionId: lunch } }] });
    await person().post(`/api/issues/${t.issueId}/queued-comments/interrupt`).send({ queueId: queue.queueId, revision: queue.revision, targetRunId: queue.targetRunId }).expect(200);
    const server = await startServer();
    try { await expect.poll(() => t.heard("Tomato soup"), { timeout: 90_000 }).toBe(1); } finally { await server.stop(); }
    await t.drain();
    expect(await after()).toEqual([[lunch, "succeeded"]]);
  }, 240_000);
});
