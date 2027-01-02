// test-budget:allow-standalone-db: Real Runner counterpart to the scripted card turns. Only the sandbox and model are stand-ins.
import { tmpdir } from "node:os";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { activityLog, companyMemberships, heartbeatRunEvents, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { reconsiderQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";

describeEmbeddedPostgres("the next turn after a card", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  const written = { name: "written answer", route: "ask", input: { question: "Who signs?" },
    action: "respond", reply: { answers: [{ questionId: "q1", optionIds: [], otherText: "The editor" }] }, heard: "Who signs?: The editor" };
  const decline = { name: "no", route: "confirm", input: { prompt: "Sign now?" },
    action: "reject", reply: { reason: "Wait for May" }, heard: "Wait for May" };
  const cards = [
    { name: "choice", route: "ask", input: { question: "Who signs?", choices: ["The owner", "Nobody"] },
      action: "respond", reply: { answers: [{ questionId: "q1", optionIds: ["opt_1"] }] }, heard: "Who signs?: The owner" },
    written,
    { name: "yes", route: "confirm", input: { prompt: "Sign now?", wakeOnAccept: true },
      action: "accept", reply: {}, heard: String.raw`\"outcome\":\"accepted\"` },
    decline,
  ];

  async function task() {
    const t = await refusingSandboxTask(fixture);
    const { db, companyId, issueId, agentId } = t;
    await db.insert(companyMemberships).values({ companyId, principalId: agentId, principalType: "agent", membershipRole: "member", status: "active" });
    const url = `/api/issues/${issueId}`;
    function api(actor: express.Request["actor"]) {
      const app = express();
      app.use(express.json(), (req, _res, next) => { req.actor = actor; next(); });
      app.use("/api", headlessQueuesEventsRoutes(db, { heartbeat: t.heartbeat }),
        issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir())), { pluginWorkerManager: t.pluginWorkerManager }),
        agentRoutes(db), errorHandler);
      return request(app);
    }
    const person = api({ type: "board", source: "session", userId: t.owner, companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false });
    const ask = async (card: typeof cards[number], runId?: string) => {
      const agent = api({ type: "agent", source: "agent_key", companyId, agentId, runId });
      const { body } = await agent.post(`${url}/${card.route}`).send(card.input).expect(200);
      return () => person.post(`${url}/interactions/${body.id}/${card.action}`).send(card.reply).expect(200);
    };
    const set = (status: string) => person.patch(url).send({ status,
      ...(status === "blocked" ? { unblockDescriptor: { owner: "board", action: "Check the date." } } : {}) }).expect(200);
    const changes = () => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.updated")));
    async function expectNoStart() {
      resetProcessRunAdmissionForTests();
      // A held answer can leave more than one cancelled queue entry. None may start.
      const runs = await t.drain();
      expect(runs.length).toBeGreaterThan(0);
      for (const run of runs) expect(run).toMatchObject({ status: "cancelled", startedAt: null });
      expect(await t.turns()).toHaveLength(0);
    }
    return { ...t, person, ask, set, changes, expectNoStart };
  }

  for (const card of cards) {
    boxIt.each(["outside", "during", "after"])(
      `${card.name}: answer %s the asking turn reaches the next turn once`, async when => {
        const t = await task();
        try {
          if (when !== "outside") {
            await t.waitForInput();
            await t.say("Check March.");
            const [run] = await t.runs();
            await waitForCondition("the asking turn", async () =>
              (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
                eq(heartbeatRunEvents.runId, run!.id), eq(heartbeatRunEvents.eventType, "turn.started"),
              )).limit(1)).length > 0, 30_000);
          }
          const reply = await t.ask(card, (await t.runs())[0]?.id);
          const changes = await t.changes();
          if (when === "after") { await t.releaseAnswer(); await t.drain(); }
          await reply();
          if (when === "during") {
            // Give the real queue its chance to send the answer into the still running turn.
            await reconsiderQueuedCommentSteering(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
            await t.releaseAnswer();
          }
          const runs = await t.drain();
          expect(await t.steers()).toHaveLength(0);
          expect(runs.map(run => run.status), JSON.stringify(runs.map(run => run.error)))
            .toEqual(when === "outside" ? ["succeeded"] : ["succeeded", "succeeded"]);
          const turns = await t.turns();
          expect(turns).toHaveLength(runs.length);
          expect(turns.at(-1)?.text).toContain(card.heard);
          expect(await t.heard(card.heard)).toBe(1);
          expect(changes.filter(row => row.details?.status === "blocked")).toMatchObject([{
            actorType: "agent", actorId: t.agentId, details: { _previous: { status: "in_progress" } },
          }]);
        } finally { await t.releaseAnswer(); await t.close(); }
      });

    boxIt.each(["blocked", "backlog", "done", "cancelled", "stop"])(`${card.name}: the person's later %s wins`, async action => {
      const t = await task();
      try {
        closeProcessRunAdmission();
        const reply = await t.ask(card);
        await reply();
        const [run] = await t.runs();
        expect(run?.status).toBe("queued");
        if (action === "stop") await t.person.post(`/api/heartbeat-runs/${run!.id}/cancel`).send({}).expect(200);
        else await t.set(action);
        await t.expectNoStart();
      } finally { resetProcessRunAdmissionForTests(); await t.close(); }
    });

    boxIt(`${card.name}: asking on a person's block does not release their earlier written reply`, async () => {
      const t = await task();
      try {
        closeProcessRunAdmission();
        const reply = await t.ask(written);
        await reply();
        expect((await t.runs())[0]?.status).toBe("queued");
        await t.set("blocked");
        const changes = await t.changes();
        await t.ask(card);
        expect(await t.changes()).toEqual(changes);
        await t.expectNoStart();
      } finally { resetProcessRunAdmissionForTests(); await t.close(); }
    });
  }

  boxIt("a no to an accept-only confirmation stays quiet", async () => {
    const t = await task();
    try {
      const reply = await t.ask({ ...decline, input: { ...decline.input, wakeOnAccept: true } });
      await reply();
      expect(await t.drain()).toHaveLength(0);
    } finally { await t.close(); }
  });

  boxIt("a skipped question does not stop an ordinary message from reaching the Runner", async () => {
    const t = await refusingSandboxTask(fixture);
    const { db, companyId, issueId, agentId } = t;
    try {
      await db.update(issues).set({ scope: "chat", conversationAgentId: agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, issueId));
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId, sourceRunId: first!.id,
        kind: "ask_user_questions", title: "Which colour?", status: "pending", continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "q1", prompt: "Which colour?", selectionMode: "single",
          options: [{ id: "blue", label: "Blue" }, { id: "red", label: "Red" }] }] } }).returning();
      const app = express();
      app.use(express.json(), (req, _res, next) => { req.actor = { type: "board", userId: t.owner, source: "session", companyIds: [companyId] } as never; next(); });
      app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "local_trusted" } as never), errorHandler);
      // Let the worker with the test provider take the request, not the route's own heartbeat.
      closeProcessRunAdmission();
      const skipped = await request(app).post(`/api/issues/${issueId}/reject`).send({ interactionId: card!.id });
      resetProcessRunAdmissionForTests();
      expect(skipped.status, JSON.stringify(skipped.body)).toBe(200);
      const closed = await t.drain();
      expect(closed.some(run => run.contextSnapshot?.interactionId === card!.id), "a start for the skip").toBe(true);
      const words = "And the leeks?";
      await t.say(words);
      const runs = await t.drain();
      expect(await t.heard(words), JSON.stringify(runs.map(run => [run.status, run.error]))).toBe(1);
      expect(runs.at(-1)!.status).toBe("succeeded");
    } finally { resetProcessRunAdmissionForTests(); await t.close(); }
  }, 180_000);
});
