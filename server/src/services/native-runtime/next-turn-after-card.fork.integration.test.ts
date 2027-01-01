// test-budget:allow-standalone-db: Real Runner counterpart to the scripted card turns. Only the sandbox and model are stand-ins.
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";

describeEmbeddedPostgres("the next turn after a card", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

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
