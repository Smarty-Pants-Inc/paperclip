// A queue receipt and even a turn acceptance do not prove which words reached the model.
// Use real server processes, PostgreSQL and the Runner. The sandbox and model are stand-ins.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, eq, inArray } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, issueQuestionResponseDeliveries, issues } from "@paperclipai/db";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./helpers/refusing-sandbox-provider.fork.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Server = Awaited<ReturnType<Task["otherServer"]>>;

async function stopServer(server: Server) {
  const exited = once(server.child, "exit");
  server.child.disconnect();
  await exited;
}

// The same words can also appear in history and summaries. Count only the person's
// answer on this card in the current request, not every occurrence of that text.
function answersAtModel(input: string, cardId: string) {
  const items: { text?: string }[] = JSON.parse(input);
  return items.flatMap(item => {
    if (!item.text) return [];
    const envelope = JSON.parse(item.text);
    const lines: string[] = envelope.task.prompt.split("\n");
    return lines.filter(line => line.startsWith("{") && line.includes('"humanResponses"')).flatMap(line => {
      const request = JSON.parse(line);
      return (request.humanResponses ?? []).filter((response: { id: string }) => response.id === cardId);
    });
  });
}

describeEmbeddedPostgres("a queued card answer survives a server restart", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let task: Task | undefined;

  afterEach(async () => {
    resetProcessRunAdmissionForTests();
    await task?.close();
    task = undefined;
  });

  boxIt.each(["unrelated successor", "existing answer receipt"] as const)(
    "delivers the words once and does not repeat them on replay: %s", async path => {
      const t = await refusingSandboxTask(fixture);
      task = t;
      const { db, companyId, issueId, agentId, owner } = t;
      const issue = { id: issueId, companyId };
      const words = "Count the poppies by the eastern gate " + randomUUID().slice(0, 8);
      const other = "Put the map on the table.";
      await t.say("Please check the garden.");
      const [first] = await t.drain();
      expect(first!.status, first!.errorCode ?? "first turn").toBe("succeeded");
      await closeIdleWarmNativeSessionsForRestart();
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));

      // Neither the test process nor the first server may take the queued turn.
      closeProcessRunAdmission();
      const writer = await t.otherServer({ sameDisk: true });
      await writer.closeAdmission();
      const cards = issueThreadInteractionService(db);
      const card = await cards.create(issue, {
        kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: first!.id,
        payload: { version: 1, questions: [{ id: "beds", prompt: "Which plants?", selectionMode: "single",
          required: true, allowOther: true, options: [{ id: "peas", label: "Peas" }, { id: "beans", label: "Beans" }] }] },
      }, { agentId, runId: first!.id });
      const key = "question-response:" + card.id;
      const receipt = () => db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, key)));
      const delivery = () => db.select().from(issueQuestionResponseDeliveries)
        .where(eq(issueQuestionResponseDeliveries.interactionId, card.id)).then(rows => rows[0]!);

      if (path === "unrelated successor") await t.say(other, {}, writer.wakeup);
      await cards.answerQuestions(issue, card.id,
        { answers: [{ questionId: "beds", optionIds: [], otherText: words }] }, { userId: owner });
      if (path === "existing answer receipt") {
        // The wake committed before the delivery worker could record its result.
        const context = { issueId, interactionId: card.id, interactionKind: card.kind, interactionStatus: "answered",
          sourceRunId: first!.id, mutation: "interaction" };
        await writer.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: owner, idempotencyKey: key, payload: context,
          contextSnapshot: { ...context, taskId: issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
      }

      const wakeIds = async () => (await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId))))
        .map(row => row.id).sort();
      const queued = (await t.runs()).filter(run => run.status === "queued");
      expect(queued).toHaveLength(1);
      const runId = queued[0]!.id;
      const prior = await receipt();
      await writer.deliverAnswer(card.id);
      await stopServer(writer);
      const saved = await receipt();
      expect(saved).toHaveLength(1);
      if (path === "existing answer receipt") {
        expect(prior).toHaveLength(1);
        expect(saved[0]!.id).toBe(prior[0]!.id);
        expect(await delivery()).toMatchObject({ status: "fallback_queued", deliveryMode: "coalesced", targetRunId: runId });
      } else {
        expect(prior).toHaveLength(0);
        expect(saved[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
        expect(await delivery()).toMatchObject({ status: "fallback_queued", deliveryMode: "wake_fallback" });
      }
      const admitted = await wakeIds();
      expect(await t.heard(words)).toBe(0);

      // Let the original successor finish. Do not cancel it or inject acceptance.
      const reader = await t.otherServer({ sameDisk: true });
      await reader.takesOver();
      await reader.drain();
      const done = await delivery();
      expect(done).toMatchObject({ status: "delivered", targetRunId: runId, targetTurnId: expect.any(String) });
      const events = () => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
        inArray(heartbeatRunEvents.eventType, ["turn.submitted", "turn.accepted"]))).orderBy(heartbeatRunEvents.seq);
      const evidence = await events();
      expect(evidence.map(event => event.eventType)).toEqual(["turn.submitted", "turn.accepted"]);
      expect(evidence[0]!.sourceInstanceId).toBe(evidence[1]!.sourceInstanceId);
      expect(JSON.stringify(evidence[0]!.payload)).toContain(words);
      expect(evidence[1]!.payload?.prpEvent).toMatchObject({ turnId: done.targetTurnId });

      const turns = await t.turns();
      expect(turns.map(turn => turn.before)).toEqual([0, 1]);
      expect(await t.heard(words)).toBe(1);
      expect(answersAtModel(turns[1]!.text!, card.id)).toMatchObject([{
        result: { answers: [{ questionId: "beds", otherText: words }] },
      }]);
      if (path === "unrelated successor") expect(await t.heard(other)).toBe(1);

      await stopServer(reader);
      const replay = await t.otherServer({ sameDisk: true });
      await replay.takesOver();
      await replay.deliverAnswer(card.id, true);
      await replay.drain();
      expect((await t.runs()).map(run => [run.id, run.status])).toEqual([[first!.id, "succeeded"], [runId, "succeeded"]]);
      expect(await t.turns()).toEqual(turns);
      expect((await t.model()).filter(event => event.event === "steer" && event.text?.includes(words))).toHaveLength(0);
      expect(await wakeIds()).toEqual(admitted);
      expect(await delivery()).toEqual(done);
      expect(await events()).toEqual(evidence);
      expect((await receipt()).map(row => row.id)).toEqual([saved[0]!.id]);
    }, 180_000);
});
