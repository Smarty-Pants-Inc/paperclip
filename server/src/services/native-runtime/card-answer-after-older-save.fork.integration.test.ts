// Fork: a conversation goes on from an older save (last-saved-turn.fork.ts), and the person had answered a card since that save. The
// agent asked in a turn it still remembers, so nothing but the hand-over names the answer in a chat. Real queue, worker, PostgreSQL,
// object store, executor and Runner; only the provider and the model are stand-ins.
import { and, eq } from "drizzle-orm";
import { afterAll, expect } from "vitest";
import { issueComments, issues, issueThreadInteractions, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

const FORGOTTEN = "You don't remember", ANSWER = "Use account Bravo-4711";

describeEmbeddedPostgres("the person's answer to a card, after the conversation went back to an older save", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // The next message waits for the refused save before it starts. Here two repeats are enough.
  const { delaysMs } = warmRetirementSaveWait;
  warmRetirementSaveWait.delaysMs = [100, 100];
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; });

  /** Turn 1 is saved. `second` makes turn 2, which is answered and never saved. Then its sandbox is gone. */
  async function twoTurns(chat: boolean, second?: (task: Awaited<ReturnType<typeof refusingSandboxTask>>, answer: () => Promise<string>, wake: (card: string) => Promise<unknown>) => Promise<unknown>) {
    const t = await refusingSandboxTask(fixture);
    try {
      if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
      const succeeds = async () => {
        const last = (await t.drain()).at(-1)!;
        expect(last.status, last.error ?? "a turn").toBe("succeeded");
        return last;
      };
      await t.say("Check March.");
      const first = await succeeds();
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current"))))
        .map(row => row.runId), { timeout: 15_000 }).toEqual([first.id]);
      const [box] = [...t.boxes.keys()];
      let refused = 0;
      // Only from turn 2 on: before it, a task can save turn 1 once more.
      t.provider.refuse = async ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out" && to.includes("/failover-backups/")
        && (await t.model()).filter(event => event.event === "turn").length > 1 && ++refused > 0;
      /** The card of turn 1 gets the person's answer now. */
      const answer = async () => (await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", status: "answered",
        createdByAgentId: t.agentId, sourceRunId: first.id, title: "Which account?", continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "q1", prompt: "Which account?", selectionMode: "single", options: [{ id: "a", label: "Alpha" }, { id: "b", label: "Bravo-4711" }] }] },
        result: { version: 1, answers: [{ questionId: "q1", optionIds: ["b"] }], summaryMarkdown: ANSWER },
        createdAt: first.createdAt, resolvedByUserId: t.owner, resolvedAt: new Date() }).returning({ id: issueThreadInteractions.id }))[0]!.id;
      /** The turn that the answer starts. */
      const wake = async (card: string) => {
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
          payload: { issueId: t.issueId, interactionId: card, mutation: "interaction" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, interactionId: card, interactionKind: "ask_user_questions", interactionStatus: "answered",
            source: "issue.interaction", wakeReason: "issue_commented" } });
      };
      if (second) await second(t, answer, wake); else await t.say("Check April too.");
      const lost = await succeeds();
      expect(lost.id, "a turn of its own").not.toBe(first.id);
      await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      return { t, answer, wake, /** The turn after going back, as the agent reads it. */
        goesBack: async (starts: () => Promise<unknown>) => {
          for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
          t.provider.refuse = () => false;
          await starts();
          await succeeds();
          const model = await t.model(), said = model.at(-1)!;
          expect(model.filter(event => event.event === "start"), "one conversation").toHaveLength(1);
          expect(said).toMatchObject({ event: "turn", before: 1 });
          expect(said.text).toContain(FORGOTTEN);
          return said.text!;
        } };
    } catch (error) { await t.close(); throw error; }
  }

  boxIt.each(["chat", "task"])("is read again when a forgotten turn had brought it, in a %s", async where => {
    const { t, goesBack } = await twoTurns(where === "chat", async (_task, answer, wake) => wake(await answer()));
    try {
      expect((await t.model()).at(-1)!.text, "the forgotten turn had it").toContain("Bravo-4711");
      const text = await goesBack(() => t.say("Please go on."));
      expect(text).toContain("resolved_interaction");
      expect(text).toContain(ANSWER);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("is read when it was given since that turn began and no turn has brought it", async () => {
    const { t, answer, goesBack } = await twoTurns(true);
    try {
      await answer();
      expect(await goesBack(() => t.say("Please go on."))).toContain(ANSWER);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("is no history when this very turn brings it", async () => {
    const { t, answer, wake, goesBack } = await twoTurns(true);
    try {
      const text = await goesBack(async () => wake(await answer()));
      expect(text, "the turn's own text has it").toContain("Bravo-4711");
      expect(text).not.toContain("resolved_interaction");
    } finally { await t.close(); }
  }, 240_000);

  boxIt("is no history when it came after the message that is answered now", async () => {
    const { t, answer, goesBack } = await twoTurns(true);
    try {
      const text = await goesBack(() => t.say("Please go on.", {}, async (...wake) => {
        const [asked] = await t.db.select({ createdAt: issueComments.createdAt }).from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, "Please go on.")));
        while (Date.now() <= asked!.createdAt.getTime() + 1) await new Promise(resolve => setImmediate(resolve));
        await answer();
        while (Date.now() <= asked!.createdAt.getTime() + 10) await new Promise(resolve => setImmediate(resolve));
        return t.heartbeat.wakeup(...wake);
      }));
      expect(text).toContain("Check April too.");
      expect(text).not.toContain("Bravo-4711");
    } finally { await t.close(); }
  }, 240_000);
});
