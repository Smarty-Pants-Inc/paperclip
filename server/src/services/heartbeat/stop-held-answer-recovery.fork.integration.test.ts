// Fork: an answer that a person's Stop handed back starts nothing by itself, so a lost turn of somebody else must go on as if it weren't there.
// Real PostgreSQL, authenticated HTTP, heartbeat, Runner and recovery passes. The lost turn itself is database rows, as the restart leaves them.
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";

describeEmbeddedPostgres("a colleague's turn is lost while an answer waits for the person who stopped", () => {
  const box = useRestartRecovery();
  const { drain, opens, runs, taskWakes, openBoard, occupySlot, interrupted, retry } = box;

  /** Ann answers a card and stops the start it gets, both through the real routes. */
  async function annStopsHerAnswer(issueId: string) {
    const { db, companyId, agentId, owner: ann } = box.current();
    const card = await issueThreadInteractionService(db).create({ companyId, id: issueId }, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "report", prompt: "Which report?",
        selectionMode: "single", required: true, options: [{ id: "april", label: "April" }, { id: "may", label: "May" }] }] } }, { agentId });
    const wake = async () => (await taskWakes(issueId)).find(one => one.payload?.interactionId === card.id);
    const release = await occupySlot(), browser = await openBoard(ann, true);
    await browser.post(`/api/issues/${issueId}/interactions/${card.id}/respond`).send({ answers: [{ questionId: "report", optionIds: ["april"] }] }).expect(200);
    await waitForCondition("the answer gets a start of its own", async () => (await runs(issueId)).at(-1)?.contextSnapshot?.interactionId === card.id);
    await browser.post(`/api/heartbeat-runs/${(await runs(issueId)).at(-1)!.id}/cancel`).send({}).expect(200);
    await release();
    const stillHeld = async () => expect(await wake()).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { reason: "person_stop_answer" } } });
    await stillHeld();
    /** Her next message takes the answer along. */
    const writes = async () => {
      const free = await occupySlot();
      const sent = await browser.post(`/api/issues/${issueId}/comments`).send({ body: "Go on, please." }).expect(201);
      const hers = async () => (await runs(issueId)).find(run => run.contextSnapshot?.wakeCommentId === sent.body.id);
      await waitForCondition("her message gets a run", async () => Boolean(await hers()));
      expect(await hers()).toMatchObject({ responsibleUserId: ann, contextSnapshot: { stopHeldAnswerIds: [card.id] } });
      await free();
      await drain();
      expect(await hers()).toMatchObject({ status: "succeeded" });
      expect((await wake())?.runId).toBe((await hers())!.id);
    };
    return { stillHeld, writes };
  }
  type Held = Awaited<ReturnType<typeof annStopsHerAnswer>>;

  // Bob's turn has no message of its own here, he gave the task to the agent: the retry of a turn that carried one always begins a new conversation.
  realProcessIt("the server restarts during it: the retry keeps the conversation", async () => {
    const { commenter: bob } = box.current();
    let held!: Held;
    const f = await interrupted({ actor: bob, writer: bob, owned: true, afterTurn: "native_session_interrupted",
      between: async issueId => { held = await annStopsHerAnswer(issueId); } });
    await retry(f.runId, bob);
    await drain();
    expect((await runs(f.issueId)).at(-1)).toMatchObject({ status: "succeeded", responsibleUserId: bob, nativeSessionId: f.prior.nativeSessionId });
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
    await held.stillHeld();
    await held.writes();
  }, 90_000);

  realProcessIt.each(["his message", "his assignment"])("recovery starts the next turn by itself: %s", async began => {
    const { db, companyId, commenter: bob, heartbeat } = box.current();
    let held!: Held;
    const f = await interrupted({ actor: bob, writer: bob, hold: true, owed: began === "his message", afterTurn: "native_session_interrupted",
      between: async issueId => { held = await annStopsHerAnswer(issueId); } });
    // The server's own passes, their waits over. Nobody writes.
    for (let pass = 0; pass < 3; pass++) {
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` }).where(eq(agentWakeupRequests.companyId, companyId));
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await drain();
    }
    const after = (await runs(f.issueId)).filter(run => run.retryOfRunId === f.runId);
    expect(after, "one turn follows the lost one").toMatchObject([{ status: "succeeded", responsibleUserId: bob }]);
    if (began === "his assignment") expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
    await held.stillHeld();
    await held.writes();
  }, 90_000);
});
