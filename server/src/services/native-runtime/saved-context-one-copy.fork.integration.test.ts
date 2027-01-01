import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRuns, issueComments } from "@paperclipai/db";
import { longTaskConversation } from "../../__tests__/helpers/long-task-conversation.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { requestTaskRetry } from "../task-retry.js";

// Fork suite. A run's saved context holds the task's continuation once. The wake it hands the agent carries the same
// continuation, and that copy is not saved again. Real heartbeat, Runner and database; the provider is a proxy around the
// fake app server that writes down every turn, so each case also shows what the conversation was told.
describeEmbeddedPostgres("a run saves its task's continuation once (fork)", () => {
  const fixture = nativeRestartFixture();
  type Task = Awaited<ReturnType<typeof longTaskConversation>>;
  const context = heartbeatRuns.contextSnapshot;

  /** What the run's row holds of the continuation: its own copy, and the wake's. */
  async function saved(t: Task, runId: string) {
    const [row] = await t.db.select({
      messages: sql<number>`coalesce(jsonb_array_length(${context}->'executionContinuation'->'messages'), 0)`,
      revisions: sql<boolean>`coalesce(jsonb_typeof(${context}->'executionContinuation'->'storedRevisions'->'messages') = 'object', false)`,
      wake: sql<boolean>`coalesce(jsonb_typeof(${context}->'paperclipWake'->'comments') = 'array', false)`,
      wakeCopy: sql<boolean>`coalesce(jsonb_exists(${context}->'paperclipWake', 'executionContinuation'), false)`,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return row!;
  }
  /** The row as a server that saves both copies leaves it. */
  const asOlderServer = (t: Task, runId: string) => t.db.update(heartbeatRuns).set({
    contextSnapshot: sql`jsonb_set(${context}, '{paperclipWake,executionContinuation}', ${context}->'executionContinuation')` }).where(eq(heartbeatRuns.id, runId));

  realProcessIt("keeps one copy of the history in the row, and the short turn still carries only what is new", async () => {
    const t = await longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2 });
    const first = await t.send("Please check April."), second = await t.send("And May.");
    expect(first.turn.text).toContain("Please check April.");
    expect(first.turn.text).toContain("The blue ledger");
    expect(second.turn.thread, "one kept conversation").toBe(first.turn.thread);
    expect(second.turn.messages.map(message => message.id)).toContain(second.comment.id);
    const history = (await t.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, t.issueId))).length;
    for (const { run } of [first, second]) {
      const row = await saved(t, run.id);
      expect(row, "the run's own copy, whole, and its wake").toMatchObject({ revisions: true, wake: true });
      expect(row.messages).toBeGreaterThan(60);
      expect(row.messages).toBeLessThanOrEqual(history);
      expect(row.wakeCopy, "the wake's copy in the row").toBe(false);
    }
  }, 300_000);

  // Two servers can serve together during an install: a run saved with both copies is continued, and so is one saved with one.
  realProcessIt.each(["both copies", "one copy"] as const)("continues the same conversation from a row saved with %s", async form => {
    const t = await longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2 });
    const first = await t.send("Please check April.");
    if (form === "both copies") await asOlderServer(t, first.run.id);
    expect((await saved(t, first.run.id)).wakeCopy).toBe(form === "both copies");
    t.changeController();
    const edited = t.old[4]!, body = "Entry 4, corrected: the total is 42.";
    await t.db.update(issueComments).set({ body, updatedAt: new Date() }).where(eq(issueComments.id, edited));
    const second = await t.send("And May.");
    expect(second.turn.thread).toBe(first.turn.thread);
    const told = second.turn.compact ? second.turn.messages.filter(message => message.id === edited || message.id === second.comment.id)
      .map(message => message.body) : [body, "And May."].filter(text => second.turn.text.includes(text));
    expect(told, "each new text once").toEqual([body, "And May."]);
    const third = await t.send("And June.");
    expect(third.turn.thread).toBe(first.turn.thread);
    expect(third.turn.messages.filter(message => message.id === second.comment.id || message.id === edited)).toEqual([]);
  }, 300_000);

  realProcessIt("tells a retry on another server what the cut turn was to tell", async () => {
    const t = await longTaskConversation(fixture, { history: 60, bytes: 900, runs: 3, actionsPerRun: 2 });
    await t.send("Please check April.");
    await t.failTurns(true);
    const cut = await t.say(`Rules for May: ${randomUUID()}`);
    await t.continueTask();
    await t.drain();
    await t.failTurns(false);
    const failed = (await t.runs()).at(-1)!, before = (await t.turns()).length;
    expect(failed.status).toBe("failed");
    expect((await saved(t, failed.id)).wakeCopy).toBe(false);
    // One machine can't lose a remote controller: only the failure's class is set.
    await t.db.update(heartbeatRuns).set({ errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable" })
      .where(eq(heartbeatRuns.id, failed.id));
    const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.person, actorSource: "session",
      initiatedBy: "restart_recovery", observedRunId: failed.id, idempotencyKey: `native-restart:${failed.id}` });
    expect(retry.accepted).toBe(true);
    t.changeController();
    await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    await t.drain();
    const after = (await t.turns()).slice(before);
    expect(after).toHaveLength(1);
    expect(after[0]!.text).toContain(cut.body);
  }, 300_000);
});
