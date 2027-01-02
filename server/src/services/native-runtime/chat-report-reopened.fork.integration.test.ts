// Fork: a chat's agent reports on a finished task. While it answers, the task is opened again. The finished answer still belongs
// in the chat. Real queue, worker, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
// Each moment is held open by the test: nothing here depends on which of two passes of the server comes first.
import { randomUUID } from "node:crypto";
import { and, asc, eq, isNotNull, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { authUsers, chatCompletionDeliveries, chatTaskHandoffs, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { ChatCompletionSupersededError, chatCompletionDeliveryService, existingChatCompletionReply } from "../chat-completion-delivery.js";
import { issueService } from "../issues.js";
import { FIRST_TURN_QUEUED_INPUT_KEY } from "./first-turn-queued-input.js";
import { nativeResponsePresentationWork } from "./native-response-presentation-work.js";

const HELD = 340_001;

describeEmbeddedPostgres("a chat's answer about a task that is opened again meanwhile", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
  });
  afterEach(async () => {
    await t?.db.execute(sql.raw("drop trigger if exists holds_turn on heartbeat_run_events")).catch(() => undefined);
    await t?.close();
  });

  const reports = () => chatCompletionDeliveryService(t.db, { wakeup: t.heartbeat.wakeup as never });
  const deliveries = (taskId: string) => t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, taskId))
    .orderBy(asc(chatCompletionDeliveries.statusVersion));
  async function handedOver() {
    const taskId = randomUUID();
    await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Count the ledgers", status: "in_progress", priority: "medium",
      identifier: `L-${taskId.slice(0, 6)}`, responsibleUserId: t.owner, createdByAgentId: t.agentId });
    await t.db.insert(chatTaskHandoffs).values({ companyId: t.companyId, taskId, conversationId: t.issueId, agentId: t.agentId, sessionGeneration: 0 });
    return taskId;
  }
  /** The server does `work` while the answering turn stands still at its first event of this type. */
  async function during(eventType: string, start: () => Promise<unknown>, work: () => Promise<unknown>) {
    await t.db.execute(sql.raw(`create or replace function holds_turn() returns trigger language plpgsql as $$ begin
      if new.event_type = '${eventType}' then perform pg_advisory_xact_lock(${HELD}); end if; return new; end $$;
      create or replace trigger holds_turn before insert on heartbeat_run_events for each row execute function holds_turn()`));
    let free!: () => void;
    const freed = new Promise<void>(resolve => { free = resolve; });
    let ready!: () => void;
    const locked = new Promise<void>(resolve => { ready = resolve; });
    const holder = t.db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${HELD})`); ready(); await freed; });
    await locked;
    try {
      await start();
      await expect.poll(async () => Number(((await t.db.execute(sql`select count(*) n from pg_locks where locktype = 'advisory'
        and objid = ${HELD} and not granted`)) as unknown as { n: string }[])[0]!.n), { timeout: 60_000 }).toBeGreaterThan(0);
      await work();
    } finally { free(); await holder; }
    await t.db.execute(sql.raw("drop trigger if exists holds_turn on heartbeat_run_events"));
  }

  /** The chat's first turn, and one finished task per name, each with its report due. */
  async function reported(count = 1) {
    await t.say("Please have the ledgers counted.", { conversationSessionGeneration: 0 });
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    const tasks: string[] = [];
    for (let i = 0; i < count; i++) {
      tasks.push(await handedOver());
      await issueService(t.db).update(tasks[i]!, { status: "done" });
    }
    return tasks;
  }
  const due = async (taskId: string) => (await deliveries(taskId)).at(-1)!;
  const chat = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const reopen = (taskId: string, status = "todo") => issueService(t.db).update(taskId, { status });
  /** All that the server wrote in the chat after this run began, oldest first. */
  const written = async (run: { createdAt: Date }) => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id))).filter(c => c.createdAt >= run.createdAt && !c.authorUserId);
  async function ended() {
    const runs = await t.drain(), run = runs[1]!;
    expect(run).toMatchObject({ status: "succeeded", contextSnapshot: { wakeReason: "chat_task_completed" } });
    // The server's repair pass finds nothing left to say, and says nothing twice.
    const work = nativeResponsePresentationWork(t.db);
    for (const entry of await work.load({ companyId: t.companyId, issueId: t.issueId, runId: run.id })) await work.check(entry);
    return { runs, run, lines: await written(run) };
  }
  /** The stand-in ends with a report only. A model's last words are what the repair pass posts. */
  async function lastWords(run: typeof heartbeatRuns.$inferSelect, text: string) {
    const [result] = await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, run.id));
    await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: run.id, agentId: t.agentId, seq: 100_000, eventType: "item.completed",
      payload: { prpEvent: { runId: run.id, normalizedSessionId: run.nativeSessionId, turnId: result!.turnId, sourceEventId: "last-words",
        payload: { kind: "agentMessage", channel: "final", providerPhase: "final", text } } } });
  }
  /** The run's answer was written that long ago. */
  const writtenHoursAgo = async (run: { id: string }, hours: number) => {
    const at = new Date(Date.now() - hours * 3_600_000);
    await t.db.update(nativeRunResults).set({ createdAt: at }).where(eq(nativeRunResults.runId, run.id));
    await t.db.update(heartbeatRuns).set({ finishedAt: at }).where(and(eq(heartbeatRuns.id, run.id), isNotNull(heartbeatRuns.finishedAt)));
  };
  const line = (names: string) => ({ authorType: "system", authorAgentId: null, createdByRunId: null, body: `${names} been opened again since.`,
    presentation: { kind: "system_notice" } });
  const name = async (taskId: string) => {
    const [task] = await t.db.select().from(issues).where(eq(issues.id, taskId));
    return `[${task!.identifier}](/issues/${task!.identifier})`;
  };

  boxIt.each(["opened again", "left done", "cancelled"] as const)("the task is %s while the agent answers", async shape => {
    const [taskId] = await reported();
    const report = await due(taskId!);
    await during("turn.started", () => reports().deliver(report.id), async () => {
      if (shape !== "left done") await reopen(taskId!, shape === "cancelled" ? "cancelled" : "todo");
    });
    const { run, lines } = await ended();
    expect(lines).toMatchObject([{ authorAgentId: t.agentId, createdByRunId: run.id, body: "Checked." },
      ...shape === "opened again" ? [line(`${await name(taskId!)} has`)] : []]);
    expect(run.resultJson?.presentationDecision).toMatchObject({ commentAction: "create", commentId: lines[0]!.id });
    expect(await deliveries(taskId!)).toMatchObject([{ id: report.id, status: shape === "left done" ? "delivered" : "superseded",
      responseCommentId: lines[0]!.id }]);
    expect(await chat()).toMatchObject({ status: "in_review", conversationState: "waiting" });
    if (shape !== "opened again") return;
    // Finished again, it is news again: one more answer, without the line.
    await reopen(taskId!, "done");
    await reports().deliver((await due(taskId!)).id);
    const next = (await t.drain())[2]!;
    expect(next).toMatchObject({ status: "succeeded", contextSnapshot: { wakeReason: "chat_task_completed" } });
    expect(await written(next)).toMatchObject([{ createdByRunId: next.id, body: "Checked." }]);
    expect(await t.runs()).toHaveLength(3);
  }, 240_000);

  boxIt("one of two reported tasks is opened again", async () => {
    const [stays, reopened] = await reported(2);
    await during("turn.started", async () => reports().deliver((await due(stays!)).id), () => reopen(reopened!));
    const { lines } = await ended();
    expect(lines).toMatchObject([{ body: "Checked." }, line(`${await name(reopened!)} has`)]);
    expect(await deliveries(stays!)).toMatchObject([{ status: "delivered", responseCommentId: lines[0]!.id }]);
    expect(await deliveries(reopened!)).toMatchObject([{ status: "superseded", responseCommentId: lines[0]!.id }]);
    // Done again, it reports anew, and alone.
    await reopen(reopened!, "done");
    await reports().deliver((await due(reopened!)).id);
    const next = (await t.drain())[2]!, again = await written(next);
    expect(next).toMatchObject({ status: "succeeded", contextSnapshot: { chatCompletionDeliveryIds: [(await due(reopened!)).id] } });
    expect(again).toMatchObject([{ createdByRunId: next.id, body: "Checked." }]);
    expect(await deliveries(reopened!)).toMatchObject([{ status: "superseded" }, { status: "delivered", responseCommentId: again[0]!.id }]);
    expect(await deliveries(stays!)).toHaveLength(1);
  }, 240_000);

  boxIt.each(["one of two", "the only"] as const)("%s reported task is deleted while the agent answers", async which => {
    const [stays, deleted] = which === "the only" ? [null, ...await reported()] : await reported(2);
    await during("turn.started", async () => reports().deliver((await due(stays ?? deleted!)).id), () => issueService(t.db).remove(deleted!));
    const { run, lines } = await ended();
    expect(lines).toMatchObject([{ authorAgentId: t.agentId, createdByRunId: run.id, body: "Checked." }]);
    expect(await deliveries(deleted!)).toEqual([]);
    if (stays) expect(await deliveries(stays)).toMatchObject([{ status: "delivered", responseCommentId: lines[0]!.id }]);
  }, 240_000);

  boxIt("the line names only what the chat's person may see", async () => {
    const [open, hidden] = await reported(2), other = randomUUID();
    await t.db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.update(issues).set({ visibility: "private", responsibleUserId: other, createdByUserId: other }).where(eq(issues.id, hidden!));
    await during("turn.started", async () => reports().deliver((await due(open!)).id), async () => { await reopen(open!); await reopen(hidden!); });
    const { lines } = await ended();
    expect(lines).toMatchObject([{ body: "Checked." }, line(`${await name(open!)} has`)]);
    // Only the hidden one: the answer, and no line.
    await reopen(hidden!, "done");
    await during("turn.started", async () => reports().deliver((await due(hidden!)).id), () => reopen(hidden!));
    const next = (await t.drain())[2]!;
    expect(next.status).toBe("succeeded");
    expect(await written(next)).toMatchObject([{ createdByRunId: next.id, body: "Checked." }]);
    expect((await deliveries(hidden!)).at(-1)).toMatchObject({ status: "superseded", responseCommentId: (await written(next))[0]!.id });
  }, 240_000);

  boxIt("a conversation that began anew meanwhile gets nothing from before", async () => {
    const [taskId] = await reported();
    await during("turn.started", async () => reports().deliver((await due(taskId!)).id), async () => {
      await reopen(taskId!);
      await t.db.update(issues).set({ conversationSessionGeneration: 1 }).where(eq(issues.id, t.issueId));
    });
    const { run, lines } = await ended();
    expect(lines).toEqual([]);
    expect(await deliveries(taskId!)).toMatchObject([{ status: "superseded", responseCommentId: null }]);
    // The run keeps why.
    const events = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "lifecycle")));
    expect(events.filter(e => e.message === "The run's answer was not posted")).toMatchObject([{ level: "warn",
      payload: { reason: "Conversation session changed; this reply belongs to an earlier session" } }]);
  }, 240_000);

  // The run stands there with nothing left to say: its words are in the thread already, or it has no last words. It isn't refused an answer.
  boxIt.each(["the answer is in the thread already", "there is no answer"] as const)("the server's repair pass comes 25 hours later, and %s", async shape => {
    const [taskId] = await reported();
    await t.db.execute(sql.raw(`create or replace function no_reply() returns trigger language plpgsql as $$ begin
      raise exception 'the comment was not saved'; end $$;
      create trigger no_reply before insert on issue_comments for each row when (new.issue_id = '${t.issueId}' and new.author_agent_id is not null) execute function no_reply()`));
    await during("turn.started", async () => reports().deliver((await due(taskId!)).id), () => reopen(taskId!));
    const run = (await t.drain())[1]!, words = "The ledgers are counted: 12.";
    await t.db.execute(sql.raw("drop trigger no_reply on issue_comments"));
    if (shape !== "there is no answer") {
      await lastWords(run, words);
      await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, createdByRunId: run.id, body: words });
    }
    await writtenHoursAgo(run, 25);
    const work = nativeResponsePresentationWork(t.db);
    for (const entry of await work.load({ companyId: t.companyId, issueId: t.issueId, runId: run.id })) await work.check(entry);
    const [after] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(after!.resultJson?.responsePublication ?? null, "no answer was refused").not.toMatchObject({ state: "failed" });
    expect((await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id)))
      .filter(e => (e.payload as { reason?: string } | null)?.reason === "reopened_report_answer_too_old")).toEqual([]);
    if (shape !== "there is no answer") expect(after!.resultJson?.presentationDecision).toMatchObject({ commentAction: "reuse" });
    expect((await written(run)).filter(c => c.authorAgentId)).toHaveLength(shape === "there is no answer" ? 0 : 1);
  }, 240_000);

  boxIt("an answer in words that the run has already written gets the line too, once", async () => {
    const [taskId] = await reported();
    await during("turn.started", async () => reports().deliver((await due(taskId!)).id), () => reopen(taskId!));
    const run = (await t.drain())[1]!, [answer, notice] = await written(run);
    // As it was before the answer was taken for the report: only the run's own words stand there.
    await t.db.delete(issueComments).where(eq(issueComments.id, notice!.id));
    await t.db.update(chatCompletionDeliveries).set({ responseCommentId: null }).where(eq(chatCompletionDeliveries.taskId, taskId!));
    const say = () => issueService(t.db).addComment(t.issueId, answer!.body, { agentId: t.agentId, runId: run.id }, { completionReply: true });
    expect((await say()).id).toBe(answer!.id);
    expect((await say()).id).toBe(answer!.id);
    expect(await written(run)).toMatchObject([{ id: answer!.id }, line(`${await name(taskId!)} has`)]);
  }, 240_000);

  // The question before each reply reads only a few keys of the run. Each of these answers needs one that is easily left out.
  boxIt("the finished answer isn't refused after its task is opened again, and an old report still is", async () => {
    const [taskId] = await reported();
    await during("turn.started", async () => reports().deliver((await due(taskId!)).id), () => reopen(taskId!));
    const { run } = await ended(), asked = () => existingChatCompletionReply(t.db, run.id, t.issueId);
    const context = (value: Record<string, unknown>) => t.db.update(heartbeatRuns).set({ contextSnapshot: value }).where(eq(heartbeatRuns.id, run.id));
    // As it was before the answer was taken for the report.
    await t.db.update(chatCompletionDeliveries).set({ responseCommentId: null }).where(eq(chatCompletionDeliveries.taskId, taskId!));
    expect(await asked()).toBeNull();
    const { chatCompletionUpdates: told, ...before } = run.contextSnapshot!;
    expect(told).toHaveLength(1);
    await context(before);
    await expect(asked(), "a report that its turn never got").rejects.toBeInstanceOf(ChatCompletionSupersededError);
    // The only task is deleted: the answer stands, unless a person's message joined the turn and gets one of its own.
    await context(run.contextSnapshot!);
    await issueService(t.db).remove(taskId!);
    expect(await asked()).toBeNull();
    await context({ ...run.contextSnapshot, [FIRST_TURN_QUEUED_INPUT_KEY]: { runId: run.id, commentIds: [randomUUID()] } });
    await expect(asked(), "a message that joined the turn").rejects.toBeInstanceOf(ChatCompletionSupersededError);
  }, 240_000);

  boxIt("a task that is opened again just as its report joins the turn gets its line", async () => {
    const [taskId] = await reported(), report = await due(taskId!);
    await during("turn.started", () => reports().deliver(report.id), async () => {
      await reopen(taskId!);
      // The turn's start read the finished task before this, and wrote 'queued' after it.
      await t.db.update(chatCompletionDeliveries).set({ status: "queued" }).where(eq(chatCompletionDeliveries.id, report.id));
    });
    const { lines } = await ended();
    expect(lines).toMatchObject([{ authorAgentId: t.agentId, body: "Checked." }, line(`${await name(taskId!)} has`)]);
    expect(await deliveries(taskId!)).toMatchObject([{ id: report.id, status: "superseded", responseCommentId: lines[0]!.id }]);
  }, 240_000);

  boxIt.each(["a moment", "23 hours", "25 hours", "25 hours and the task's deletion"] as const)("the server's repair pass finds an answer that the end of the run couldn't post, %s later", async later => {
    const [taskId] = await reported();
    await t.db.execute(sql.raw(`create or replace function no_reply() returns trigger language plpgsql as $$ begin
      raise exception 'the comment was not saved'; end $$;
      create trigger no_reply before insert on issue_comments for each row when (new.issue_id = '${t.issueId}' and new.author_agent_id is not null) execute function no_reply()`));
    await during("turn.started", async () => reports().deliver((await due(taskId!)).id), () => reopen(taskId!));
    const run = (await t.drain())[1]!;
    expect(await written(run)).toEqual([]);
    await t.db.execute(sql.raw("drop trigger no_reply on issue_comments"));
    await lastWords(run, "The ledgers are counted: 12.");
    if (later !== "a moment") await writtenHoursAgo(run, parseInt(later));
    if (later.endsWith("deletion")) await issueService(t.db).remove(taskId!);
    const work = nativeResponsePresentationWork(t.db), scope = { companyId: t.companyId, issueId: t.issueId, runId: run.id };
    const found = await work.load(scope);
    expect(found).toHaveLength(1);
    await Promise.all([work.check(found[0]!), work.check(found[0]!).catch(() => undefined)]);
    const old = later.startsWith("25 hours");
    expect(await written(run)).toMatchObject(old ? [] : [{ body: "The ledgers are counted: 12.", createdByRunId: run.id }, line(`${await name(taskId!)} has`),
      ...later === "23 hours" ? [{ authorType: "system", body: expect.stringMatching(/^Written on .* UTC and posted late\.$/) }] : []]);
    expect(await work.load(scope)).toEqual([]);
    const events = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id)).orderBy(asc(heartbeatRunEvents.seq));
    const [kept, again, ...more] = events.filter(e => e.message === "The run's answer was not posted");
    // Too old, it isn't said as if it were news. The run keeps the reason, once, and the page's own reading of the run is untouched.
    expect(again?.payload ?? null).toEqual(old ? { reason: "reopened_report_answer_too_old" } : null);
    expect(more).toEqual([]);
    const [after] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    if (old) expect(after!.resultJson?.presentationDecision).toBeUndefined();
    expect(((await deliveries(taskId!))[0]?.responseCommentId ?? null) === null).toBe(old);
    expect(kept, "the run keeps that its answer was not posted").toBeDefined();
    expect(JSON.stringify(kept!.payload), "and no text of it").not.toContain("Checked.");
  }, 240_000);

  // The rescue of the files sets a new end for the run. The answer is as old as it was.
  boxIt("its files are saved only a day after the answer was written: the answer doesn't come then either, and the chat's turn closes", async () => {
    const [taskId] = await reported();
    const last = async () => (await t.runs()).at(-1)!;
    const saving = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await last()).id)))[0];
    await t.closeWith("The ledgers are counted: 12.");
    await during("turn.started", async () => reports().deliver((await due(taskId!)).id), async () => {
      await reopen(taskId!);
      t.provider.refuse = async ({ direction }) => {
        if (direction !== "out" || Number((await saving())?.failureDetail?.workspaceFinalizeAttempt ?? 0) > 0) return false;
        // Only the answer is that old: the run has not ended yet.
        await t.db.update(nativeRunResults).set({ createdAt: new Date(Date.now() - 25 * 3_600_000) }).where(eq(nativeRunResults.runId, (await last()).id));
        return true;
      };
    });
    await t.drain();
    const held = await last();
    expect(held).toMatchObject({ status: "running", nativePhase: "retryable_failure" });
    expect(await written(held)).toEqual([]);
    for (let look = 0; look < 6 && (await last()).status === "running"; look++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, held.id));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
    }
    const work = nativeResponsePresentationWork(t.db);
    for (const entry of await work.load()) await work.check(entry);
    const after = await last();
    expect(after).toMatchObject({ id: held.id, status: "succeeded", resultJson: { responsePublication: { state: "failed", reasonCode: "reopened_report_answer_too_old" } } });
    expect(after.finishedAt!.getTime(), "the rescue has set a new end").toBeGreaterThan(Date.now() - 3_600_000);
    expect(await written(after)).toEqual([]);
    expect(await deliveries(taskId!)).toMatchObject([{ status: "superseded", responseCommentId: null }]);
    expect(await chat()).toMatchObject({ status: "in_review", conversationState: "waiting" });
  }, 240_000);
});
