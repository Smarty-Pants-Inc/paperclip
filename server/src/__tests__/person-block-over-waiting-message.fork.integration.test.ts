// Fork. A person writes to a task, and the run for it has to wait. Then a person blocks the task, or moves it to the backlog. The
// newer word wins: that run does not start, the task stays as they left it, and the message goes out once as soon as the task is open
// again. A message or a Retry that is newer starts, as ever. Driven through the real server's routes, with the real Runner and a
// scripted Pi. The database is only read, except where a case says why it holds or writes a row.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it as test } from "vitest";
import { waitForCondition } from "./helpers/native-restart.js";
import { startSandboxServer, STEP_MS, type SandboxServer, type Sender } from "./helpers/sandbox-server.fork.js";
import { inParts } from "./helpers/test-parts.fork.js";

const CASE_MS = 300_000;
const BLOCK = { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the bridge inspector's report." } };
/** The two ways to set a task aside. */
const ASIDE = { Blocked: BLOCK, "the backlog": { status: "backlog" } } as const;
type Aside = typeof ASIDE[keyof typeof ASIDE];
const FIRST = "Inspect the first span.", SECOND = "Inspect the second span.", THIRD = "Inspect the third span.", FOURTH = "Inspect the fourth span.";

// In three parts: the files with ".part-2" and ".part-3" in their names play the other two thirds of these cases.
const it = inParts(test, 3);

describe("a person's block wins over their older message (fork)", () => {
  let server: SandboxServer;
  beforeAll(async () => { server = await startSandboxServer(); }, 400_000);
  afterAll(async () => { await server?.stop(); }, 120_000);
  // What a case left unfinished must not reach the next one.
  afterEach(async () => {
    if (await server.quiet()) return;
    await server.stop();
    server = await startSandboxServer();
  }, 400_000);

  type Company = Awaited<ReturnType<SandboxServer["company"]>>;
  type Run = Awaited<ReturnType<SandboxServer["runsOf"]>>[number];
  const until = <T>(what: string, read: () => Promise<T | undefined | null | false>) => {
    let found: T | undefined | null | false;
    return waitForCondition(what, async () => Boolean(found = await read()), STEP_MS).then(() => found as T);
  };
  const ended = (run: Run) => !["queued", "running", "scheduled_retry"].includes(run.status);

  /** One task of the company's agent, or its chat with Avery, as people use it. */
  async function open(c: Company, title = "Inspect the bridge", chat = false, agentId = c.agentId) {
    const { api, avery, runsOf } = server;
    const id = chat ? (await api("POST", `/companies/${c.companyId}/chats/${agentId}`, {})).id
      : (await api("POST", `/companies/${c.companyId}/issues`, { title, status: "done", priority: "medium", assigneeAgentId: agentId, workspaceSelection: { kind: "task_directory" } })).id;
    const runs = () => runsOf(id);
    const carries = (run: Run, message: string) => JSON.stringify([run.contextSnapshot?.wakeCommentId, run.contextSnapshot?.wakeCommentIds]).includes(message);
    const queue = async () => {
      const view = await api<{ queueId?: string; revision?: string; entries?: Array<{ comment?: { id: string }; commentId?: string; id?: string }> }>("GET", `/issues/${id}/queued-comments`);
      return { ...view, messages: view.entries?.map(entry => entry.comment?.id ?? entry.commentId ?? entry.id) ?? [] };
    };
    const one = (runId: string) => async () => (await runs()).find(run => run.id === runId)!;
    return { id, runs, carries,
      read: () => api<{ status: string; unblockDescriptor: unknown }>("GET", "/issues/" + id),
      change: (change: Record<string, unknown>, by: Sender = avery) => api("PATCH", "/issues/" + id, change, by),
      say: async (body: string, by: Sender = avery) => (await api("POST", `/issues/${id}/comments`, { body, ...(chat ? { clientRequestId: randomUUID() } : {}) }, by)).id,
      /** The latest run that carries this message. */
      runFor: (message: string) => until("a run for the message", async () => (await runs()).filter(run => carries(run, message)).at(-1)),
      nextRun: (after: number) => until("another run", async () => (await runs())[after]),
      end: (run: Run) => until("the run to end", async () => { const now = await one(run.id)(); return ended(now) && now; }),
      /** The runs that took this message and weren't dropped before they started. */
      taken: async (message: string) => (await runs()).filter(run => carries(run, message) && run.status !== "cancelled"),
      queue,
      /** The messages that the task's queue shows as waiting. */
      waiting: async () => (await queue()).messages,
      /** The runs in which the agent was given this message. */
      deliveries: async (message: string) => {
        const found: Run[] = [];
        for (const run of await runs()) if (carries(run, message) && (await server.given(run.id)).length) found.push(run);
        return found;
      } };
  }
  type Task = Awaited<ReturnType<typeof open>>;

  /** The agent is at work on another task, so its next run waits in the queue until this one may end. */
  async function busy(c: Company) {
    const other = await open(c, "Check the tunnel"), gate = await server.gate("other");
    await server.mark.set("beside"); // Its sandbox leaves the one of a stopped run alone.
    await other.say("HOLD-OTHER while you check the tunnel.");
    await gate.reached();
    await server.mark.clear("beside");
    return { async finish() { await gate.open(); await other.end((await other.runs())[0]!); } };
  }

  /** Another agent of the company, which has had a run of its own and writes in its name. */
  async function reviewer(c: Company) {
    const task = await open(c, "Sort the drawings", false, await c.agent("Reviewer"));
    return server.as(await expectDeliveredOnce(task, await task.say("Sort them by span.")));
  }

  /** The run ended before the agent got anything, and the task is as the person left it, in their own words. */
  async function expectHeld(task: Task, run: Run, aside: Aside = BLOCK) {
    const now = await task.end(run);
    expect({ run: now.status, turns: (await server.given(run.id)).length }).toEqual({ run: "cancelled", turns: 0 });
    expect(await task.read()).toMatchObject(aside);
  }
  /** The pass over saved requests looks at this message again, and then the agent answers a newer one on another task. The server
   * had the time and the agent for the held message too, and nothing came of it. A wait can also end at the pass's second look. */
  async function expectStillWaiting(c: Company, task: Task, message: string, rounds = 1, aside: Aside = BLOCK) {
    const runs = (await task.runs()).length, beside = await open(c, "Inspect the pier");
    const look = async () => (await server.db.execute<{ at: string }>(sql`select updated_at::text at from agent_wakeup_requests
      where status = 'deferred_issue_execution' and payload::text like ${"%" + message + "%"}`))[0]?.at;
    for (let round = 0; round < rounds; round++) {
      const before = await look();
      await waitForCondition("the pass", async () => {
        expect((await task.taken(message)).map(run => run.status)).toEqual([]);
        return await look() !== before;
      }, 2 * STEP_MS);
      await server.mark.set("beside"); // Its sandbox leaves the one of a stopped run alone.
      await expectDeliveredOnce(beside, await beside.say("Is the pier dry?"));
      await server.mark.clear("beside");
    }
    expect((await task.taken(message)).map(run => run.status)).toEqual([]);
    expect(await task.waiting()).toContain(message);
    expect(await task.runs()).toHaveLength(runs);
    expect(await task.read()).toMatchObject(aside);
  }
  /** This run has nothing of the message: not its wake, not what joined its first turn, and not a word of what the agent read as new. */
  async function expectNotGiven(task: Task, run: Run, message: string, words: string) {
    expect(task.carries(run, message)).toBe(false);
    expect((run.contextSnapshot?.firstTurnQueuedInput as { commentIds?: string[] } | undefined)?.commentIds ?? []).not.toContain(message);
    expect(JSON.stringify(await server.given(run.id))).not.toContain(words);
  }
  /** The message reaches the agent in exactly one run, and nothing of it waits any more. */
  async function expectDeliveredOnce(task: Task, message: string) {
    const run = await until("the message to reach the agent", async () => (await task.deliveries(message))[0]);
    expect((await task.end(run)).status).toBe("succeeded");
    await until("the queue to be empty", async () => !(await task.waiting()).includes(message) && (await task.runs()).every(ended));
    expect((await task.deliveries(message)).map(row => row.id)).toEqual([run.id]);
    return run;
  }
  const retry = (task: Task, observed: Run) => server.api("POST", `/issues/${task.id}/retry`, { idempotencyKey: randomUUID(), observedRunId: observed.id });
  /** Retry as the page of one run sends it. */
  const retryRun = (c: Company, failed: Run) => server.api("POST", `/agents/${c.agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", failedRunId: failed.id });
  /** A task whose turns failed until the server gave up on it. */
  async function failed(c: Company) {
    const task = await open(c);
    await server.mark.set("fail");
    const message = await task.say("FAIL-TURN on the first span.");
    await until("the server to give up", async () => (await task.read()).status === "blocked" && (await task.runs()).every(ended));
    await server.mark.clear("fail");
    return { task, message, last: (await task.runs()).at(-1)! };
  }

  describe("an ordinary message", () => {
    it.each([
      ["done", "Blocked", "a new message", async (task: Task) => { await task.say(SECOND); }],
      ["in_review", "Blocked", "a move to To do", (task: Task) => task.change({ status: "todo" })],
      ["in_progress", "Blocked", "a move to In progress", (task: Task) => task.change({ status: "in_progress" })],
      ["in_progress", "Blocked", "a move to In review", (task: Task) => task.change({ status: "in_review" })],
      ["done", "the backlog", "a new message", async (task: Task) => { await task.say(SECOND); }],
      ["in_progress", "the backlog", "a move to To do", (task: Task) => task.change({ status: "todo" })],
    ] as const)("on a task that was %s waits in %s, until %s", async (before, name, _what, goOn) => {
      const c = await server.company(), task = await open(c), other = await busy(c);
      if (before !== "done") await task.change({ status: before });
      const message = await task.say(FIRST), run = await task.runFor(message);
      expect(run.status).toBe("queued");
      await task.change(ASIDE[name]);
      await other.finish();
      await expectHeld(task, run, ASIDE[name]);
      if (before === "done") await expectStillWaiting(c, task, message, 2, ASIDE[name]);
      await goOn(task);
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("in a chat waits behind the block, and goes before the next message", async () => {
      const c = await server.company(), chat = await open(c, "", true), other = await busy(c);
      const message = await chat.say(FIRST), run = await chat.runFor(message);
      await chat.change(BLOCK);
      await other.finish();
      await expectHeld(chat, run);
      const second = await chat.say(SECOND);
      const first = await expectDeliveredOnce(chat, message), next = await expectDeliveredOnce(chat, second);
      expect(first.startedAt!.getTime()).toBeLessThanOrEqual(next.startedAt!.getTime());
    }, CASE_MS);

    it("of one person waits behind another person's block, and goes out in the writer's name when that person takes it back", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c);
      const message = await task.say(FIRST), run = await task.runFor(message);
      await task.change(BLOCK, server.blake);
      await other.finish();
      await expectHeld(task, run);
      await task.change({ status: "todo" }, server.blake);
      expect((await expectDeliveredOnce(task, message)).responsibleUserId).toBe(server.avery.id);
    }, CASE_MS);

    it("waits behind a block that comes between the check of its queued run and the claim", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c), message = await task.say(FIRST), run = await task.runFor(message);
      // Who asks for the task's row gets it in that order: the check, this block, and then the claim.
      const waiting = (n: number) => until(n + " requests for the task's row", async () => {
        const [row] = await server.db.execute<{ n: number }>(sql`select count(*)::int n from pg_stat_activity
          where datname = current_database() and wait_event in ('transactionid', 'tuple')`);
        return row!.n >= n;
      });
      let block: Promise<unknown> | undefined;
      await server.db.transaction(async tx => {
        await tx.execute(sql`select id from issues where id = ${task.id} for update`);
        await other.finish();
        await waiting(1);
        block = task.change(BLOCK);
        await waiting(2);
      });
      await block;
      await expectHeld(task, run);
      expect((await task.end(run)).startedAt).toBeNull();
      await task.change({ status: "in_progress" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it.each(["on a task", "in a chat"])("%s, waits behind a block that comes between the claim of its run and the checkout", async place => {
      const c = await server.company(), task = await open(c, undefined, place === "in a chat"), other = await busy(c);
      const message = await task.say(FIRST), run = await task.runFor(message);
      // Nobody can step in there from outside, so the claim itself writes what the route writes for a person's block.
      await server.db.execute(sql.raw(`create function block_at_claim() returns trigger language plpgsql as $$ begin
        update issues set status = 'blocked', blocked_transition_at = date_trunc('milliseconds', now()), unblock_descriptor = '${JSON.stringify(BLOCK.unblockDescriptor).replaceAll("'", "''")}'::jsonb
          where id = '${task.id}';
        insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, details)
          select company_id, 'user', '${server.avery.id}', 'issue.blocked_by_person', 'issue', id,
            jsonb_build_object('blockedAt', to_char(blocked_transition_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')) from issues where id = '${task.id}';
        return new; end $$`));
      try {
        await server.db.execute(sql.raw(`create trigger block_at_claim after update on heartbeat_runs for each row
          when (new.id = '${run.id}' and old.status = 'queued' and new.status = 'running') execute function block_at_claim()`));
        await other.finish();
        await expectHeld(task, run);
      } finally {
        await server.db.execute(sql.raw("drop function block_at_claim cascade"));
      }
      expect((await task.end(run)).startedAt).not.toBeNull();
      expect([...await server.db.execute(sql`select 1 from issue_recovery_actions where source_issue_id = ${task.id}`)]).toEqual([]);
      await expectStillWaiting(c, task, message);
      await task.change({ status: "in_progress" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("that shares its run with another agent's comment waits behind the block", async () => {
      const c = await server.company(), other = await reviewer(c), task = await open(c), work = await busy(c);
      const message = await task.say(FIRST), remark = await task.say("The drawings are in.", other);
      const run = await until("one run with both", async () => (await task.runs()).find(row => task.carries(row, message) && task.carries(row, remark)));
      await task.change(BLOCK);
      await work.finish();
      await expectHeld(task, run);
      await expectStillWaiting(c, task, message);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
      // The run for the message gives the agent the other comment too: once, among the comments since its last turn.
      expect((await Promise.all((await task.runs()).map(row => server.given(row.id)))).map(given => JSON.stringify(given).split("The drawings are in.").length - 1)).toEqual([0, 1]);
    }, CASE_MS);

    // What another agent's comment does to the block itself is not this file's subject.
    // The agent's question, answered: such an answer starts a run as a message does.
    it("to a question of the agent, given as an answer, waits behind the block", async () => {
      const c = await server.company(), task = await open(c);
      const asked = await task.end(await task.runFor(await task.say("ASK-FIRST which beam to use.")));
      expect(asked.status).toBe("succeeded");
      const [card] = await server.api<Array<{ id: string }>>("GET", `/issues/${task.id}/interactions`), other = await busy(c);
      await server.api("POST", `/issues/${task.id}/interactions/${card!.id}/respond`, { answers: [{ questionId: "beam", optionIds: ["b"] }] });
      const run = await task.nextRun(1);
      expect(run).toMatchObject({ status: "queued", contextSnapshot: { interactionId: card!.id, interactionStatus: "answered" } });
      await task.change(BLOCK);
      await other.finish();
      await expectHeld(task, run);
      await task.change({ status: "in_progress" });
      const again = await task.nextRun(2);
      expect(again).toMatchObject({ contextSnapshot: { interactionId: card!.id, interactionStatus: "answered" } });
      expect((await task.end(again)).status).toBe("succeeded");
      expect(await server.given(again.id)).toHaveLength(1);
      expect(await task.runs()).toHaveLength(3);
    }, CASE_MS);

    it("waits behind a block that names another task, and goes out when that one is done", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c), message = await task.say(FIRST);
      const crane = await server.api("POST", `/companies/${c.companyId}/issues`, { title: "Order the crane", status: "todo", assigneeUserId: server.avery.id });
      await task.runFor(message);
      await task.change({ status: "blocked", blockedByIssueIds: [crane.id] });
      await other.finish();
      await until("the run to be dropped", async () => (await task.runs()).every(ended));
      expect(await task.deliveries(message)).toEqual([]);
      expect(await task.read()).toMatchObject({ status: "blocked" });
      await server.api("PATCH", "/issues/" + crane.id, { status: "done" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    // The named task is done from the start: when it gets done later, the server wakes the agent for that by itself.
    it("waits behind a block that has a note of its own, although the task it also names is done", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c), message = await task.say(FIRST), run = await task.runFor(message);
      const crane = await server.api("POST", `/companies/${c.companyId}/issues`, { title: "Order the crane", status: "done", assigneeUserId: server.avery.id });
      await task.change({ ...BLOCK, blockedByIssueIds: [crane.id] });
      await other.finish();
      await expectHeld(task, run);
      await expectStillWaiting(c, task, message);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("waits behind a block from before the update, once a person says Blocked again", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c);
      const message = await task.say(FIRST), run = await task.runFor(message);
      // Written here, because the server of that time left no record that a person set the block.
      await server.db.execute(sql`update issues set status = 'blocked', blocked_transition_at = clock_timestamp(),
        unblock_descriptor = ${JSON.stringify(BLOCK.unblockDescriptor)}::jsonb where id = ${task.id}`);
      await task.change({ status: "blocked" });
      await other.finish();
      await expectHeld(task, run);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("that is taken back while it waits behind the block leaves nothing behind: the task goes on from In progress", async () => {
      const c = await server.company(), task = await open(c);
      await expectDeliveredOnce(task, await task.say(FIRST));
      const work = await busy(c), message = await task.say(SECOND), run = await task.runFor(message);
      await task.change(BLOCK);
      await work.finish();
      await expectHeld(task, run);
      const { queueId, revision } = await task.queue();
      await server.api("DELETE", `/issues/${task.id}/queued-comments/${message}`, { queueId, revision });
      await task.change({ status: "in_progress" });
      await until("the task to be done", async () => (await task.read()).status === "done");
      expect(await task.deliveries(message)).toEqual([]);
    }, CASE_MS);

    // What the server had begun by itself after the task's last run goes on as well, once the task is open again, and only once.
    describe("after a run that failed or was lost", () => {
      /** The first message's run has ended so, and the agent is at work on another task before the server repeats it. */
      async function unfinished(c: Company, how: "failed" | "lost") {
        const task = await open(c);
        let run: Run;
        if (how === "failed") {
          await server.mark.set("fail");
          run = await task.end(await task.runFor(await task.say("FAIL-TURN on the first span.")));
          await server.mark.clear("fail");
        } else {
          const turn = await server.gate("turn"), message = await task.say("HOLD-TURN NO-STEER LOSE-RUNNER on the first span.");
          await turn.reached();
          await server.mark.set("lose");
          await turn.open();
          run = await task.end(await task.runFor(message));
          await server.mark.clear("lose");
        }
        expect(run.status).toBe("failed");
        return { task, work: await busy(c) };
      }
      const discard = async (task: Task, message: string) => {
        const { queueId, revision } = await task.queue();
        await server.api("DELETE", `/issues/${task.id}/queued-comments/${message}`, { queueId, revision });
      };
      /** The server's own next run waits for the agent: the repeat of a failed turn, or the Retry of a lost run. */
      const serversNextRun = (task: Task) => until("the server's own next run", async () => (await task.runs()).find(row =>
        row.status === "queued" && (row.contextSnapshot?.nativeStatusWakeIntentId || row.contextSnapshot?.wakeReason === "task_retry")));

      it.each([
        ["failed", "was sent before the server's own next run", "in_progress"], ["failed", "joined the server's own next run", "in_progress"],
        ["lost", "was sent before the server's own next run", "in_progress"], ["lost", "joined the server's own next run", "in_progress"],
        ["lost", "was sent before the server's own next run", "todo"], ["lost", "still waited for the agent", "in_progress"], ["failed", "was never sent", "in_progress"], ["lost", "was never sent", "in_progress"],
      ] as const)("%s, and a message that %s and was taken back: the task goes on with %s", async (how, sent, status) => {
        const c = await server.company(), { task, work } = await unfinished(c, how);
        if (sent === "joined the server's own next run" || sent === "was never sent") await serversNextRun(task);
        const message = sent === "was never sent" ? null : await task.say(SECOND);
        const run = message ? await task.runFor(message) : (await task.runs()).at(-1)!;
        await task.change(BLOCK);
        if (sent === "still waited for the agent") await discard(task, message!);
        await work.finish();
        await expectHeld(task, run);
        if (message && sent !== "still waited for the agent") await discard(task, message);
        const before = (await task.runs()).length;
        await task.change({ status });
        await until("the task to be done", async () => (await task.read()).status === "done" && (await task.runs()).every(row => row.status !== "running"));
        const next = (await task.runs()).slice(before);
        expect(next.map(row => row.status)).toEqual(["succeeded"]);
        expect(await server.given(next[0]!.id)).toHaveLength(1);
        if (message) expect(JSON.stringify(await server.given(next[0]!.id))).not.toContain(SECOND);
      }, CASE_MS);

      it("lost, and the message that had joined the server's own Retry stays: it is answered once, and no start falls before it", async () => {
        const c = await server.company(), { task, work } = await unfinished(c, "lost");
        await serversNextRun(task);
        const message = await task.say(SECOND), run = await task.runFor(message);
        await task.change(BLOCK);
        await work.finish();
        await expectHeld(task, run);
        const before = (await task.runs()).length;
        await task.change({ status: "in_progress" });
        await expectDeliveredOnce(task, message);
        expect((await task.runs()).slice(before).map(row => row.status)).toEqual(["succeeded"]);
      }, CASE_MS);
    });

    it("that is held back is not taken along by another agent's comment", async () => {
      const c = await server.company(), other = await reviewer(c), task = await open(c), work = await busy(c);
      const message = await task.say(FIRST), run = await task.runFor(message);
      await task.change(BLOCK);
      await work.finish();
      await expectHeld(task, run);
      const remark = await task.say("The drawings are in.", other), theirs = await task.end(await task.runFor(remark));
      expect(theirs.status).toBe("succeeded");
      await expectNotGiven(task, theirs, message, FIRST);
    }, CASE_MS);

    it("that comes while another agent's comment is on its way, and then a block, is not taken along either", async () => {
      const c = await server.company(), other = await reviewer(c), task = await open(c), work = await busy(c);
      await task.change({ status: "in_review" }); // On a closed task such a comment starts nothing.
      const theirs = await task.runFor(await task.say("The drawings are in.", other)), start = await server.gate("launch");
      await work.finish();
      await start.reached();
      const message = await task.say(FIRST);
      await until("the message to wait", async () => (await task.waiting()).includes(message));
      await task.change(BLOCK);
      await start.open();
      await expectNotGiven(task, await task.end(theirs), message, FIRST);
    }, CASE_MS);

    it.each(["on a task", "in a chat"])("%s, is answered as soon as the task is open again when its run failed behind the block", async place => {
      const c = await server.company(), task = await open(c, undefined, place === "in a chat"), start = await server.gate("launch");
      const message = await task.say(FIRST), run = await task.runFor(message);
      await start.reached();
      await task.change(BLOCK);
      await server.mark.set("break");
      await start.open();
      await task.end(run);
      // The server looks at each hold of the run that never began, finds the block, and would look again in an hour.
      await until("the server to leave it to the person", async () => [...await server.db.execute<{ left: boolean }>(sql`select coalesce(bool_and(
        evidence#>>'{freshContinuationCheck,reason}' = 'blocked_by_another_decision'), false) and count(*) > 1 "left" from issue_recovery_actions where source_issue_id = ${task.id}`)][0]!.left);
      await server.mark.clear("break");
      expect(await task.read()).toMatchObject(BLOCK);
      await task.change({ status: "todo" });
      const answer = await until("the answer", async () => (await task.runs()).find(row => row.status === "succeeded"));
      expect(JSON.stringify(await server.given(answer.id))).toContain(FIRST);
      await until("nothing more to run", async () => (await task.runs()).every(ended));
      expect((await task.runs()).filter(row => row.status === "succeeded")).toHaveLength(1);
    }, CASE_MS);

    it("to a paused agent waits behind the block after Resume", async () => {
      const c = await server.company(), task = await open(c), first = await task.say(FIRST);
      await expectDeliveredOnce(task, first); // A message to a paused agent is kept only on a task that has had a run.
      await server.api("POST", `/agents/${c.agentId}/pause`, {});
      const message = await task.say(SECOND);
      await until("the message to wait", async () => (await task.waiting()).includes(message));
      await until("the server's own block", async () => (await task.read()).status === "blocked"); // The person's comes on top of it.
      await task.change(BLOCK);
      await server.api("POST", `/agents/${c.agentId}/resume`, {});
      await expectStillWaiting(c, task, message, 2);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("that a person pressed Send on waits behind the block", async () => {
      const c = await server.company(), task = await open(c), turn = await server.gate("turn");
      const working = await task.runFor(await task.say("HOLD-TURN NO-STEER on the first span."));
      await turn.reached();
      const message = await task.say(SECOND);
      const queue = await until("the message to wait", async () => {
        const now = await task.queue();
        return now.messages.includes(message) && now;
      });
      const retire = await server.gate("retire"); // The message goes out when the stopped run's sandbox has been put away.
      await server.api("POST", `/issues/${task.id}/queued-comments/interrupt`, { queueId: queue.queueId, revision: queue.revision, targetRunId: working.id });
      await retire.reached();
      await turn.open();
      await task.change(BLOCK);
      await retire.open();
      await expectStillWaiting(c, task, message, 2);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);
  });

  describe("a message after a Stop while the run was starting", () => {
    /**
     * The agent has answered once. A person stops its next run while it starts, and the save of that run's files then waits in the
     * sandbox until `save.open()`. That save has a hold. The sandbox loses the start, so no Runner ever answers the Stop, and the
     * release of the run opens a second hold, if the recovery worker has taken the save up first. To get that order every time, the
     * case holds the task's row until the worker has done so. This is the usual end: a sandbox that is only slow has it too.
     *
     * With one hold the Stop comes before the Runner is asked for. A folder that nobody has touched needs no save then. The case
     * takes the record of that away, as on a folder from a server that did not write it.
     */
    async function stopped({ chat = false, holds = 2, whileItEnds = async (_task: Task) => {} } = {}) {
      const { db, gate, mark } = server, c = await server.company(), task = await open(c, undefined, chat);
      await expectDeliveredOnce(task, await task.say(FIRST));
      const start = await gate(holds === 1 ? "look" : "launch"), message = await task.say(SECOND);
      await start.reached();
      const save = await gate("reopen"), run = await task.runFor(message);
      if (holds === 1) {
        const folders = await db.execute(sql`update execution_workspaces set metadata = metadata || '{"remoteWorkspaceUnchangedBaseline": {}}'::jsonb
          where metadata#>>'{remoteWorkspace,writerRunId}' = ${run.id} returning id`);
        expect(folders).toHaveLength(1);
      }
      const stop = server.api("POST", `/heartbeat-runs/${run.id}/cancel`, {}).catch(() => undefined);
      await until("the Stop to be recorded", async () => (await task.runFor(message)).resultJson?.nativeCancellation);
      if (holds === 2) await mark.set("break");
      await whileItEnds(task);
      const saves = async () => [...await db.execute<{ adopted: boolean }>(sql`select evidence ? 'systemRecovery' adopted from issue_recovery_actions where fingerprint = ${"native-workspace:" + run.id}`)];
      const order = (async () => {
        await waitForCondition("the save", async () => (await saves()).length > 0, STEP_MS);
        await db.transaction(async tx => {
          await tx.execute(sql`select id from issues where id = ${task.id} for no key update`);
          await waitForCondition("the worker to take the save up", async () => (await saves()).some(row => row.adopted), STEP_MS);
        });
      })();
      order.catch(() => undefined);
      await start.open();
      await order;
      await stop;
      await save.reached();
      await mark.clear("break");
      const found = await until("the holds", async () => {
        const rows = [...await db.execute<{ kind: string }>(sql`select split_part(fingerprint, ':', 1) kind from issue_recovery_actions where source_issue_id = ${task.id} order by created_at`)];
        return rows.length >= holds && ended(await task.runFor(message)) && rows.map(row => row.kind);
      });
      expect(found).toEqual(["native-workspace", "native-continuation"].slice(0, holds));
      return { c, task, save, holds, stoppedMessage: message, stoppedRun: run };
    }
    type Stopped = Awaited<ReturnType<typeof stopped>>;
    /** The message is answered once, the stopped one isn't played again, and the person's next message is answered after it. */
    async function expectAnswered(s: Stopped, message: string) {
      const { task, stoppedMessage } = s, first = await expectDeliveredOnce(task, message), next = await expectDeliveredOnce(task, await task.say(FOURTH));
      expect(first.startedAt!.getTime()).toBeLessThan(next.startedAt!.getTime());
      expect(await task.deliveries(message)).toHaveLength(1);
      expect(await task.deliveries(stoppedMessage)).toEqual([]);
      await expectWholeLog(s);
      return first;
    }
    /** Nothing of the stopped run's log is lost, also when the message started before that log was final: then a read completes it. */
    async function expectWholeLog({ stoppedRun, holds }: Stopped) {
      const read = async () => (await server.api<{ content: string }>("GET", `/heartbeat-runs/${stoppedRun.id}/log?limitBytes=1000000`)).content;
      const content = await until("the stopped run's log to be final", async () => {
        const now = await read(), [row] = await server.db.execute<{ bytes: string | null; last: number }>(sql`select log_bytes::text bytes, last_output_seq::int last from heartbeat_runs where id = ${stoppedRun.id}`);
        return row!.bytes === String(Buffer.byteLength(now)) && { now, last: row!.last };
      });
      const lines = content.now.split("\n").filter(Boolean).map(line => JSON.parse(line) as { seq: number; chunk: string });
      expect(lines.map(line => line.seq)).toEqual(lines.map((_line, index) => index + 1));
      // Its end is there, too: the last line that the run wrote, and the last event that its Runner sent.
      expect(lines.length).toBe(content.last);
      const [sent] = await server.db.execute<{ id: string }>(sql`select source_event_id id from heartbeat_run_events where run_id = ${stoppedRun.id} and source_event_id is not null
        and payload ? 'prpEvent' order by seq desc limit 1`);
      if (sent) expect(content.now).toContain(sent.id);
      // With one hold the Stop came before the Runner was asked for, so there is nothing to tell.
      if (holds === 2) expect(lines.map(line => line.chunk).join("")).toContain("The connection to the sandbox was lost");
    }
    const cleanedUp = (run: Run) => until("the stopped run's sandbox to be cleaned up", async () =>
      [...await server.db.execute(sql`select 1 from environment_leases where heartbeat_run_id = ${run.id} and cleanup_status = 'success'`)][0]);

    it.each([["on a task", "Blocked", 2], ["on a task", "the backlog", 2], ["in a chat", "Blocked", 2], ["in a chat", "the backlog", 2],
      ["on a task", "Blocked", 1], ["in a chat", "the backlog", 1]] as const)("%s, waits when the person chose %s during the save, with %i hold(s)", async (place, name, holds) => {
      const s = await stopped({ chat: place === "in a chat", holds }), { task } = s, message = await task.say(THIRD);
      await task.change(ASIDE[name]);
      await s.save.open();
      await expectStillWaiting(s.c, task, message, 2, ASIDE[name]);
      await task.change({ status: "todo" });
      await expectAnswered(s, message);
    }, CASE_MS);

    // The stopped run's sandbox is gone when the run for the message is refused. Its next run then has only what the refused one had been
    // given to tell that the conversation can't be opened again.
    it.each([["on a task", "Blocked", 2], ["on a task", "the backlog", 2], ["in a chat", "Blocked", 2], ["in a chat", "the backlog", 2],
      ["on a task", "Blocked", 1], ["in a chat", "Blocked", 1]] as const)("%s, waits when the person chose %s after its run was queued, with %i hold(s)", async (place, name, holds) => {
      const s = await stopped({ chat: place === "in a chat", holds }), { task } = s, other = await busy(s.c), message = await task.say(THIRD);
      await s.save.open();
      const run = await task.runFor(message);
      expect(run.status).toBe("queued");
      await cleanedUp(s.stoppedRun);
      const before = (await task.runs()).length;
      await task.change(ASIDE[name]);
      await other.finish();
      await expectHeld(task, run, ASIDE[name]);
      const [handedBack] = await server.db.execute<{ wait: string }>(sql`select payload->>'executionWait' wait from agent_wakeup_requests
        where status = 'deferred_issue_execution' and payload::text like ${"%" + message + "%"}`);
      await expectStillWaiting(s.c, task, message, 1, ASIDE[name]);
      // The log of the stopped run can still be open then, and the callback of the save need not come again for this message. Both differed
      // between runs of this case, so the case sets them every time.
      await server.db.execute(sql`update heartbeat_runs set log_bytes = null, log_sha256 = null where id = ${s.stoppedRun.id}`);
      await server.db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{executionWait}', ${handedBack!.wait}::jsonb)
        where status = 'deferred_issue_execution' and payload::text like ${"%" + message + "%"}`);
      // On a task, only the move from Blocked to in progress starts no run of its own that takes the message along.
      await task.change({ status: place === "on a task" && name === "Blocked" ? "in_progress" : "todo" });
      const next = await expectAnswered(s, message);
      // The first run after the refused one is the one that answers. None falls in between.
      expect((await task.runs())[before]!.id).toBe(next.id);
      if (holds === 2) {
        const given = ({ contextSnapshot }: Run) => [contextSnapshot?.previousRunId, contextSnapshot?.forceFreshSession, (contextSnapshot?.explicitUserContinuation as { commentId?: string } | undefined)?.commentId];
        expect([given(run), given(next)]).toEqual(Array(2).fill([s.stoppedRun.id, true, message]));
      }
    }, CASE_MS);

    // The stopped run still ends then, and the server blocks the task for that end, unless somebody has moved it to the backlog.
    it.each(["Blocked", "the backlog"] as const)("waits when the person chose %s before the stopped run had ended", async name => {
      let message = "";
      const s = await stopped({ async whileItEnds(task) {
        message = await task.say(THIRD);
        await task.change(ASIDE[name]);
      } }), { task } = s;
      await s.save.open();
      await expectStillWaiting(s.c, task, message, 1, ASIDE[name]);
      await task.change({ status: "todo" });
      await expectAnswered(s, message);
    }, CASE_MS);

    it("that its writer changes while it waits goes out as it is then", async () => {
      const s = await stopped(), { task } = s, other = await busy(s.c), message = await task.say(THIRD);
      await s.save.open();
      const run = await task.runFor(message);
      await cleanedUp(s.stoppedRun);
      await task.change(BLOCK);
      await other.finish();
      await expectHeld(task, run);
      const queue = await task.queue();
      await server.api("PATCH", `/issues/${task.id}/queued-comments/${message}`, { queueId: queue.queueId, revision: queue.revision, body: "Inspect the third pillar." });
      await task.change({ status: "todo" });
      const next = await expectAnswered(s, message);
      expect(JSON.stringify(await server.given(next.id))).toContain("third pillar");
    }, CASE_MS);

    // The permission to go on after the stopped run names the message that its run was made for.
    it("goes out also when its writer takes back the older one that its run was made for", async () => {
      const s = await stopped(), { task } = s, other = await busy(s.c), message = await task.say(THIRD), later = await task.say("And the railing.");
      await s.save.open();
      const run = await task.runFor(later);
      expect((run.contextSnapshot?.explicitUserContinuation as { commentId?: string }).commentId).toBe(message);
      await cleanedUp(s.stoppedRun);
      const before = (await task.runs()).length;
      await task.change(BLOCK);
      await other.finish();
      await expectHeld(task, run);
      const queue = await task.queue();
      await server.api("DELETE", `/issues/${task.id}/queued-comments/${message}`, { queueId: queue.queueId, revision: queue.revision });
      await task.change({ status: "todo" });
      const next = await expectAnswered(s, later);
      expect((await task.runs())[before]!.id).toBe(next.id);
      expect(await task.deliveries(message)).toEqual([]);
    }, CASE_MS);

    it("of two people goes out in the order they wrote", async () => {
      const s = await stopped(), { task } = s, other = await busy(s.c), message = await task.say(THIRD), theirs = await task.say("And the railing.", server.blake);
      await s.save.open();
      const run = await task.runFor(theirs);
      expect(task.carries(run, message)).toBe(true);
      await cleanedUp(s.stoppedRun);
      await task.change(BLOCK);
      await other.finish();
      await expectHeld(task, run);
      await task.change({ status: "todo" });
      const first = await expectDeliveredOnce(task, message), second = await expectDeliveredOnce(task, theirs);
      expect(first.startedAt!.getTime()).toBeLessThanOrEqual(second.startedAt!.getTime());
      expect((await task.runs()).filter(({ status }) => status === "failed")).toEqual([]);
      expect(await task.deliveries(s.stoppedMessage)).toEqual([]);
    }, CASE_MS);

    it.each([["done", 2], ["done", 1], ["cancelled", 2]] as const)("waits when the person set the task to %s during the save, with %i hold(s)", async (status, holds) => {
      const s = await stopped({ holds }), { task } = s, message = await task.say(THIRD);
      await task.change({ status });
      await s.save.open();
      await cleanedUp(s.stoppedRun);
      const beside = await open(s.c, "Inspect the pier"); // The server has the time and the agent for the message too.
      await server.mark.set("beside");
      await expectDeliveredOnce(beside, await beside.say("Is the pier dry?"));
      await server.mark.clear("beside");
      expect(await task.taken(message)).toEqual([]);
      expect(await task.read()).toMatchObject({ status });
      if (status === "cancelled") return;
      await task.change({ status: "todo" });
      await expectAnswered(s, message);
    }, CASE_MS);

    it.each([["Blocked", 1], ["Blocked", 2], ["the backlog", 2]] as const)("starts when it is newer than %s, with %i hold(s)", async (name, holds) => {
      const s = await stopped({ holds }), { task } = s;
      await task.change(ASIDE[name]);
      const message = await task.say(THIRD);
      await s.save.open();
      await expectAnswered(s, message);
    }, CASE_MS);
  });

  // The server repeats such a run by itself, and the retry carries the message.
  describe("a message whose run fails while it is still preparing", () => {
    async function failing(c: Company) {
      const task = await open(c), look = await server.gate("look"), message = await task.say(FIRST);
      await look.reached();
      const run = await task.runFor(message);
      return { task, message, run, async fail() {
        await server.mark.set("break");
        await look.open();
        expect((await task.end(run)).status).toBe("failed");
        await server.mark.clear("break");
      } };
    }

    it.each([["Blocked", "while it prepared"], ["Blocked", "right after it failed"], ["the backlog", "while it prepared"]] as const)("waits when the person chose %s %s", async (name, when) => {
      const { task, message, fail } = await failing(await server.company());
      if (when === "while it prepared") await task.change(ASIDE[name]);
      await fail();
      if (when !== "while it prepared") await task.change(ASIDE[name]);
      // The server records why it doesn't repeat the run. Until then a retry could still come.
      await until("the server's decision", async () => {
        expect(await task.runs()).toHaveLength(1);
        return [...await server.db.execute(sql`select 1 from issue_recovery_actions where source_issue_id = ${task.id}
          and evidence#>>'{freshContinuationCheck,reason}' = 'blocked_by_another_decision'`)][0];
      });
      expect(await task.read()).toMatchObject(ASIDE[name]);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    // The server's own "Blocked" is newer than the message too, but it is no person's.
    it("goes out with the server's own retry when nobody blocked the task", async () => {
      const { task, message, fail } = await failing(await server.company());
      await fail();
      await expectDeliveredOnce(task, message);
    }, CASE_MS);
  });

  describe("a person's Retry", () => {
    it.each(["the task's", "the run page's"])("from %s button waits behind a newer block, and works when it is pressed again", async button => {
      const c = await server.company(), { task, last } = await failed(c), other = await busy(c), count = (await task.runs()).length;
      await (button === "the task's" ? retry(task, last) : retryRun(c, last));
      const run = await task.nextRun(count);
      expect(run.status).toBe("queued");
      await task.change(BLOCK);
      await other.finish();
      await expectHeld(task, run);
      await retry(task, last); // The run that never started is no attempt: the page still offers the one that failed.
      expect((await task.end(await task.nextRun(count + 1))).status).toBe("succeeded");
    }, CASE_MS);

    it("takes a held message along, and leaves it waiting when a second block comes before its run", async () => {
      const c = await server.company(), { task, last } = await failed(c), first = await busy(c);
      const message = await task.say(FIRST), run = await task.runFor(message);
      await task.change(BLOCK);
      await first.finish();
      await expectHeld(task, run);
      const second = await busy(c), count = (await task.runs()).length;
      await retry(task, last);
      const again = await task.nextRun(count);
      expect(task.carries(again, message)).toBe(true);
      await task.change(BLOCK);
      await second.finish();
      await expectHeld(task, again);
      await expectStillWaiting(c, task, message);
      await task.change({ status: "todo" });
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it.each(["the task's", "the run page's"])("from %s button starts when it is newer than the block", async button => {
      const c = await server.company(), { task, last } = await failed(c), count = (await task.runs()).length;
      await task.change(BLOCK);
      await (button === "the task's" ? retry(task, last) : retryRun(c, last));
      expect((await task.end(await task.nextRun(count))).status).toBe("succeeded");
    }, CASE_MS);
  });

  describe("what starts today still does", () => {
    it("a new message on a blocked task, with the agent free and with the agent busy", async () => {
      const c = await server.company(), free = await open(c);
      await free.change({ status: "in_review" });
      await free.change(BLOCK);
      await expectDeliveredOnce(free, await free.say(FIRST));
      const task = await open(c, "Inspect the pier"), other = await busy(c);
      await task.change({ status: "in_review" });
      await task.change(BLOCK);
      const message = await task.say(FIRST);
      await other.finish();
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("a message, a block, then a second message: one run takes both", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c);
      const message = await task.say(FIRST);
      await task.runFor(message);
      await task.change(BLOCK);
      const second = await task.say(SECOND);
      await other.finish();
      expect((await expectDeliveredOnce(task, message)).id).toBe((await expectDeliveredOnce(task, second)).id);
    }, CASE_MS);

    it("a message to a paused agent, on a task that the server blocked after a person took their own block back", async () => {
      const c = await server.company(), task = await open(c);
      await expectDeliveredOnce(task, await task.say(FIRST));
      await server.api("POST", `/agents/${c.agentId}/pause`, {});
      await task.change(BLOCK);
      await task.change({ status: "in_progress" });
      const message = await task.say(SECOND);
      await until("the server's own block", async () => (await task.read()).status === "blocked");
      await server.api("POST", `/agents/${c.agentId}/resume`, {});
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("a message on a task whose block asks this agent itself to clear it", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c), message = await task.say(FIRST);
      await task.runFor(message);
      await task.change({ status: "blocked", unblockDescriptor: { owner: { agentId: c.agentId }, action: "Order the crane." } });
      await other.finish();
      await expectDeliveredOnce(task, message);
    }, CASE_MS);

    it("a message whose block a person took back before the agent was free", async () => {
      const c = await server.company(), task = await open(c), other = await busy(c);
      const message = await task.say(FIRST);
      await task.runFor(message);
      await task.change(BLOCK);
      await task.change({ status: "in_progress" });
      await other.finish();
      await expectDeliveredOnce(task, message);
    }, CASE_MS);
  });

  // Straight in the file's own block: a block of one case would be empty in the other two parts.
  it("on a server with two companies, a block in one holds nothing back in the other, and somebody from outside neither reads nor frees what waits", async () => {
    const { api, blake, db, given } = server, one = await server.company({ withBlake: false }), two = await server.company();
    const task = await open(one), other = await open(two);
    for (const each of [task, other]) await expectDeliveredOnce(each, await each.say(FIRST));
    for (const { agentId } of [one, two]) await api("POST", `/agents/${agentId}/pause`, {});
    const message = await task.say(SECOND), theirs = await other.say(THIRD);
    for (const [each, id] of [[task, message], [other, theirs]] as const) await until("the message to wait", async () => (await each.waiting()).includes(id));
    await until("the server's own block", async () => (await task.read()).status === "blocked"); // The person's comes on top of it.
    await task.change(BLOCK);
    // Blake belongs to the other company only.
    for (const attempt of [() => api("GET", `/issues/${task.id}/queued-comments`, undefined, blake), () => task.change({ status: "todo" }, blake), () => task.say(FOURTH, blake)])
      await expect(attempt()).rejects.toThrow(/ answered 40[34]:/);
    for (const { agentId } of [one, two]) await api("POST", `/agents/${agentId}/resume`, {});
    await expectDeliveredOnce(other, theirs);
    await expectStillWaiting(one, task, message);
    await task.change({ status: "todo" });
    await expectDeliveredOnce(task, message);
    // Neither agent was given a word from the other company, and no run or request stands in the wrong one.
    const words = async (of: Task) => JSON.stringify(await Promise.all((await of.runs()).map(run => given(run.id))));
    expect([await words(task), await words(other)].map(text => [text.includes(SECOND), text.includes(THIRD)])).toEqual([[true, false], [false, true]]);
    expect([...await db.execute(sql`select run.id from heartbeat_runs run join issues task on task.id = run.issue_id where run.company_id <> task.company_id
      union all select wake.id from agent_wakeup_requests wake join issues task on task.id::text = wake.payload->>'issueId' where wake.company_id <> task.company_id`)]).toEqual([]);
  }, CASE_MS);
});
