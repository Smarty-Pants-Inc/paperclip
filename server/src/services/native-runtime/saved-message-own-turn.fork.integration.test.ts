// Fork: a message that a failed start saved, and what else happens before its author's own turn comes (saved-input.fork.ts): another person's
// message, in each order and also before the run begins or while the start is failing, a crash, and an opening without room. Each message is given
// once, a person's own in order, and each person's in turns of his own. When the server starts a task again by itself after a crash, it keeps
// every waiting message out of that start's history (crash-start-waiting.fork.ts). A message may only be kept out when a turn of its author is
// still to bring it, so none falls between the two. Counted are the words in the model's actual input. Real queue, worker, executor, Runner and
// PostgreSQL; the start is broken where a machine without room breaks it, and Pi's program is a stand-in that can end while it opens the
// conversation or in its turn.
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, agentWakeupRequests, assets, authUsers, companyMemberships, heartbeatRuns, issueAttachments, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { requestTaskRetry } from "../task-retry.js";
import { handBackRefusedWaiterMessages } from "./refused-waiter-handback.js";

const SAVED = "Check the violet ledger", COLLEAGUE = "Check the orange ledger", NEWER = "Check the green ledger", LATER = "Check the grey ledger", ANSWER = "Not like this, please";
const FILES_IN_AN_OPENING = "PAPERCLIP_WAKE_INPUT_MAX_ATTACHMENTS", MESSAGES_IN_AN_OPENING = "PAPERCLIP_WAKE_INPUT_MAX_COMMENTS";

describeEmbeddedPostgres("a message that a failed start saved, before its author's own turn", () => {
  const open = piConversationFixture();
  afterEach(() => { delete process.env[FILES_IN_AN_OPENING]; delete process.env[MESSAGES_IN_AN_OPENING]; });

  /** `folder`: the task keeps one folder for all its runs. */
  async function task(folder = false) {
    const t = await open(undefined, folder), colleague = randomUUID();
    await t.db.insert(authUsers).values({ id: colleague, name: "Colleague", email: `${colleague}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: colleague, principalType: "user", status: "active", membershipRole: "admin" });
    async function write(person: string, body: string, files = 0) {
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
      for (let file = 0; file < files; file++) {
        const [asset] = await t.db.insert(assets).values({ companyId: t.companyId, originalFilename: `${body.split(" ").at(-2)}-${file}.txt`, provider: "local_disk", objectKey: randomUUID(),
          contentType: "text/plain", byteSize: 1, sha256: "a".repeat(64) }).returning();
        await t.db.insert(issueAttachments).values({ companyId: t.companyId, issueId: t.issueId, issueCommentId: comment!.id, assetId: asset!.id });
      }
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!.id;
    }
    const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(wake => wake.requestedByActorId);
    const settle = async () => {
      for (let pass = 0; pass < 3; pass++) { await t.drain(); await t.heartbeat.resumeDeferredExecutionReceipts({}); }
      return t.drain();
    };
    /** Every start of this message fails, also the one that the server tries by itself. */
    async function startFails(body: string, files = 0) {
      await noStart(() => write(t.owner, body, files));
      expect(await waiting()).toEqual([t.owner]);
    }
    async function noStart(act: () => Promise<unknown>) {
      t.edits.beforeDispatch = async () => { throw new Error("no room on this machine"); };
      await act();
      const runs = await settle();
      t.edits.beforeDispatch = undefined;
      expect(runs.at(-1)!.status).toBe("failed");
    }
    /** The run is written, and the server has no room to begin it yet. */
    async function beforeItBegins(act: () => Promise<unknown>) {
      t.edits.holdClaim = true;
      await act();
      t.edits.holdClaim = false;
    }
    /** What the board does when this person presses Retry. */
    async function pressesRetry(person: string) {
      const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID(),
        actorId: person, actorSource: "session" });
      if (receipt.requestId) await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId);
    }
    /** What it waited for is done, so the owner's task goes on by itself: nobody writes. */
    async function wakesByItself() {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId, mutation: "blocker_done" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_blockers_resolved", source: "issue.blockers_resolved" } });
    }
    const last = async () => (await t.runs()).at(-1)!;
    /** The start fails from a cause that passes. The server plans another try for later, before it releases the task. */
    async function plansAnotherTry(body: string) {
      await beforeItBegins(() => write(t.owner, body));
      const run = await last(), status = async () => (await t.runs()).find(one => one.id === run.id)!.status;
      t.edits.beforeDispatch = async () => { throw new Error("no room on this machine"); };
      await t.db.transaction(async tx => {
        const began = t.heartbeat.resumeQueuedRuns();
        await expect.poll(status, { interval: 5 }).not.toBe("queued");
        await began;
        // The release waits for the run's own request.
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run.wakeupRequestId!)).for("no key update");
        t.edits.holdClaim = true;
        await expect.poll(status, { timeout: 30_000 }).toBe("failed");
        await t.heartbeat.scheduleBoundedRetry(run.id);
      });
      await t.drain();
      t.edits.beforeDispatch = undefined;
      expect(await last()).toMatchObject({ status: "scheduled_retry", retryOfRunId: run.id, contextSnapshot: { wakeCommentIds: run.contextSnapshot!.wakeCommentIds } });
    }
    /** A comment takes the place of a planned try, as on the board. */
    async function writesInstead(person: string, body: string) {
      const planned = await last();
      if (planned.status === "scheduled_retry") await t.heartbeat.cancelRun(planned.id, "A comment took its place", { expectedStatus: "scheduled_retry", errorCode: "scheduled_retry_superseded" });
      return write(person, body);
    }
    /** Once, when the next run has its conversation open. */
    function atWork(act: () => Promise<unknown>) {
      t.edits.afterOpen = t.edits.afterResume = async () => { t.edits.afterOpen = t.edits.afterResume = undefined; await act(); };
    }
    /** In its running turn the agent asks for a yes. The card remembers the newest message that is on the task then. */
    async function asks() {
      const run = await last();
      return (await issueThreadInteractionService(t.db).create({ id: t.issueId, companyId: t.companyId }, { kind: "request_confirmation", sourceRunId: run.id, continuationPolicy: "wake_assignee",
        payload: { version: 1, prompt: "Shall I go on like this?", allowDeclineReason: true } } as never, { agentId: t.agentId, runId: run.id })).id;
    }
    async function declines(person: string, card: string) {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const answered = await issueThreadInteractionService(t.db).rejectInteraction({ id: t.issueId, companyId: t.companyId }, card, { reason: ANSWER }, { userId: person, source: "session" });
      const about = { interactionId: card, interactionKind: "request_confirmation", interactionStatus: "rejected", sourceCommentId: null, sourceRunId: answered.sourceRunId };
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
        payload: { issueId: t.issueId, ...about, mutation: "interaction" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, ...about, wakeReason: "issue_commented", source: "issue.interaction.reject" } });
    }
    async function goesOn() {
      const before = (await t.runs()).length;
      await wakesByItself();
      return (await t.drain())[before]!;
    }
    /** The same, but Pi ends while it opens the conversation. `during`: before the server starts again. */
    async function crashes(during?: () => Promise<unknown>) {
      const fallen = await falls();
      await during?.();
      await writeFile(t.mode, "ok");
      await serverStartsAgain();
      const next = (await t.runs()).find(run => run.createdAt > fallen.createdAt)!;
      expect(next, "the server's own start").toMatchObject({ status: "succeeded", contextSnapshot: { leavesWaitingMessages: true } });
    }
    async function serverStartsAgain() {
      for (let pass = 0; pass < 3; pass++) {
        await settleUnrecoverableExecutions(t.db, new Date());
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await settle();
      }
    }
    async function falls() {
      await writeFile(t.mode, "exit");
      const fallen = await goesOn();
      expect(fallen).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
      return fallen;
    }
    /** Which of these words each turn was given, in order. */
    const heard = async (...words: string[]) => (await t.inputs()).map(input => [...new Set(input.match(new RegExp(words.join("|"), "g")) ?? [])]).filter(found => found.length);
    /** The person whom each turn that came to its end worked for, after the task's first one. */
    const turnsOf = async () => (await t.runs()).slice(1).filter(run => run.status === "succeeded").map(run => run.responsibleUserId);
    return { ...t, colleague, write, waiting, settle, startFails, noStart, beforeItBegins, pressesRetry, wakesByItself, goesOn, crashes, serverStartsAgain, heard, turnsOf, last, plansAnotherTry, writesInstead, atWork, asks, declines };
  }

  realProcessIt("stays with the person's newer one, out of a colleague's run that has not begun when he writes", async () => {
    const t = await task();
    await t.startFails(SAVED);
    t.edits.holdClaim = true;
    await t.write(t.colleague, COLLEAGUE);
    await t.write(t.owner, NEWER);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "queued", responsibleUserId: t.colleague });
    t.edits.holdClaim = false;
    await t.settle();
    expect(await t.heard(SAVED, COLLEAGUE, NEWER)).toEqual([[COLLEAGUE], [SAVED, NEWER]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("comes with the person's newer one, in a turn of his own, when a colleague writes before that run begins", async () => {
    const t = await task();
    await t.startFails(SAVED);
    await t.beforeItBegins(async () => { await t.write(t.owner, NEWER); await t.write(t.colleague, COLLEAGUE); await t.write(t.colleague, "Check the grey ledger"); });
    await t.settle();
    expect(await t.heard(SAVED, NEWER, COLLEAGUE, "Check the grey ledger")).toEqual([[SAVED, NEWER], [COLLEAGUE, "Check the grey ledger"]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("is in a turn of its author's when a colleague writes before the server's own second try begins", async () => {
    const t = await task();
    t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = undefined; t.edits.holdClaim = true; throw new Error("no room on this machine"); };
    await t.write(t.owner, SAVED);
    await t.drain();
    expect((await t.runs()).slice(1).map(run => run.status)).toEqual(["failed", "queued"]);
    await t.write(t.colleague, COLLEAGUE);
    t.edits.holdClaim = false;
    await t.settle();
    expect(await t.heard(SAVED, COLLEAGUE)).toEqual([[SAVED], [COLLEAGUE]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt.each(["the author presses Retry, and a colleague writes", "a colleague presses Retry, and the author writes"])("stays in its author's turn when %s before that run begins", async who => {
    const t = await task(), authorRetries = who.startsWith("the author");
    await t.startFails(SAVED);
    await t.beforeItBegins(async () => {
      await t.pressesRetry(authorRetries ? t.owner : t.colleague);
      await (authorRetries ? t.write(t.colleague, COLLEAGUE) : t.write(t.owner, NEWER));
    });
    await t.settle();
    const heard = await t.heard(SAVED, COLLEAGUE, NEWER);
    // The turn after a Retry begins a new conversation. It is told what was said and answered before.
    expect(authorRetries ? [heard[0], heard[1]!.includes(COLLEAGUE)] : heard).toEqual(authorRetries ? [[SAVED], true] : [[SAVED, NEWER]]);
    expect(await t.turnsOf()).toEqual(authorRetries ? [t.owner, t.colleague] : [t.colleague, t.owner]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("is given once when its author and a colleague press Retry at the same time", async () => {
    const t = await task();
    await t.startFails(SAVED);
    await Promise.all([t.pressesRetry(t.colleague), t.pressesRetry(t.owner)]);
    await t.settle();
    expect(await t.heard(SAVED)).toEqual([[SAVED]]);
    expect((await t.runs()).find(run => run.status === "succeeded" && (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.length)).toMatchObject({ responsibleUserId: t.owner });
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  /** Who writes what: the newer one of the saved message's author, and the colleague's. */
  type Order = "the author first" | "the colleague first";
  const both = (t: Awaited<ReturnType<typeof task>>, order: Order, own: string) => async () => {
    for (const person of order === "the author first" ? [t.owner, t.colleague] : [t.colleague, t.owner]) await t.write(person, person === t.owner ? own : COLLEAGUE);
  };

  for (const tries of [1, 2]) realProcessIt.each<Order>(["the author first", "the colleague first"])(
    `comes with the person's newer one when both write while the start is failing: %s, ${tries === 1 ? "one failed try" : "two failed tries"}`, async order => {
      const t = await task();
      let calls = 0;
      t.edits.beforeDispatch = async () => {
        calls += 1;
        if (calls === 1) await both(t, order, NEWER)();
        if (calls <= tries) throw new Error("no room on this machine");
      };
      await t.write(t.owner, SAVED);
      await t.settle();
      t.edits.beforeDispatch = undefined;
      expect((await t.heard(SAVED, NEWER, COLLEAGUE)).toSorted((a, b) => b.length - a.length)).toEqual([[SAVED, NEWER], [COLLEAGUE]]);
      expect((await t.turnsOf()).toSorted()).toEqual([t.owner, t.colleague].toSorted());
      // The one who had written first in that line goes first. After a second failed try that is whoever still waits.
      expect((await t.turnsOf())[0]).toBe((order === "the author first") === (tries === 1) ? t.owner : t.colleague);
      expect(await t.waiting()).toEqual([]);
    }, 240_000);

  realProcessIt.each<Order>(["the author first", "the colleague first"])("is saved for each of two persons whose messages the failed start carried: %s", async order => {
    const t = await task();
    await t.noStart(() => t.beforeItBegins(both(t, order, SAVED)));
    expect((await t.waiting()).toSorted(), "both are still owed").toEqual([t.owner, t.colleague].toSorted());
    await t.write(t.owner, NEWER);
    await t.settle();
    expect(await t.heard(SAVED, NEWER, COLLEAGUE)).toEqual([[SAVED, NEWER], [COLLEAGUE]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt.each<Order>(["the author first", "the colleague first"])("comes with the person's newer one when both write while the conversation is being opened, and Pi crashes: %s", async order => {
    const t = await task();
    await writeFile(t.mode, "exit");
    t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = undefined; await both(t, order, NEWER)(); };
    await t.write(t.owner, SAVED);
    await t.drain();
    await writeFile(t.mode, "ok");
    await t.serverStartsAgain();
    expect(await t.heard(SAVED, NEWER, COLLEAGUE)).toEqual([[SAVED, NEWER], [COLLEAGUE]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  for (const crashes of [1, 2]) realProcessIt.each<Order>(["the author first", "the colleague first"])(
    `has a turn of its author's, too, when the start that crashed ${crashes === 1 ? "once" : "twice"} carried the messages of two persons: %s`, async order => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => { starts += 1; await writeFile(t.mode, starts <= crashes ? "exit" : "ok"); };
    await t.beforeItBegins(both(t, order, SAVED));
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen.contextSnapshot?.wakeCommentIds, "one run took both in").toHaveLength(2);
    await t.write(t.owner, NEWER);
    await t.serverStartsAgain();
    // The server's own start goes on for the person whom the fallen one worked for: the one who had written last. When it crashes too, both have
    // their messages back, and the one who had written first goes first.
    const authorFirst = (order === "the author first") === (crashes === 2), turns = [[SAVED, NEWER], [COLLEAGUE]], persons = [t.owner, t.colleague];
    expect(await t.heard(SAVED, NEWER, COLLEAGUE)).toEqual(authorFirst ? turns : turns.toReversed());
    expect(await t.turnsOf()).toEqual(authorFirst ? persons : persons.toReversed());
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt.each<Order>(["the author first", "the colleague first"])("the same when the server's own start crashes too: %s", async order => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => { starts += 1; if (starts === 1) await both(t, order, NEWER)(); await writeFile(t.mode, starts <= 2 ? "exit" : "ok"); };
    await t.write(t.owner, SAVED);
    await t.drain();
    await t.serverStartsAgain();
    expect(starts).toBeGreaterThan(2);
    // The conversation that crashed twice is given up: the second turn is in the new one, and knows the first.
    expect(await t.heard(SAVED, NEWER, COLLEAGUE)).toEqual([[SAVED, NEWER], [COLLEAGUE]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("comes with all that its author had saved with it and before his newer one, one opening after the other, when each has room for one message", async () => {
    const t = await task(), SECOND = "Check the grey ledger", THIRD = "Check the brown ledger";
    await t.noStart(() => t.beforeItBegins(async () => { for (const body of [SAVED, SECOND, THIRD]) await t.write(t.owner, body); }));
    process.env[MESSAGES_IN_AN_OPENING] = "1";
    await t.write(t.owner, NEWER);
    await t.settle(); await t.settle();
    expect(await t.heard(SAVED, SECOND, THIRD, NEWER)).toEqual([[SAVED], [SECOND], [THIRD], [NEWER]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.owner, t.owner, t.owner]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("the same after a crash of the start and of the server's own", async () => {
    const t = await task();
    let starts = 0;
    process.env[MESSAGES_IN_AN_OPENING] = "1";
    t.edits.beforeDispatch = async () => { starts += 1; if (starts === 1) await t.write(t.owner, NEWER); await writeFile(t.mode, starts <= 2 ? "exit" : "ok"); };
    await t.write(t.owner, SAVED);
    await t.drain();
    await t.serverStartsAgain();
    expect(await t.heard(SAVED, NEWER)).toEqual([[SAVED], [NEWER]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  for (const [files, newer, given] of [[2, 2, "whole"], [4, 1, "with as many files as fit"]] as const) realProcessIt(
    `opens the turn that its author's newer message begins, ${given}, when there is no room for both`, async () => {
      const t = await task();
      await t.startFails(SAVED, files);
      process.env[FILES_IN_AN_OPENING] = "3";
      await t.write(t.owner, NEWER, newer);
      await t.settle();
      const inputs = (await t.inputs()).slice(-2);
      expect(inputs.map(input => new Set(input.match(/(violet|green)-\d\.txt/g)?.map(name => name.split("-")[0])))).toEqual([new Set(["violet"]), new Set(["green"])]);
      expect(inputs.map(input => new Set(input.match(/(violet|green)-\d\.txt/g)).size)).toEqual([Math.min(files, 3), newer]);
      // A turn after one with files is told again what was said and answered before it.
      expect((await t.heard(SAVED, NEWER)).map(words => words[0])).toEqual([SAVED, NEWER]);
      expect(await t.turnsOf()).toEqual([t.owner, t.owner]);
      expect(await t.waiting()).toEqual([]);
    }, 240_000);

  realProcessIt("comes whole and in line with another saved one and a newer one, each with files, over as many turns of its author's as they need", async () => {
    const t = await task(), SECOND = "Check the grey ledger", THIRD = "Check the brown ledger";
    await t.startFails(SAVED);
    await t.noStart(() => t.write(t.owner, SECOND, 2));
    process.env[FILES_IN_AN_OPENING] = "2";
    await t.beforeItBegins(async () => { await t.write(t.owner, NEWER, 1); await t.write(t.owner, THIRD); });
    await t.settle(); await t.settle();
    const inputs = (await t.inputs()).slice(-2);
    expect((await t.heard(SAVED, SECOND, NEWER, THIRD))[0], "the last two wait for the next one").toEqual([SAVED, SECOND]);
    expect(inputs[1]).toContain(NEWER);
    expect(inputs[1]).toContain(THIRD);
    expect(inputs.map(input => [...new Set(input.match(/(grey|green)-\d\.txt/g))].toSorted())).toEqual([["grey-0.txt", "grey-1.txt"], ["green-0.txt"]]);
    expect(await t.turnsOf()).toEqual([t.owner, t.owner]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("comes before the person's newer one, too, when a run that begins by itself learns only after its opening is built that it works for him", async () => {
    const t = await task();
    // The colleague was the last one at work here, so the run goes on for him. In the queue it is still the task owner's.
    await t.noStart(() => t.write(t.colleague, SAVED));
    await t.beforeItBegins(async () => { await t.wakesByItself(); await t.write(t.colleague, NEWER); });
    expect((await t.runs()).at(-1)).toMatchObject({ status: "queued", responsibleUserId: t.owner });
    await t.settle();
    expect(await t.heard(SAVED, NEWER)).toEqual([[SAVED, NEWER]]);
    expect(await t.turnsOf()).toEqual([t.colleague, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("begins no turn after another while its author's own start keeps failing", async () => {
    const t = await task();
    await t.startFails(SAVED);
    let starts = 0;
    t.edits.beforeDispatch = async () => { starts += 1; if (starts > 1) throw new Error("no room on this machine"); };
    await t.write(t.colleague, COLLEAGUE);
    await t.settle();
    const runs = (await t.runs()).length;
    await t.settle(); await t.settle();
    expect((await t.runs()).length, "the author's start failed, and the server's own second try").toBe(runs);
    expect(starts).toBe(3);
    expect(await t.waiting()).toEqual([t.owner]);
    t.edits.beforeDispatch = undefined;
    await t.write(t.owner, NEWER);
    await t.settle();
    expect(await t.heard(SAVED, COLLEAGUE, NEWER)).toEqual([[COLLEAGUE], [SAVED, NEWER]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("stays with the person's newer one, out of the run with which a colleague goes on after a pause", async () => {
    const t = await task();
    await t.startFails(SAVED);
    await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    // The board says that the agent is paused, and keeps the message.
    await expect(t.write(t.owner, NEWER)).rejects.toThrow("Agent is not invokable");
    expect(await t.waiting()).toEqual([t.owner, t.owner]);
    await t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));
    await t.write(t.colleague, COLLEAGUE);
    await t.settle();
    expect(await t.heard(SAVED, COLLEAGUE, NEWER)).toEqual([[COLLEAGUE], [SAVED, NEWER]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("opens the server's own start after the crash, once", async () => {
    const t = await task();
    await t.startFails(SAVED);
    await t.crashes();
    expect(await t.heard(SAVED)).toEqual([[SAVED]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("opens it also when an earlier turn had no room for the message, and the turn that follows by itself crashes", async () => {
    const t = await task();
    await t.startFails(SAVED, 2);
    process.env[FILES_IN_AN_OPENING] = "1";
    t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = undefined; await writeFile(t.mode, "exit"); }; };
    expect((await t.goesOn()).status).toBe("succeeded");
    expect(await t.heard(SAVED), "that turn doesn't have it, not in its history either").toEqual([]);
    expect((await t.runs()).at(-1), "its author's own turn follows").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed", responsibleUserId: t.owner });
    await writeFile(t.mode, "ok");
    await t.serverStartsAgain();
    expect(await t.heard(SAVED)).toEqual([[SAVED]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("is given once, and so is what a colleague and the person himself write before the server starts again", async () => {
    const t = await task();
    await t.startFails(SAVED);
    await t.crashes(async () => { await t.write(t.colleague, COLLEAGUE); await t.write(t.owner, NEWER); });
    const turns = await t.heard(SAVED, COLLEAGUE, NEWER);
    expect(turns.flat().toSorted()).toEqual([SAVED, COLLEAGUE, NEWER].toSorted());
    const all = turns.flat();
    expect(all.indexOf(SAVED)).toBeLessThan(all.indexOf(NEWER));
    expect(turns.find(turn => turn.includes(COLLEAGUE)), "in a turn of his own").toEqual([COLLEAGUE]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  /** What is written between the moment when the author's run stands in line and the moment when it begins. */
  const MEANWHILE: [string, ("author" | "colleague")[]][] = [["a colleague writes", ["colleague"]], ["the author writes, and then a colleague", ["author", "colleague"]], ["a colleague writes, and then the author", ["colleague", "author"]]];
  const meanwhile = async (t: Awaited<ReturnType<typeof task>>, writers: ("author" | "colleague")[], write = t.write) => {
    for (const writer of writers) await (writer === "author" ? write(t.owner, NEWER) : write(t.colleague, LATER));
  };
  const own = (writers: ("author" | "colleague")[]) => writers.includes("author") ? [SAVED, NEWER] : [SAVED];

  realProcessIt.each(MEANWHILE)("stays in the turn that the server gives its author after a colleague's, when %s before that one begins", async (_, writers) => {
    const t = await task();
    await t.startFails(SAVED);
    t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = undefined; t.edits.holdClaim = true; };
    await t.write(t.colleague, COLLEAGUE);
    await t.drain();
    // The last saved message is on its way: no request waits for it any more.
    expect(await t.last()).toMatchObject({ status: "queued", responsibleUserId: t.owner });
    expect(await t.waiting()).toEqual([]);
    await meanwhile(t, writers);
    t.edits.holdClaim = false;
    await t.settle();
    expect(await t.heard(SAVED, COLLEAGUE, NEWER, LATER)).toEqual([[COLLEAGUE], own(writers), [LATER]]);
    expect(await t.turnsOf()).toEqual([t.colleague, t.owner, t.colleague]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt.each(MEANWHILE)("has a turn of its author's when %s, and the server had planned another try for later", async (_, writers) => {
    const t = await task();
    await t.plansAnotherTry(SAVED);
    await meanwhile(t, writers, t.writesInstead);
    t.edits.holdClaim = false;
    await t.settle(); await t.settle();
    const heard = await t.heard(SAVED, NEWER, LATER);
    expect(heard.toSorted((a, b) => Number(b.includes(SAVED)) - Number(a.includes(SAVED)))).toEqual([own(writers), [LATER]]);
    expect(await t.turnsOf()).toEqual(heard.map(words => words.includes(SAVED) ? t.owner : t.colleague));
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("stays out of the turn that a colleague's answer to a card begins, when the card remembers it", async () => {
    const t = await task();
    let card = "";
    t.atWork(async () => {
      t.edits.beforeDispatch = async () => { throw new Error("no room on this machine"); };
      // It has a file, so it isn't added to the colleague's turn.
      await t.write(t.owner, SAVED, 1);
      card = await t.asks();
    });
    await t.write(t.colleague, COLLEAGUE);
    await t.settle();
    expect(await t.waiting()).toEqual([t.owner]);
    t.edits.beforeDispatch = undefined;
    await t.declines(t.colleague, card);
    await t.settle();
    const turns = (await t.inputs()).slice(-2);
    expect(turns.map(turn => [turn.includes(ANSWER), turn.includes(SAVED)])).toEqual([[true, false], [expect.any(Boolean), true]]);
    expect(await t.turnsOf()).toEqual([t.colleague, t.colleague, t.owner]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("does not stop the answer to a card that was asked in a turn without room for it", async () => {
    const t = await task();
    await t.noStart(() => t.beforeItBegins(async () => { await t.write(t.owner, SAVED); await t.write(t.owner, NEWER); }));
    process.env[MESSAGES_IN_AN_OPENING] = "1";
    let card = "";
    t.atWork(async () => {
      card = await t.asks();
      // The turn that would bring the rest finds no room on the machine.
      t.edits.beforeDispatch = async () => { throw new Error("no room on this machine"); };
    });
    await t.wakesByItself();
    await t.settle();
    expect(await t.heard(SAVED, NEWER)).toEqual([[SAVED]]);
    expect(await t.waiting()).toEqual([t.owner]);
    t.edits.beforeDispatch = undefined;
    await t.declines(t.colleague, card);
    await t.settle();
    expect((await t.runs()).map(run => run.error).filter(error => error?.includes("continuation_source_context_missing"))).toEqual([]);
    expect((await t.inputs()).filter(turn => turn.includes(ANSWER)).length).toBeGreaterThan(0);
    expect((await t.heard(SAVED, NEWER)).flat().filter(word => word === NEWER).length).toBeGreaterThan(0);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt("has a turn of its author's, too, when a run that gave up waiting for another hands back the messages of two persons", async () => {
    const t = await task(true);
    await t.beforeItBegins(both(t, "the author first", SAVED));
    const run = await t.last(), since = new Date(Date.now() - 20 * 60_000);
    await t.db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: since }).where(and(eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "queued")));
    await t.db.update(heartbeatRuns).set({ status: "running", startedAt: since, updatedAt: since }).where(eq(heartbeatRuns.id, run.id));
    await t.db.transaction(tx => handBackRefusedWaiterMessages(tx as never, { run, issueId: t.issueId }));
    expect((await t.waiting()).toSorted()).toEqual([t.owner, t.colleague].toSorted());
    // No server works on that run any more, so its end releases the task. The first turn closes the task, and the other person's still comes.
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.serverStartsAgain();
    expect((await t.heard(SAVED, COLLEAGUE)).toSorted((a, b) => Number(b.includes(SAVED)) - Number(a.includes(SAVED)))).toEqual([[SAVED], [COLLEAGUE]]);
    expect((await t.turnsOf()).toSorted()).toEqual([t.owner, t.colleague].toSorted());
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

  realProcessIt.each(MEANWHILE)("stays in the turn that begins after a pause, when %s before that one begins", async (_, writers) => {
    const t = await task();
    await t.beforeItBegins(() => t.write(t.owner, SAVED));
    await t.db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, t.agentId));
    await t.heartbeat.cancelActiveForAgent(t.agentId);
    t.edits.holdClaim = true;
    await t.db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, t.agentId));
    await t.heartbeat.resumeDeferredExecutionReceipts({});
    expect(await t.last()).toMatchObject({ status: "queued", responsibleUserId: t.owner });
    await meanwhile(t, writers);
    t.edits.holdClaim = false;
    await t.settle();
    expect(await t.heard(SAVED, NEWER, LATER)).toEqual([own(writers), [LATER]]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);
});
