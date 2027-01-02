// Fork: a comment on a task in review starts a run, and Pi crashes while it opens the saved conversation, before any turn. Nobody heard the
// comment, and after half an hour a card asked a person. Now it goes the ordinary way once more, in the saved conversation, and the task
// stays in review the whole time. Real routes, queue, heartbeat, PostgreSQL, executor and Runner; see the helper for what is a stand-in.
// CASE_RUNS: how often each case with two persons is played. They could end differently from run to run.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, issueRecoveryActions } from "@paperclipai/db";
import { ANSWER, askedPersons, CRASHED, crashScene, crashStage, eachInARunOfTheirOwn, heardOnce, inReviewBothHeard, inReviewHeardOnce, inReviewRefused, inReviewSecondCrash, inReviewSecondPersonAfterwards, OTHER_WORDS, stayedInReview, THIRD_WORDS, times, WORDS, type Person, type Scene } from "../../__tests__/helpers/after-a-pi-crash.fork.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { commentComesBack } from "../../lib/queued-comment-context.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { asksAboutComment } from "./comment-after-crash.fork.js";
import { FRESH_CONTINUATIONS_PER_HOUR } from "../fresh-continuation-fallback.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";

const LIMIT = 900_000, minutes = (count: number) => new Date(Date.now() + count * 60_000);
const monitor = (at: Date) => ({ executionPolicy: { monitor: { nextCheckAt: at.toISOString(), notes: "Look at the March file again", scheduledBy: "assignee" } } });
const again = Array.from({ length: Number(process.env.CASE_RUNS ?? 1) }, (_, n) => n + 1);
const SECOND_WORDS = "The coral ledger is ready";

describeEmbeddedPostgres("a comment on a task in review whose run fell at the opening", () => {
  const { boxIt, open } = crashStage("a sandbox");
  async function review(question = false, change = {}) {
    const s = await crashScene(await open());
    await s.begins("in_review", change, question);
    return s;
  }
  /** One run answers this agent's comment, and it acts for this person. */
  async function heardFor(s: Scene, comment: { id: string }, person: Scene["first"], inTheSaved: boolean) {
    const runs = await s.nextRuns(), [turn, ...more] = await s.newTurns(), story = await s.story();
    expect(runs.map(run => [run.status, run.responsibleUserId === person.id]), story).toEqual([["succeeded", true]]);
    expect([more.length, s.inSaved(turn!), await s.heard(comment, WORDS), s.marked.agentsComment(turn!.text, comment.id)], story).toEqual([0, inTheSaved, 1, true]);
    expect(await askedPersons(s), story).toEqual([]);
    await stayedInReview(s);
  }
  /** The comment is saved again for the `time`-th time, and the server's own workers start its run, as they do in it. Nobody else looks for waiting requests. */
  async function beginsByItself(s: Scene, time: number) {
    const work = createDeliveryWorkCoordinator({ owner: s.db, canRun: () => true, onError: error => { throw error; } });
    const workers = [s.heartbeat.registerDeferredReceiptWork(work, () => true), s.heartbeat.registerRunDispatchWork(work, () => true)];
    try {
      await Promise.all(workers.map(worker => worker.ready));
      s.startsGo();
      const savedAgain = async () => (await s.wakes()).filter(wake => commentComesBack(wake.payload)).length >= time;
      for (let look = 0; look < 40 && !await savedAgain(); look++) {
        await s.later(0.5);
        for (const step of [s.steps.leases, s.steps.files, s.steps.settles]) if (!await savedAgain()) await step();
      }
      await expect.poll(async () => (await s.nextRuns()).length, { timeout: 15_000 }).toBe(time).catch(async error => { throw new Error(`${error.message} ${await s.story()}`); });
    } finally {
      await Promise.all(workers.map(worker => worker.stop()));
      await work.stop();
    }
  }
  /** The comment has a run of its own, which has not begun: the server starts none now. `earlier`: so many came after the crash before it. */
  async function itsRunWaits(s: Scene, earlier = 0) {
    for (let look = 0; look < 20 && (await s.nextRuns()).length <= earlier; look++) {
      s.holdsStarts();
      await s.steps.starts();
      await s.later(0.5);
    }
    s.holdsStarts();
  }

  boxIt("goes before a monitor that falls due at the same moment, and the monitor's check comes too", async () => {
    const s = await review(false, monitor(minutes(30)));
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    const waits = await s.waitsAgain(comment);
    // The server's own look at the monitors, at a time when this one is due.
    await s.stage.letsRunsStart(() => s.heartbeat.tickIssueMonitors(minutes(31)));
    await s.goesOn(12);
    expect(waits, `the comment waits for the agent again: ${await s.story()}`).toBe(true);
    const [next] = await s.nextRuns(), [turn] = await s.newTurns(), story = await s.story();
    expect(next, story).toMatchObject({ status: "succeeded", nativeSessionId: s.session(), contextSnapshot: { wakeCommentIds: [comment.id] } });
    expect(s.inSaved(turn!), "in the saved conversation").toBe(true);
    expect(s.marked.agentsComment(turn!.text, comment.id)).toBe(true);
    await s.actsOnlyFor(next!, s.first);
    await s.goesOn(40);
    const checks = await s.db.select().from(activityLog).where(and(eq(activityLog.entityId, s.issueId), eq(activityLog.action, "issue.monitor_triggered")));
    expect(checks, `the monitor's check is not lost: ${await s.story()}`).toHaveLength(1);
    expect(checks[0]!.createdAt.getTime()).toBeGreaterThanOrEqual((await s.nextRuns())[0]!.startedAt!.getTime());
    for (const run of (await s.nextRuns()).slice(1)) await s.neverGoesOnFromTheFallen(run);
    expect(await s.heard(comment, WORDS), await s.story()).toBe(1);
    await stayedInReview(s);
  }, LIMIT);

  boxIt.each(again)("goes before another person's answer to an open question, which gets a run of its own (%i)", async () => {
    const s = await review(true);
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    const waits = await s.waitsAgain(comment);
    await s.answers(s.second);
    await s.goesOn(12);
    expect(waits, `the comment waits for the agent again: ${await s.story()}`).toBe(true);
    const [next, after, ...more] = await s.nextRuns(), [turn, answered] = await s.newTurns(), story = await s.story();
    expect(next, story).toMatchObject({ status: "succeeded", nativeSessionId: s.session(), contextSnapshot: { wakeCommentIds: [comment.id] } });
    expect(s.inSaved(turn!), "in the saved conversation").toBe(true);
    expect(times(turn!.text, ANSWER), "the answer is not in the comment's turn").toBe(0);
    expect([after?.status, more.length], story).toEqual(["succeeded", 0]);
    expect(times(answered!.text, ANSWER), "the answer is heard").toBeGreaterThan(0);
    // An answer's run acts for the person of the task, whoever answered: so it does without a crash.
    for (const run of [next!, after!]) await s.actsOnlyFor(run, s.first);
    await s.neverGoesOnFromTheFallen(after!);
    expect(await s.heard(comment, WORDS), story).toBe(1);
  }, LIMIT);

  boxIt.each([["an agent's", "agentsComment"], ["a person's", "latestRequest"]] as const)("is heard once in the saved conversation, and the task stays in review: %s", async (_, as) => {
    await inReviewHeardOnce(await crashScene(await open()), as);
  }, LIMIT);

  /** The fallen start's state file is where the last good turn's was, and the Runner that wrote it is out of the server's reach. */
  async function fileInTheWay(as: "agentsComment" | "latestRequest", change = {}) {
    const s = await review(false, change);
    const comment = await s.crashes(() => as === "agentsComment" ? s.colleagueSays(WORDS) : s.says(WORDS), "the Runner is out of reach");
    const left = s.left(), [good] = await s.runs();
    expect(left.stands(), "the fallen start's file is where the last good turn's was").toEqual({ fallen: (await s.fallen()).id, good: good!.id });
    return { s, comment, left, good: await s.savedConversation() };
  }
  /** Nobody can tell any more whose file that is. The next start can't put it aside and asks Pi for nothing. The server has not dealt with that yet. */
  async function refusedAtTheFile(as: "agentsComment" | "latestRequest", change = {}, meanwhile?: (s: Scene) => Promise<unknown>) {
    const all = await fileInTheWay(as, change), { s, left } = all;
    left.damage();
    await meanwhile?.(s);
    const session = await s.savedPointer();
    const refused = await s.untilRun(1, "has ended");
    expect(refused, await s.story()).toMatchObject({ status: "failed", error: expect.stringContaining("runner_remote_authority_archive_failed") });
    expect((await s.newOpens()).map(one => one.event), "Pi was asked for nothing after the crash").toEqual(["resume"]);
    expect(await s.savedPointer(), "which run is the last good one stays as it was").toEqual(session);
    return { ...all, refused };
  }

  /** The comment is heard once in the new conversation, then the second person's words in a run of their own, and nobody is asked. */
  async function newOneFirstThenTheirs(s: Scene, comment: { id: string }, theirs: { id: string }) {
    const [, answered, own, ...more] = await s.nextRuns(), [turn, otherTurn] = await s.newTurns(), story = await s.story();
    expect([answered?.contextSnapshot?.wakeCommentIds, own?.contextSnapshot?.wakeCommentIds], story).toEqual([[comment.id], [theirs.id]]);
    expect([answered?.status, own?.status], story).toEqual(["succeeded", "succeeded"]);
    expect([s.inSaved(turn!), await s.heard(comment, WORDS), await s.heard(theirs, OTHER_WORDS), times(turn!.text, OTHER_WORDS)], story).toEqual([false, 1, 1, 0]);
    expect(times(otherTurn!.text, OTHER_WORDS), story).toBeGreaterThan(0);
    await s.actsOnlyFor(answered!, s.first);
    await s.actsOnlyFor(own!, s.second);
    for (const run of [answered!, own!, ...more]) await s.neverGoesOnFromTheFallen(run, run === answered);
    expect(await askedPersons(s), story).toEqual([]);
    return { answered: answered!, story };
  }

  boxIt("the state file that the fallen start left in the way is put aside, and the saved conversation goes on", async () => {
    const { s, comment, left } = await fileInTheWay("agentsComment");
    await s.goesOn(20);
    expect(left.foundByNextStart()[0], `the next start found it in the way, and no Runner alive: ${await s.story()}`).toEqual({ inTheWay: true, runners: 0 });
    await heardOnce(s, comment, "agentsComment");
    expect(await left.stillThere(), "nothing was deleted").toEqual({ fallen: true, good: true });
    await s.goesOn(60);
    await heardOnce(s, comment, "agentsComment");
    await stayedInReview(s);
  }, LIMIT);

  boxIt("a sandbox that does not show the last good turn's file at first is asked again, and the saved conversation goes on", async () => {
    const { s, comment, left } = await fileInTheWay("agentsComment");
    const asked = s.hidesFilesFor(4_000);
    await s.goesOn(20);
    expect(asked(), "it was looked for more than once").toBeGreaterThan(1);
    await heardOnce(s, comment, "agentsComment");
    expect(await left.stillThere(), "nothing was deleted").toEqual({ fallen: true, good: true });
  }, LIMIT);

  boxIt.each([["an agent's", "agentsComment"], ["a person's", "latestRequest"]] as const)("a state file that can't be told apart: a new conversation begins with the comment, and nobody is asked: %s", async (_, as) => {
    const { s, comment, left, good } = await refusedAtTheFile(as);
    expect(left.foundByNextStart()[0], "it was in the way, and no Runner was alive").toEqual({ inTheWay: true, runners: 0 });
    await s.goesOn(80);
    const [refused, answered, ...more] = await s.nextRuns(), [turn, ...turns] = await s.newTurns(), story = await s.story();
    expect([refused!.status, answered?.status, more.length], story).toEqual(["failed", "succeeded", 0]);
    expect([s.inSaved(turn!), turns.length, await s.heard(comment, WORDS)], story).toEqual([false, 0, 1]);
    expect((await s.newOpens()).map(one => one.event), story).toEqual(["resume", "start"]);
    expect(s.marked[as](turn!.text, comment.id), "still the same request").toBe(true);
    await s.actsOnlyFor(answered!, s.first);
    expect(await left.stillThere(), "nothing was deleted").toEqual({ fallen: true, good: true });
    expect(await s.savedConversation(), "the old conversation's save stands").toEqual(good);
    expect(await askedPersons(s), story).toEqual([]);
    await stayedInReview(s);
  }, LIMIT);

  // As a real server meets it most often: Pi's process ended, its Runner ended in order, and the next start reads that Runner's state while it is prepared.
  boxIt.each([["an agent's", "agentsComment"], ["a person's", "latestRequest"]] as const)("a damaged state file after an ordinary crash: a new conversation begins with the comment, and nobody is asked: %s", async (_, as) => {
    const s = await review(true); // A question is open, as the review itself is on a real server.
    const comment = await s.crashes(() => as === "agentsComment" ? s.colleagueSays(WORDS) : s.says(WORDS)), good = await s.savedConversation();
    const stillThere = await s.stage.damageStateOf!((await s.fallen()).id);
    await s.goesOn(80);
    const [refused, answered, ...more] = await s.nextRuns(), [turn, ...turns] = await s.newTurns(), story = await s.story();
    expect([refused!.status, answered?.status, more.length], story).toEqual(["failed", "succeeded", 0]);
    expect([s.inSaved(turn!), turns.length, await s.heard(comment, WORDS)], story).toEqual([false, 0, 1]);
    expect((await s.newOpens()).map(one => one.event), story).toEqual(["resume", "start"]);
    expect(s.marked[as](turn!.text, comment.id), "still the same request").toBe(true);
    await s.actsOnlyFor(answered!, s.first);
    expect(await stillThere(), "the file was not deleted").toBe(true);
    expect(await s.savedConversation(), "the old conversation's save stands").toEqual(good);
    expect(await askedPersons(s), story).toEqual([]);
    await stayedInReview(s);
  }, LIMIT);

  // That is no damage: the file can be read. The server goes on by its ordinary rule, as it did before there was any way back, and the task leaves review for that time.
  boxIt("a state file that can be read but names nobody is not taken for a damaged one", async () => {
    const s = await review(true);
    const comment = await s.crashes(() => s.says(WORDS));
    const stillThere = await s.stage.damageStateOf!((await s.fallen()).id, text => { const { runId: _, ...rest } = JSON.parse(text) as Record<string, unknown>; return JSON.stringify(rest); });
    await s.goesOn(40);
    const runs = await s.nextRuns(), story = await s.story();
    expect(runs.map(run => [run.status, run.errorCode, run.contextSnapshot?.wakeReason]), story).toEqual([["failed", "native_continuation_requires_reconciliation", "issue_commented"], ["succeeded", null, "issue_recovery_action_restored"]]);
    expect([await s.heard(comment, WORDS), (await askedPersons(s)).length, await s.statuses()], story).toEqual([1, 0, ["blocked", "todo", "in_progress", "in_review"]]);
    expect(await stillThere(), "the file was not deleted").toBe(true);
  }, LIMIT);

  // One record is open on a task at a time. When such a run is released, the card about its comment takes the place of that run's own record, and of no other.
  boxIt("when that new conversation falls too, its card does not take the place of a record about something else", async () => {
    const { s } = await refusedAtTheFile("latestRequest");
    await s.stage.box!.holdNextStart();
    await s.untilRun(2, "is there");
    await expect.poll(async () => { s.drains(); return (await s.newOpens()).map(one => one.event); }, { timeout: 120_000 }).toEqual(["resume", "start"]);
    s.stage.box!.crashPi();
    await s.goesOn(5);
    const fell = (await s.nextRuns())[1]!, open = async () => (await s.holds()).filter(hold => hold.status === "active"), [card, ...more] = await open();
    expect([fell.status, card?.evidence.runId, more.length], await s.story()).toEqual(["failed", fell.id, 0]);
    // As the release asks it, with something else open on the task, and with the record of this run's own files.
    for (const evidence of [{ runId: randomUUID() }, { runId: fell.id, systemRecovery: { state: "running" } }]) {
      await s.db.update(issueRecoveryActions).set({ cause: "workspace_validation_failed", fingerprint: "something-else", evidence }).where(eq(issueRecoveryActions.id, card!.id));
      expect(await asksAboutComment(s.db, fell, s.issueId), "left to the ordinary way, which keeps that record").toBe(false);
      expect((await open()).map(hold => [hold.id, hold.cause]), "it is still open").toEqual([[card!.id, "workspace_validation_failed"]]);
    }
    await s.db.update(issueRecoveryActions).set({ evidence: { runId: fell.id } }).where(eq(issueRecoveryActions.id, card!.id));
    expect(await asksAboutComment(s.db, fell, s.issueId), "its own record gives way to the card").toBe(true);
    expect((await open()).map(hold => [hold.cause, hold.ownerType, hold.evidence.runId])).toEqual([[CRASHED, "board", fell.id]]);
  }, LIMIT);

  boxIt("on a server where nothing else goes on, that new conversation begins by itself as soon as the comment is saved again", async () => {
    const { s, comment } = await refusedAtTheFile("latestRequest");
    await beginsByItself(s, 2);
    await s.goesOn(1);
    const [refused, answered, ...more] = await s.nextRuns(), [turn, ...turns] = await s.newTurns(), story = await s.story();
    expect([refused!.status, answered?.status, more.length], story).toEqual(["failed", "succeeded", 0]);
    expect([s.inSaved(turn!), turns.length, await s.heard(comment, WORDS)], story).toEqual([false, 0, 1]);
    expect(await askedPersons(s), story).toEqual([]);
    await stayedInReview(s);
  }, LIMIT);

  // The file is whole, and the sandbox was only too slow once. That proves no damage, so the saved conversation is not given up for it.
  boxIt("a state file that could not be moved in time is not taken for a damaged one: no new conversation begins, and a person is asked", async () => {
    const { s, comment, left, good } = await fileInTheWay("agentsComment");
    let moves = 0;
    s.stage.box!.provider.answersCommand = args => args[2] === "paperclip-runner-authority-archive" && moves++ === 0 ? { exitCode: 124, timedOut: true } : undefined;
    await s.goesOn(80);
    const runs = await s.nextRuns(), story = await s.story();
    expect([runs.map(run => run.status), (await s.newTurns()).length, await s.heard(comment, WORDS), (await askedPersons(s)).length], story).toEqual([["failed"], 0, 0, 1]);
    expect((await s.newOpens()).map(one => one.event), `no new conversation: ${story}`).toEqual(["resume"]);
    expect(await left.stillThere(), "both files are whole").toEqual({ fallen: true, good: true });
    expect(await s.savedConversation(), "the old conversation's save stands").toEqual(good);
  }, LIMIT);

  // At the limit an hour an agent's comment waits here too. After half an hour a person is asked, and only then does another person's message go on.
  boxIt.each([["alone", false], ["while another person's message waits", true]] as const)("that new conversation waits for the limit an hour, a person is asked after half an hour, and the card stays: %s", async (_, withOther) => {
    const { s, comment, refused } = await refusedAtTheFile("agentsComment");
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    const theirs = withOther ? await s.says(OTHER_WORDS, s.second) : null;
    await s.goesOn(12);
    expect((await s.nextRuns()).map(run => run.id), await s.story()).toEqual([refused.id]);
    expect((await s.holds()).map(hold => (hold.evidence.freshContinuationCheck as { kind?: string } | undefined)?.kind), await s.story()).toContain("backoff");
    expect(await askedPersons(s), "not yet").toEqual([]);
    await s.goesOn(20);
    for (const minutes of [0, 60]) {
      await s.goesOn(minutes);
      const [, own, ...more] = await s.nextRuns();
      expect([(await askedPersons(s)).length, own?.status, more.length, await s.heard(comment, WORDS)], await s.story()).toEqual([1, theirs ? "succeeded" : undefined, 0, 0]);
      if (theirs) expect(await s.heard(theirs, OTHER_WORDS), await s.story()).toBe(1);
      if (theirs) await s.actsOnlyFor(own!, s.second);
    }
    if (theirs) return;
    // The card's Retry works.
    expect((await s.retries(refused.id)).status, "Retry").toBeLessThan(300);
    await s.goesOn(20);
    const [retried, ...others] = (await s.nextRuns()).slice(1), after = await s.story();
    expect([retried?.status, others.length, await askedPersons(s)], after).toEqual(["succeeded", 0, []]);
    expect(times((await s.newTurns())[0]!.text, WORDS), after).toBeGreaterThan(0);
  }, LIMIT);

  boxIt.each([["alone", false], ...again.map(n => [`while another person's message waits (${n})`, true] as const)] as const)("when that new conversation falls too, no further run brings the comment, and its card stays: %s", async (_, withOther) => {
    const { s, comment } = await refusedAtTheFile("latestRequest");
    const theirs = withOther ? await s.says(OTHER_WORDS, s.second) : null;
    await s.stage.box!.holdNextStart();
    await s.untilRun(2, "is there");
    await expect.poll(async () => { s.drains(); return (await s.newOpens()).map(one => one.event); }, { timeout: 120_000 }).toEqual(["resume", "start"])
      .catch(async error => { throw new Error(`the new conversation: ${await s.story()}`, { cause: error }); });
    s.stage.box!.crashPi();
    await s.goesOn(80);
    const [refused, fell, ...more] = await s.nextRuns(), story = await s.story();
    expect([refused!.status, fell?.status, more.map(run => run.status)], story).toEqual(["failed", "failed", theirs ? ["succeeded"] : []]);
    expect(await s.heard(comment, WORDS), story).toBe(0);
    expect(await askedPersons(s), story).toHaveLength(1);
    expect((await s.holds()).filter(hold => hold.status === "active").map(hold => hold.evidence.runId), `the card is the fallen run's: ${story}`).toEqual([fell!.id]);
    await stayedInReview(s);
    if (theirs) {
      expect(await s.heard(theirs, OTHER_WORDS), story).toBe(1);
      await s.actsOnlyFor(more[0]!, s.second);
    } else {
      // The card's Retry works, as after any second crash.
      expect((await s.retries(fell!.id)).status, "Retry").toBeLessThan(300);
      await s.goesOn(20);
      const [retried, ...others] = (await s.nextRuns()).slice(2), after = await s.story();
      expect([retried?.status, others.length, await askedPersons(s)], after).toEqual(["succeeded", 0, []]);
      expect(times((await s.newTurns())[0]!.text, WORDS), after).toBeGreaterThan(0);
    }
  }, LIMIT);

  boxIt.each(again.flatMap(n => [[`right after the refused run (${n})`, false], [`when the comment waits again (${n})`, true]] as const))("another person who writes before that new conversation begins gets a run of their own, and a monitor waits too: %s", async (_, waits) => {
    const { s, comment } = await refusedAtTheFile("latestRequest", monitor(minutes(30)));
    if (waits) expect(await s.waitsAgain(comment), await s.story()).toBe(true);
    const theirs = await s.says(OTHER_WORDS, s.second);
    await s.stage.letsRunsStart(() => s.heartbeat.tickIssueMonitors(minutes(31)));
    await s.goesOn(50);
    const { answered, story } = await newOneFirstThenTheirs(s, comment, theirs);
    const checks = await s.db.select().from(activityLog).where(and(eq(activityLog.entityId, s.issueId), eq(activityLog.action, "issue.monitor_triggered")));
    expect(checks, `the monitor's check is not lost: ${story}`).toHaveLength(1);
    expect(checks[0]!.createdAt.getTime()).toBeGreaterThanOrEqual(answered.startedAt!.getTime());
  }, LIMIT);

  // Neither the comment nor what another person writes to the paused agent gets lost. Minutes: how long the pause lasts.
  boxIt.each([["right after the refused run", 25], ["when the comment waits again", 40], ["when its new run waits", 40]] as const)("the agent is paused %s, and that new conversation begins once it goes on (%i minutes)", async (when, length) => {
    const { s, comment } = await refusedAtTheFile("latestRequest");
    if (when !== "right after the refused run") expect(await s.waitsAgain(comment), await s.story()).toBe(true);
    if (when === "when its new run waits") await itsRunWaits(s, 1);
    expect((await s.nextRuns()).map(run => run.status), await s.story()).toEqual(when === "when its new run waits" ? ["failed", "queued"] : ["failed"]);
    await s.pauses();
    const theirs = await s.says(OTHER_WORDS, s.second);
    await s.goesOn(length);
    expect((await s.newTurns()).length, `nothing while the agent is paused: ${await s.story()}`).toBe(0);
    await s.resumes();
    await s.goesOn(20);
    await newOneFirstThenTheirs(s, comment, theirs);
    await stayedInReview(s);
  }, LIMIT);

  // The half hour counts from the end of the pause, and nobody is asked before that.
  boxIt("a pause of 42 minutes right after the refused run loses nothing and asks nobody, also when another person writes meanwhile", async () => {
    const s = await review(true);
    const comment = await s.crashes(() => s.says(WORDS));
    await s.stage.damageStateOf!((await s.fallen()).id, () => "");
    expect((await s.untilRun(1, "has ended")).errorCode, await s.story()).toBe("native_checkpoint_resume_refused");
    await s.pauses();
    const theirs = await s.says(OTHER_WORDS, s.second);
    await s.goesOn(42);
    expect([(await s.newTurns()).length, (await askedPersons(s)).length], `while the agent is paused: ${await s.story()}`).toEqual([0, 0]);
    await s.resumes();
    await s.goesOn(25);
    await newOneFirstThenTheirs(s, comment, theirs);
    await stayedInReview(s);
  }, LIMIT);

  boxIt.each([["presses Stop", "right after the refused run"], ["presses Stop", "when the comment waits again"], ["sets the task to blocked", "right after the refused run"],
    ["sets the task to blocked", "when the comment waits again"]] as const)("no new conversation begins after a person %s %s", async (what, when) => {
    const { s, comment, refused } = await refusedAtTheFile("agentsComment");
    if (when === "when the comment waits again") expect(await s.waitsAgain(comment), await s.story()).toBe(true);
    if (what === "presses Stop") expect((await s.stops(refused.id)).status).toBeLessThan(300);
    else await s.sets({ status: "blocked", unblockDescriptor: { owner: { userId: s.first.id }, action: "Close the month first." } });
    await s.goesOn(60);
    expect((await s.nextRuns()).filter(run => run.startedAt).map(run => run.id), await s.story()).toEqual([refused.id]);
    expect((await s.newTurns()).length).toBe(0);
    expect((await s.task()).status, await s.story()).toBe(what === "presses Stop" ? "in_review" : "blocked");
    if (what === "presses Stop" || when === "right after the refused run") return;
    // The comment is not lost: it is heard once the person opens the task again.
    await s.sets({ status: "in_review" });
    await s.goesOn(60);
    expect(await s.heard(comment, WORDS), await s.story()).toBe(1);
  }, LIMIT);

  // An agent's comment goes on for the person for whom the task went on last, and that need not be the one who answers for the task.
  boxIt("an agent's comment goes on in the conversation of the person who had the last turn, as it does without a crash", async () => {
    const s = await crashScene(await open());
    await s.begins("in_review", {}, false, s.second);
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    expect((await s.fallen()).responsibleUserId, "the run that fell").toBe(s.second.id);
    await s.goesOn(12);
    await heardFor(s, comment, s.second, true);
  }, LIMIT);

  // Another agent works on the same task for somebody else meanwhile, and from then on an agent's comment goes on for that person.
  boxIt("the first person's conversation is not opened for somebody else, for whom the task went on meanwhile", async () => {
    const s = await review();
    const comment = await s.crashes(() => s.colleagueSays(WORDS)), good = await s.savedConversation();
    await s.goesOnFor(s.second);
    await s.goesOn(12);
    await heardFor(s, comment, s.second, false);
    expect(await s.savedConversation(), "the first person's own conversation stands, untouched").toEqual(good);
  }, LIMIT);

  // Six times an hour the server goes on with a task by itself. Only a person does not wait for that limit, and only for their own words.
  boxIt.each([["an agent's comment waits for it, a second person waits too", false, true], ["an agent's comment waits for it, and nobody else", false, false], ["a person's comment does not wait for it", true, false]] as const)("the limit an hour: %s", async (_, byPerson, waits) => {
    const s = await review();
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    const comment = await s.crashes(() => byPerson ? s.says(WORDS) : s.colleagueSays(WORDS));
    const theirs = waits ? await s.says(OTHER_WORDS, s.second) : null;
    await s.goesOn(12);
    if (byPerson) return void await heardOnce(s, comment, "latestRequest");
    expect((await s.nextRuns()).length, await s.story()).toBe(0);
    expect((await s.holds()).map(hold => (hold.evidence.freshContinuationCheck as { kind?: string } | undefined)?.kind), await s.story()).toContain("backoff");
    await s.goesOn(20);
    // As before: a person is asked after half an hour, and does not have to wait for the end of the hour.
    if (!waits) expect([(await askedPersons(s)).length, (await s.nextRuns()).length, (await s.task()).status], await s.story()).toEqual([1, 0, "blocked"]);
    await s.goesOn(60);
    const [other, ...more] = await s.nextRuns(), [turn] = await s.newTurns(), story = await s.story();
    if (!theirs) return void expect([(await askedPersons(s)).length, other], story).toEqual([1, undefined]);
    // The person who waits is answered once a person has been asked about the agent's comment, and that card stays. Their turn has the comment in the task's history.
    expect(await askedPersons(s), story).toHaveLength(1);
    expect([other?.status, other?.responsibleUserId, more.length], story).toEqual(["succeeded", s.second.id, 0]);
    expect([await s.heard(theirs, OTHER_WORDS), times(turn!.text, WORDS) > 0], story).toEqual([1, true]);
  }, LIMIT);

  boxIt.each([["an agent's", false], ["a person's", true]] as const)("on a server where nothing else goes on, its run begins by itself as soon as the comment is saved again: %s", async (_, byPerson) => {
    const s = await review();
    const comment = await s.crashes(() => byPerson ? s.says(WORDS) : s.colleagueSays(WORDS));
    await beginsByItself(s, 1);
    await s.goesOn(1);
    await heardOnce(s, comment, byPerson ? "latestRequest" : "agentsComment");
    await stayedInReview(s);
  }, LIMIT);

  boxIt("a second person who writes when the half hour is over, before the server has asked anybody, waits for that: the card comes, and stays beside their run", async () => {
    const s = await review();
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    const mine = await s.crashes(() => s.colleagueSays(WORDS));
    await s.goesOn(12);
    expect((await s.nextRuns()).length, await s.story()).toBe(0);
    const crash = (await s.holds()).find(hold => hold.cause === CRASHED)!;
    await s.later((crash.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS - Date.now()) / 60_000 + 0.05);
    // The server's own workers start the run; the one that asks a person comes a moment later.
    const work = createDeliveryWorkCoordinator({ owner: s.db, canRun: () => true, onError: error => { throw error; } });
    const workers = [s.heartbeat.registerDeferredReceiptWork(work, () => true), s.heartbeat.registerRunDispatchWork(work, () => true)];
    try {
      await Promise.all(workers.map(worker => worker.ready));
      s.startsGo();
      const theirs = await s.says(OTHER_WORDS, s.second);
      await new Promise(resolve => setTimeout(resolve, 5_000));
      expect([(await s.nextRuns()).length, (await askedPersons(s)).length], `nobody goes before that decision: ${await s.story()}`).toEqual([0, 0]);
      await s.steps.settles();
      expect(await askedPersons(s), await s.story()).toHaveLength(1);
      await expect.poll(async () => (await s.nextRuns()).map(run => run.status), { timeout: 60_000 }).toEqual(["succeeded"]).catch(async error => { throw new Error(`${error.message} ${await s.story()}`); });
      expect([await s.heard(theirs, OTHER_WORDS), await s.heard(mine, WORDS)], await s.story()).toEqual([1, 0]);
    } finally {
      await Promise.all(workers.map(worker => worker.stop()));
      await work.stop();
    }
    await s.goesOn(40);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], `the card stays: ${await s.story()}`).toEqual([1, 1]);
    await s.actsOnlyFor((await s.nextRuns())[0]!, s.second);
  }, LIMIT);

  // The half hour counts from the end of the pause. Nobody is asked while the agent is paused, because nothing could be done about it.
  boxIt.each([["an agent's", false, false, false], ["a person's", true, false, false], ["an agent's, and a second person writes meanwhile", false, true, false],
    ["an agent's, and it is the company's pause", false, false, true]] as const)("a pause of more than an hour right after the crash loses nothing and asks nobody: %s", async (_, byPerson, second, company) => {
    const s = await review();
    const mine = await s.crashes(() => byPerson ? s.says(WORDS) : s.colleagueSays(WORDS));
    await (company ? s.companyIs("paused") : s.pauses());
    const theirs = second ? await s.says(OTHER_WORDS, s.second) : null;
    await s.goesOn(75);
    expect([(await s.newTurns()).length, (await askedPersons(s)).length], `while the agent is paused: ${await s.story()}`).toEqual([0, 0]);
    await (company ? s.companyIs("active") : s.resumes());
    await s.goesOn(25);
    if (theirs) await eachInARunOfTheirOwn(s, mine, theirs); else await heardOnce(s, mine, byPerson ? "latestRequest" : "agentsComment");
    expect(await askedPersons(s), await s.story()).toEqual([]);
    await stayedInReview(s);
  }, LIMIT);

  boxIt("an open question does not hide that the agent is paused: nothing is settled before it goes on", async () => {
    const s = await review(true);
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    await s.pauses();
    await s.goesOn(12);
    const crash = (await s.holds()).find(hold => hold.cause === CRASHED)!, story = await s.story();
    expect([crash.status, crash.ownerType, (crash.evidence.freshContinuationCheck as { reason?: string } | undefined)?.reason], story).toEqual(["active", "system", "agent_not_available"]);
    expect((await s.wakes()).some(wake => commentComesBack(wake.payload)), story).toBe(false);
    await s.resumes();
    await s.goesOn(12);
    await heardOnce(s, comment, "agentsComment");
    expect((await s.questions()).map(one => one.status), "the question is still open").toContain("pending");
    await stayedInReview(s);
  }, LIMIT);

  boxIt("is heard while a question to a person stays open", async () => {
    const s = await review(true), [asked] = await s.questions();
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    await s.goesOn(15);
    await heardOnce(s, comment, "agentsComment");
    const { updatedAt: _, createdAt: __, ...before } = asked!, now = (await s.questions()).find(one => one.id === asked!.id)!;
    expect(now, "the question is open and unchanged").toMatchObject({ ...before, status: "pending" });
    await stayedInReview(s);
  }, LIMIT);

  boxIt.each([["the agent", "its own", ""], ["the person", "its own", ""], ["the agent", "a second", ""], ["the agent", "its own", ", at the limit an hour"]] as const)("an agent's comment and a person's that one run carried are each heard once: %s wrote first, %s person%s", async (first, person, limit) => {
    const s = await review();
    if (limit) await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    await inReviewBothHeard(s, first, person === "a second" ? s.second : s.first);
  }, LIMIT);

  type Writer = "a person" | "a second person" | "an agent" | "another agent";
  /** The limit an hour is reached, and one run carries these writers' comments, in this order, and falls. */
  async function fallsAtTheLimit(s: Scene, writers: readonly Writer[]) {
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    const said: { writer: Writer; id: string; words: string }[] = [];
    await s.crashes(async () => {
      s.holdsStarts();
      for (const writer of writers) {
        const words = writer === "an agent" ? WORDS : writer === "another agent" ? THIRD_WORDS : writer === "a person" ? OTHER_WORDS : SECOND_WORDS;
        const comment = writer === "an agent" ? await s.colleagueSays(words) : writer === "another agent" ? await s.colleagueSays(words, s.first, " too")
          : await s.says(words, writer === "a person" ? s.first : s.second);
        said.push({ writer, id: comment.id, words });
      }
      s.startsGo();
      return said[0]!;
    });
    expect((await s.fallen()).contextSnapshot?.wakeCommentIds, "the fallen run carried them all").toEqual(said.map(one => one.id));
    return said;
  }
  /** One run for each person answers, and between them each comment wakes one of them, once. An hour later nothing has come after them. */
  async function heardInThePersonsRuns(s: Scene, said: Awaited<ReturnType<typeof fallsAtTheLimit>>, persons: Person[]) {
    await s.goesOn(12);
    const runs = await s.nextRuns(), turns = await s.newTurns(), story = await s.story();
    expect(runs.map(run => [run.status, run.responsibleUserId]), story).toEqual(persons.map(person => ["succeeded", person.id]));
    for (const [place, run] of runs.entries()) await s.answersFor(run, persons[place]!);
    for (const one of said) {
      const woken = runs.flatMap((run, place) => (run.contextSnapshot?.wakeCommentIds as string[]).includes(one.id) ? [place] : []);
      expect(woken, `${one.writer}: ${story}`).toHaveLength(1);
      expect(turns[woken[0]!]!.text, `${one.writer}: ${story}`).toContain(one.words);
      // With one turn for all of them, each is also marked in it as a request to answer.
      if (runs.length === 1) expect(await s.heard(one, one.words), `${one.writer}: ${story}`).toBe(1);
    }
    await s.goesOn(75);
    expect((await s.nextRuns()).length, `nothing an hour later: ${await s.story()}`).toBe(runs.length);
    expect(await askedPersons(s), await s.story()).toEqual([]);
    await stayedInReview(s);
  }

  // A person does not wait for the limit an hour, and an agent's comment does not pass it because a person's came back with it.
  boxIt.each([["a person, an agent", ["a person", "an agent"]], ["a person, two agents", ["a person", "an agent", "another agent"]],
    ["two agents, a person", ["an agent", "another agent", "a person"]]] as const)("at the limit an hour one run hears the person and the agents: %s", async (_, writers) => {
    const s = await review();
    await heardInThePersonsRuns(s, await fallsAtTheLimit(s, writers), [s.first]);
  }, LIMIT);

  boxIt("at the limit an hour each person gets a run, and no agent gets one of its own", async () => {
    const s = await review();
    const said = await fallsAtTheLimit(s, ["an agent", "a person", "a second person"]);
    await heardInThePersonsRuns(s, said, [s.first, s.second]);
    // The agent's goes with the person for whom the fallen run acted: the second one, who wrote last.
    expect((await s.nextRuns())[1]!.contextSnapshot?.wakeCommentIds, await s.story()).toEqual([said[0]!.id, said[2]!.id]);
  }, LIMIT);

  // The pause stops what waits for the agent, and after it only what is still owed is sent again.
  boxIt.each([["before its run is there", false], ["when its run waits", true]] as const)("at the limit an hour the agent is paused while both wait again, and each is heard once after that: %s", async (_, runWaits) => {
    const s = await review();
    const said = await fallsAtTheLimit(s, ["an agent", "a person"]);
    expect(await s.waitsAgain(said[1]!), await s.story()).toBe(true);
    if (runWaits) await itsRunWaits(s);
    await s.pauses();
    await s.goesOn(40);
    expect((await s.newTurns()).length, `nothing while the agent is paused: ${await s.story()}`).toBe(0);
    await s.resumes();
    await heardInThePersonsRuns(s, said, [s.first]);
  }, LIMIT);

  boxIt("at the limit an hour a second crash asks a person, and no further run starts for either comment", async () => {
    const s = await review();
    const said = await fallsAtTheLimit(s, ["a person", "an agent"]);
    await s.stage.crashNextOpening();
    await s.goesOn(12, async () => (await s.nextRuns()).some(run => run.status === "failed"));
    await s.pass();
    expect(await askedPersons(s), `at once: ${await s.story()}`).toHaveLength(1);
    await s.goesOn(75);
    expect((await s.nextRuns()).map(run => run.errorCode), await s.story()).toEqual([CRASHED]);
    expect(await askedPersons(s), "the card stays").toHaveLength(1);
    for (const one of said) expect(await s.heard(one, one.words), one.writer).toBe(0);
  }, LIMIT);

  boxIt.each([["right after the crash", false], ["when both wait again", true]] as const)("at the limit an hour a person's Stop %s starts nothing, for their comment or the agent's", async (_, late) => {
    const s = await review();
    const said = await fallsAtTheLimit(s, ["an agent", "a person"]);
    if (late) expect(await s.waitsAgain(said[1]!), await s.story()).toBe(true);
    expect((await s.stops((await s.fallen()).id)).status).toBeLessThan(300);
    await s.goesOn(75);
    expect([(await s.nextRuns()).filter(run => run.startedAt).length, (await s.newTurns()).length], await s.story()).toEqual([0, 0]);
    expect((await s.task()).status).toBe("in_review");
    expect((await s.wakes()).filter(wake => wake.status === "deferred_issue_execution"), "and nothing of it is left waiting").toEqual([]);
  }, LIMIT);

  boxIt("an agent's comment that came back behind its own person's is heard once, also when it is put into that person's running turn", async () => {
    const s = await review();
    await inReviewBothHeard(s, "the person", s.first, async () => {
      await s.stage.box!.hold("answer");
      await expect.poll(async () => {
        if (!(await s.nextRuns()).length) { await s.pass(); await s.later(0.5); }
        return (await s.newTurns()).length;
      }, { timeout: 240_000 }).toBe(1);
      await s.offersWhatWaits();
      expect(await s.putIntoATurn(WORDS), "the agent's words are in the running turn").toBe(1);
      await s.stage.box!.release("answer");
    });
    expect((await s.nextRuns()).length, "and need no run of their own").toBe(1);
  }, LIMIT);

  boxIt.each(again)("two writers whose comments the run carried are each heard once, in a run for each (%i)", async () => {
    const s = await review();
    let theirs = { id: "" };
    // Both write before the agent has a free place.
    const mine = await s.crashes(async () => {
      s.holdsStarts();
      const first = await s.says(WORDS);
      theirs = await s.says(OTHER_WORDS, s.second);
      s.startsGo();
      return first;
    });
    const fallen = (await s.fallen()).contextSnapshot?.wakeCommentIds;
    await s.goesOn(20);
    expect(fallen, "the fallen run carried both").toEqual([mine.id, theirs.id]);
    const runs = await s.nextRuns(), turns = await s.newTurns(), story = await s.story();
    expect(runs.map(run => run.status), story).toEqual(["succeeded", "succeeded"]);
    expect([await s.heard(mine, WORDS), await s.heard(theirs, OTHER_WORDS)], story).toEqual([1, 1]);
    for (const [run, comment, person] of [[runs[0]!, mine, s.first], [runs[1]!, theirs, s.second]] as const) {
      expect(run.contextSnapshot?.wakeCommentIds, story).toEqual([comment.id]);
      await s.actsOnlyFor(run, person);
    }
    // The fallen run acted for the second person, who wrote last. So the first one doesn't take its conversation further.
    expect((await s.fallen()).responsibleUserId).toBe(s.second.id);
    await s.neverGoesOnFromTheFallen(runs[0]!, true);
    expect(await askedPersons(s), story).toEqual([]);
    await stayedInReview(s);
  }, LIMIT);

  boxIt.each([["an agent's", false], ["a person's", true]] as const)("a second crash asks a person at once, and no third run starts: %s", async (_, byPerson) => {
    await inReviewSecondCrash(await review(), byPerson);
  }, LIMIT);

  boxIt("a run that a monitor's check had asked for, and that took the comment along, brings nothing back, and a person is asked", async () => {
    const s = await review(false, monitor(minutes(30)));
    await s.crashes(async () => {
      s.holdsStarts();
      await s.heartbeat.tickIssueMonitors(minutes(31));
      const comment = await s.says(WORDS);
      s.startsGo();
      return comment;
    });
    expect((await s.wakes()).filter(wake => wake.runId !== null).map(wake => wake.requestedByActorType), "the fallen run brought both").toEqual(expect.arrayContaining(["system", "user"]));
    await s.goesOn(40);
    expect((await s.nextRuns()).length, await s.story()).toBe(0);
    expect(await askedPersons(s), await s.story()).toHaveLength(1);
  }, LIMIT);

  // The stand-in for Pi can't fall with this record once a turn has begun. So the turn's first event is written beside it here.
  boxIt("a crash after a turn had begun brings nothing back, and a person is asked", async () => {
    const s = await review();
    await s.crashes(() => s.says(WORDS));
    await s.aTurnHadBegun((await s.fallen()).id);
    await s.goesOn(29);
    expect(await askedPersons(s), "not yet").toEqual([]);
    await s.goesOn(10);
    expect((await s.nextRuns()).length, await s.story()).toBe(0);
    expect(await askedPersons(s), await s.story()).toHaveLength(1);
  }, LIMIT);

  boxIt("a turn that Pi's end cuts off is followed as before, and never from the saved conversation's proof", async () => {
    const s = await review();
    await s.stage.box!.holdNextTurn();
    await s.says(WORDS);
    await expect.poll(async () => { s.drains(); return (await s.newTurns()).length; }, { timeout: 90_000 }).toBe(1);
    s.stage.box!.crashPi();
    await s.goesOn(40);
    const all = await s.runs(), story = await s.story();
    expect(all.some(run => run.contextSnapshot?.requireSameSession === true), story).toBe(false);
    expect((await s.wakes()).some(wake => wake.idempotencyKey?.startsWith("comment-after-crash:")), story).toBe(false);
  }, LIMIT);

  boxIt("waits while the agent is paused, and is heard after that without a card", async () => {
    const s = await review();
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    await s.pauses();
    await s.goesOn(20);
    expect((await s.nextRuns()).length, `nothing while the agent is paused: ${await s.story()}`).toBe(0);
    await s.resumes();
    await s.goesOn(15);
    await heardOnce(s, comment, "agentsComment");
    await stayedInReview(s);
  }, LIMIT);

  // The pause comes once the server has dealt with the crash. It stops what waits for the agent, and this comment must not be lost by that.
  boxIt.each([["an agent's", "agentsComment", "before its run is there"], ["an agent's", "agentsComment", "when its run waits"], ["a person's", "latestRequest", "before its run is there"],
    ["a person's", "latestRequest", "when its run waits"]] as const)("the agent is paused while the comment waits again, and it is heard once after that: %s, %s", async (_, as, when) => {
    const s = await review();
    const comment = await s.crashes(() => as === "agentsComment" ? s.colleagueSays(WORDS) : s.says(WORDS));
    expect(await s.waitsAgain(comment), await s.story()).toBe(true);
    if (when === "when its run waits") await itsRunWaits(s);
    expect((await s.nextRuns()).map(run => run.status), await s.story()).toEqual(when === "when its run waits" ? ["queued"] : []);
    await s.pauses();
    await s.goesOn(40);
    expect((await s.newTurns()).length, `nothing while the agent is paused: ${await s.story()}`).toBe(0);
    await s.resumes();
    await s.goesOn(15);
    await heardOnce(s, comment, as);
    await stayedInReview(s);
    expect(await askedPersons(s), await s.story()).toEqual([]);
  }, LIMIT);

  // Who writes to the paused agent waits for the lifted pause. The first person's comment still goes first, and nobody's is lost.
  boxIt.each([["right after the crash", 25], ["when the comment waits again", 40]] as const)("the agent is paused %s, and a second person writes meanwhile: each is heard once, in a run of their own (%i minutes)", async (when, length) => {
    const s = await review();
    const mine = await s.crashes(() => s.says(WORDS));
    if (when !== "right after the crash") expect(await s.waitsAgain(mine), await s.story()).toBe(true);
    await s.pauses();
    const theirs = await s.says(OTHER_WORDS, s.second);
    await s.goesOn(length);
    expect((await s.newTurns()).length, `nothing while the agent is paused: ${await s.story()}`).toBe(0);
    await s.resumes();
    await s.goesOn(20);
    await eachInARunOfTheirOwn(s, mine, theirs);
    await stayedInReview(s);
    expect(await askedPersons(s), await s.story()).toEqual([]);
  }, LIMIT);

  boxIt.each([
    ["the agent has a model of another provider", (s: Scene) => s.otherProvider(), "first"],
    ["the server has another set of tools", (s: Scene) => s.otherTools(), "first"],
    ["the agent has another AI account", (s: Scene) => s.usesAccount("Second"), "first"],
    ["the task has another person", (s: Scene) => s.goesToAnotherPerson(), "second"],
  ] as const)("begins a new conversation when the server refuses the saved one: %s", async (what, change, person) => {
    const s = await crashScene(await open());
    if (what.includes("account")) await s.usesAccount("First");
    await s.begins("in_review");
    await inReviewRefused(s, change, s[person]);
  }, LIMIT);

  // On a task in progress nothing is different: the server goes on in the saved conversation once by itself, and when it refuses that, a person is asked.
  boxIt.each([
    ["the agent has a model of another provider", (s: Scene) => s.otherProvider(), false],
    ["the server has another set of tools", (s: Scene) => s.otherTools(), false],
    ["the agent has another AI account", (s: Scene) => s.usesAccount("Second"), false],
    ["the task has another person", (s: Scene) => s.goesToAnotherPerson(), true],
  ] as const)("a task in progress goes on as before: %s", async (what, change, goesOn) => {
    const s = await crashScene(await open());
    if (what.includes("account")) await s.usesAccount("First");
    await s.begins("in_progress");
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    await change(s);
    await s.goesOn(40);
    const runs = await s.nextRuns(), story = await s.story();
    expect(runs.map(run => run.errorCode ?? run.status), story).toEqual([goesOn ? "succeeded" : "native_checkpoint_resume_refused"]);
    expect([(await askedPersons(s)).length, (await s.task()).status], story).toEqual(goesOn ? [0, "done"] : [1, "blocked"]);
    expect((await s.newOpens()).map(one => one.event), "no new conversation").toEqual(goesOn ? ["resume", "resume"] : ["resume"]);
    expect(await s.heard(comment, WORDS), story).toBe(goesOn ? 1 : 0);
  }, LIMIT);

  boxIt.each(again)("a second person who writes while Pi opens the conversation gets a run of their own after it (%i)", async () => {
    const s = await review();
    let theirs = { id: "" };
    const mine = await s.crashes(() => s.says(WORDS), async () => { theirs = await s.says(OTHER_WORDS, s.second); });
    await s.goesOn(20);
    await eachInARunOfTheirOwn(s, mine, theirs);
    await stayedInReview(s);
  }, LIMIT);

  boxIt.each(again)("a second person who writes after the crash gets a run of their own after it (%i)", async () => {
    await inReviewSecondPersonAfterwards(await crashScene(await open()));
  }, LIMIT);

  boxIt.each(again)("a second person who writes while its turn works gets a run of their own after it (%i)", async () => {
    const s = await review();
    const mine = await s.crashes(() => s.says(WORDS));
    await s.stage.box!.hold("answer");
    await expect.poll(async () => {
      if (!(await s.nextRuns()).length) { await s.pass(); await s.later(0.5); }
      return (await s.newTurns()).length;
    }, { timeout: 240_000 }).toBe(1);
    const theirs = await s.says(OTHER_WORDS, s.second);
    // The server offers what waits to the running turn by itself, at each step of it. It does so here.
    await s.offersWhatWaits();
    expect((await s.stage.steers()).length, "nothing was put into the first person's turn").toBe(0);
    await s.stage.box!.release("answer");
    await s.goesOn(12);
    await eachInARunOfTheirOwn(s, mine, theirs);
    await stayedInReview(s);
  }, LIMIT);

  boxIt.each(again)("after a second crash a second person still gets their run, and the first one's card stays (%i)", async () => {
    const s = await review();
    const mine = await s.crashes(() => s.says(WORDS)), theirs = await s.says(OTHER_WORDS, s.second);
    await s.stage.crashNextOpening();
    await s.untilRun(1, "has ended");
    await s.stage.box!.hold("answer");
    await s.untilRun(2, "is there");
    await expect.poll(async () => { s.drains(); return (await s.newTurns()).length; }, { timeout: 120_000 }).toBe(1);
    // The server looks at its cards while the second person's turn works.
    await s.steps.starts();
    expect(await askedPersons(s), `while the turn works: ${await s.story()}`).toHaveLength(1);
    await s.stage.box!.release("answer");
    await s.goesOn(75);
    const [fell, own, ...more] = await s.nextRuns(), story = await s.story();
    expect([fell?.errorCode, own?.status, more.length], story).toEqual([CRASHED, "succeeded", 0]);
    expect([await s.heard(mine, WORDS), await s.heard(theirs, OTHER_WORDS)], story).toEqual([0, 1]);
    await s.actsOnlyFor(own!, s.second);
    await s.neverGoesOnFromTheFallen(own!);
    expect(await askedPersons(s), story).toHaveLength(1);
  }, LIMIT);

  boxIt.each([["presses Stop", "right after the crash"], ["presses Stop", "when the comment waits again"], ["sets the task to blocked", "right after the crash"],
    ["sets the task to blocked", "when the comment waits again"]] as const)("starts nothing after a person %s %s", async (what, when) => {
    const s = await review();
    const comment = await s.crashes(() => s.says(WORDS));
    if (when !== "right after the crash") await s.waitsAgain(comment);
    if (what === "presses Stop") expect((await s.stops((await s.fallen()).id)).status).toBeLessThan(300);
    else await s.sets({ status: "blocked", unblockDescriptor: { owner: { userId: s.first.id }, action: "Close the month first." } });
    await s.goesOn(60);
    expect((await s.nextRuns()).filter(run => run.startedAt).length, await s.story()).toBe(0);
    expect((await s.newTurns()).length).toBe(0);
    expect((await s.task()).status).toBe(what === "presses Stop" ? "in_review" : "blocked");
  }, LIMIT);
});
