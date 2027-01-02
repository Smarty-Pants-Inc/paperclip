// Fork: a comment on a task in review starts a run, and Pi crashes while it opens the saved conversation, before any turn. Nobody heard the
// comment, and after half an hour a card asked a person. Now it goes the ordinary way once more, in the saved conversation, and the task
// stays in review the whole time. Real routes, queue, heartbeat, PostgreSQL, executor and Runner; see the helper for what is a stand-in.
// CASE_RUNS: how often each case with two persons is played. They could end differently from run to run.
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog } from "@paperclipai/db";
import { ANSWER, askedPersons, CRASHED, crashScene, crashStage, eachInARunOfTheirOwn, heardOnce, inReviewBothHeard, inReviewHeardOnce, inReviewRefused, inReviewSecondCrash, inReviewSecondPersonAfterwards, OTHER_WORDS, stayedInReview, THIRD_WORDS, times, WORDS, type Person, type Scene } from "../../__tests__/helpers/after-a-pi-crash.fork.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { commentComesBack, CRASH_START_WAIT } from "../../lib/queued-comment-context.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { handOffAgedNativeTerminalHolds } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATIONS_PER_HOUR } from "../fresh-continuation-fallback.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";
import { sharedContinuationAttempts } from "../recovery/continuation-ledger.js";

const LIMIT = 900_000, minutes = (count: number) => new Date(Date.now() + count * 60_000);
const monitor = (at: Date) => ({ executionPolicy: { monitor: { nextCheckAt: at.toISOString(), notes: "Look at the March file again", scheduledBy: "assignee" } } });
const again = Array.from({ length: Number(process.env.CASE_RUNS ?? 1) }, (_, n) => n + 1);
const SECOND_WORDS = "The coral ledger is ready";

describeEmbeddedPostgres("a comment on a task in review whose run fell at the opening", () => {
  const stage = crashStage("a sandbox"), boxIt = inParts(stage.boxIt, 6), { open } = stage;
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
  /** The comment has a run of its own, which has not begun: the server starts none now. */
  async function itsRunWaits(s: Scene) {
    for (let look = 0; look < 20 && !(await s.nextRuns()).length; look++) {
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

  boxIt.each([["an agent's", "agentsComment"], ["a person's", "latestRequest"]] as const)("a state file that can't be told apart: a person is asked as before, and the turn after Retry has the comment in its history: %s", async (_, as) => {
    const { s, comment, left, refused } = await refusedAtTheFile(as);
    await s.goesOn(60);
    expect((await s.nextRuns()).map(run => run.id), await s.story()).toEqual([refused.id]);
    expect([await s.heard(comment, WORDS), (await askedPersons(s)).length], await s.story()).toEqual([0, 1]);
    expect((await s.retries(refused.id)).status, "Retry").toBeLessThan(300);
    await s.goesOn(30);
    const [, retried, ...more] = await s.nextRuns(), turns = await s.newTurns(), story = await s.story();
    expect([retried?.status, more.length], story).toEqual(["succeeded", 0]);
    // A Retry brings no message of its own. The comment is the last one in the history that its turn is given.
    expect(turns.map(turn => turn.text.includes(comment.id) && times(turn.text, WORDS) > 0), "in one turn").toEqual([true]);
    expect(await askedPersons(s), story).toEqual([]);
    expect(await left.stillThere(), "nothing was deleted").toEqual({ fallen: true, good: true });
  }, LIMIT);

  boxIt.each(again.flatMap(n => [[`after the crash (${n})`, true], [`after the refused run (${n})`, false]] as const))("a state file that can't be told apart: another person who writes %s still gets a run of their own", async (_, early) => {
    let theirs: { id: string } | undefined;
    const { s, comment, refused } = await refusedAtTheFile("latestRequest", {}, early ? async one => { theirs = await one.says(OTHER_WORDS, one.second); } : undefined);
    theirs ??= await s.says(OTHER_WORDS, s.second);
    await s.goesOn(60);
    const [first, own, ...more] = await s.nextRuns(), turns = await s.newTurns(), story = await s.story();
    expect([first!.id, own?.status, more.length], story).toEqual([refused.id, "succeeded", 0]);
    expect([turns.length, await s.heard(theirs, OTHER_WORDS), await s.heard(comment, WORDS)], story).toEqual([1, 1, 0]);
    expect(own!.contextSnapshot?.wakeCommentIds, story).toEqual([theirs.id]);
    await s.actsOnlyFor(own!, s.second);
    await s.neverGoesOnFromTheFallen(own!);
    // The first person was asked. When the server looks at its cards while the second person's turn works, it closes that card, as before.
    expect((await s.holds()).filter(hold => hold.ownerType === "board").map(hold => hold.evidence.runId), story).toEqual([refused.id]);
    expect((await askedPersons(s)).length, story).toBeLessThanOrEqual(1);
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
    // The server's own workers, as they run in it. From here on nobody looks for waiting requests, only they do.
    const work = createDeliveryWorkCoordinator({ owner: s.db, canRun: () => true, onError: error => { throw error; } });
    const workers = [s.heartbeat.registerDeferredReceiptWork(work, () => true), s.heartbeat.registerRunDispatchWork(work, () => true)];
    try {
      await Promise.all(workers.map(worker => worker.ready));
      s.startsGo();
      const savedAgain = async () => (await s.wakes()).some(wake => commentComesBack(wake.payload));
      for (let look = 0; look < 40 && !await savedAgain(); look++) {
        await s.later(0.5);
        for (const step of [s.steps.leases, s.steps.files, s.steps.settles]) if (!await savedAgain()) await step();
      }
      await expect.poll(async () => (await s.nextRuns()).length, { timeout: 15_000 }).toBe(1).catch(async error => { throw new Error(`${error.message} ${await s.story()}`); });
    } finally {
      await Promise.all(workers.map(worker => worker.stop()));
      await work.stop();
    }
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
      // Their request waits for the decision, and a look at what waits starts nothing.
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.companyId });
      const waits = (await s.wakes()).filter(wake => JSON.stringify(wake.payload).includes(theirs.id)).map(wake => [wake.status, (wake.payload?.executionWait as { reason?: string } | undefined)?.reason]);
      expect([waits, (await s.nextRuns()).length, (await askedPersons(s)).length], `nobody goes before that decision: ${await s.story()}`).toEqual([[["deferred_issue_execution", CRASH_START_WAIT]], 0, 0]);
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
  async function fallsAtTheLimit(s: Scene, writers: readonly Writer[], left = 0) {
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR - left);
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

  boxIt("with one start left in the hour a person and an agent get one run", async () => {
    const s = await review();
    await heardInThePersonsRuns(s, await fallsAtTheLimit(s, ["a person", "an agent"], 1), [s.first]);
  }, LIMIT);

  boxIt("with one start left in the hour two agents' comments start none beyond it: both wait, and a person is asked", async () => {
    const s = await review();
    await fallsAtTheLimit(s, ["an agent", "another agent"], 1);
    await s.goesOn(12);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], await s.story()).toEqual([0, 0]);
    await s.goesOn(22);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], await s.story()).toEqual([0, 1]);
  }, LIMIT);

  boxIt("more agents' comments than an hour has starts for begin none, also when none was used: a person is asked", async () => {
    const s = await review();
    await s.crashes(async () => {
      s.holdsStarts();
      const said = [];
      for (let n = 0; n <= FRESH_CONTINUATIONS_PER_HOUR; n++) said.push(await s.colleagueSays(`Check entry number ${n}`, s.first, ` ${n}`));
      s.startsGo();
      return said[0]!;
    });
    expect((await s.fallen()).contextSnapshot?.wakeCommentIds, "the fallen run carried them all").toHaveLength(FRESH_CONTINUATIONS_PER_HOUR + 1);
    await s.goesOn(34);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], await s.story()).toEqual([0, 1]);
    await s.goesOn(75);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], `an hour later: ${await s.story()}`).toEqual([0, 1]);
  }, LIMIT);

  boxIt("with two starts left in the hour two agents' comments get a run each, and both are counted", async () => {
    const s = await review();
    await fallsAtTheLimit(s, ["an agent", "another agent"], 2);
    await s.goesOn(12);
    expect((await s.nextRuns()).map(run => run.status), await s.story()).toEqual(["succeeded", "succeeded"]);
    expect(await sharedContinuationAttempts(s.db, s.companyId, s.issueId, new Date()), await s.story()).toHaveLength(FRESH_CONTINUATIONS_PER_HOUR);
  }, LIMIT);

  boxIt("at the limit an hour each person gets a run, and no agent gets one of its own", async () => {
    const s = await review();
    const said = await fallsAtTheLimit(s, ["an agent", "a person", "a second person"]);
    await heardInThePersonsRuns(s, said, [s.first, s.second]);
    // The agent's goes with the person for whom it was written, also when the fallen run acted for the second one, who wrote last.
    expect((await s.nextRuns()).map(run => run.contextSnapshot?.wakeCommentIds), await s.story()).toEqual([[said[0]!.id, said[1]!.id], [said[2]!.id]]);
  }, LIMIT);

  boxIt("at the limit an hour an agent's comment goes in nobody else's request: without its own person all of them wait, and a person is asked", async () => {
    const s = await review();
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    await s.crashes(async () => {
      s.holdsStarts();
      const comment = await s.colleagueSays(WORDS, s.second);
      await s.says(OTHER_WORDS);
      s.startsGo();
      return comment;
    });
    await s.goesOn(12);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], await s.story()).toEqual([0, 0]);
    await s.goesOn(22);
    expect([(await s.nextRuns()).length, (await askedPersons(s)).length], await s.story()).toEqual([0, 1]);
  }, LIMIT);

  // The last check said that the limit is reached, and the next one is due only at its end.
  boxIt.each([["the agent", false], ["the company", true]] as const)("a pause that begins after the limit an hour was found asks nobody either, and the comment is heard after it: %s", async (_, company) => {
    const s = await review();
    await s.wentOnByItself(FRESH_CONTINUATIONS_PER_HOUR);
    const comment = await s.crashes(() => s.colleagueSays(WORDS));
    await s.goesOn(12);
    expect((await s.holds()).map(hold => (hold.evidence.freshContinuationCheck as { kind?: string } | undefined)?.kind), await s.story()).toContain("backoff");
    await (company ? s.companyIs("paused") : s.pauses());
    await s.goesOn(75);
    expect([(await s.newTurns()).length, (await askedPersons(s)).length], `during the pause: ${await s.story()}`).toEqual([0, 0]);
    await (company ? s.companyIs("active") : s.resumes());
    await s.goesOn(25);
    await heardOnce(s, comment, "agentsComment");
    await stayedInReview(s);
  }, LIMIT);

  boxIt("a crash that the server has never looked at again goes to a person after half an hour", async () => {
    const s = await review();
    await s.crashes(() => s.colleagueSays(WORDS));
    await s.later(31);
    await handOffAgedNativeTerminalHolds(s.db, new Date());
    const crash = (await s.holds()).find(hold => hold.cause === CRASHED)!;
    expect([crash.evidence.freshContinuationCheck, crash.ownerType, (await s.task()).status], await s.story()).toEqual([undefined, "board", "blocked"]);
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
