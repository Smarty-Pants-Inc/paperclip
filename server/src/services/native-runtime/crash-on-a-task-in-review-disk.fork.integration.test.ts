// Fork: crash-on-a-task-in-review.fork.integration.test.ts, the cases that are played on the server's own disk too. A file of its own: the product
// keeps its first store for the life of the process.
import { expect } from "vitest";
import { crashScene, crashStage, inReviewBothHeard, inReviewHeardOnce, inReviewRefused, inReviewSecondCrash, inReviewSecondPersonAfterwards } from "../../__tests__/helpers/after-a-pi-crash.fork.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";

const LIMIT = 900_000, again = Array.from({ length: Number(process.env.CASE_RUNS ?? 1) }, (_, n) => n + 1);

describeEmbeddedPostgres("a comment on a task in review whose run fell at the opening, with the files on the server's disk", () => {
  const { boxIt, open } = crashStage("the server's disk");

  boxIt.each([["an agent's", "agentsComment"], ["a person's", "latestRequest"]] as const)("is heard once in the saved conversation, and the task stays in review: %s", async (_, as) => {
    await inReviewHeardOnce(await crashScene(await open()), as);
  }, LIMIT);

  boxIt("begins a new conversation when the server refuses the saved one: the agent has a model of another provider", async () => {
    const s = await crashScene(await open());
    await s.begins("in_review");
    await inReviewRefused(s, one => one.otherProvider());
  }, LIMIT);

  boxIt.each(again)("a second person who writes after the crash gets a run of their own after it (%i)", async () => {
    await inReviewSecondPersonAfterwards(await crashScene(await open()));
  }, LIMIT);

  boxIt.each(["the agent", "the person"] as const)("an agent's comment and its own person's that one run carried are each heard once: %s wrote first", async first => {
    const s = await crashScene(await open());
    await s.begins("in_review");
    await inReviewBothHeard(s, first, s.first);
  }, LIMIT);

  boxIt.each([["an agent's", false], ["a person's", true]] as const)("a second crash asks a person at once, and no third run starts: %s", async (_, byPerson) => {
    const s = await crashScene(await open());
    await s.begins("in_review");
    await inReviewSecondCrash(s, byPerson);
  }, LIMIT);

  boxIt("asks a person when Pi itself can't open the saved conversation", async () => {
    const s = await crashScene(await open());
    await s.begins("in_review");
    await s.crashes(() => s.colleagueSays("The violet ledger is ready"));
    await s.stage.refuseOpenings!();
    await s.goesOn(12, async () => (await s.nextRuns()).some(run => run.status === "failed"));
    await s.goesOn(60);
    expect((await s.nextRuns()).map(run => run.status), await s.story()).toEqual(["failed"]);
    expect((await s.newOpens()).map(one => one.event), "Pi was asked for the saved conversation, and for no other").toEqual(["resume", "resume"]);
    expect((await s.cards()).filter(card => card.kind === "recovery_action"), await s.story()).toHaveLength(1);
  }, LIMIT);
});
