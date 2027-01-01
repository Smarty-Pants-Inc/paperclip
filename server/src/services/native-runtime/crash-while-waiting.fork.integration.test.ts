// Fork: the last dependency wakes this task, not the crash. Only the conversation that wake opens changes.
import { expect } from "vitest";
import { askedPersons, crashScene, crashStage, heardOnce, WORDS, type Scene } from "../../__tests__/helpers/after-a-pi-crash.fork.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";

const LIMIT = 900_000;
async function waits(s: Scene, count = 1) {
  const ids: string[] = [];
  for (let i = 0; i < count; i++) {
    const issue = s.ok(await s.board(s.first.id).post(`/api/companies/${s.companyId}/issues`).send({
      title: `Close account ${i}`, status: "in_progress", assigneeUserId: s.first.id,
    }));
    ids.push(issue.id);
  }
  await s.begins("blocked", { blockedByIssueIds: ids });
  return (n = 0) => s.sets({ status: "done" }, ids[n]!);
}

describeEmbeddedPostgres("Pi crashes opening a comment while another task is outstanding", () => {
  const { boxIt, open } = crashStage("a sandbox");
  boxIt("only the last dependency wakes the saved conversation", async () => {
    const s = await crashScene(await open()), finish = await waits(s, 2);
    const comment = await s.crashes(() => s.says(WORDS));
    await finish(0);
    await s.goesOn(35);
    expect(await s.nextRuns(), await s.story()).toHaveLength(0);
    expect(await askedPersons(s)).toEqual([]);
    expect((await s.task()).status).toBe("blocked");
    await s.lastGoodSaveStands();
    await finish(1);
    await s.goesOn(12);
    await heardOnce(s, comment, "latestRequest");
    await s.lastGoodSaveStands([WORDS]);
    expect(await askedPersons(s)).toEqual([]);
  }, LIMIT);

  boxIt("the dependency ends during opening: an agent's comment is answered once", async () => {
    const s = await crashScene(await open()), finish = await waits(s);
    const comment = await s.crashes(() => s.colleagueSays(WORDS), () => finish());
    await s.goesOn(12);
    await heardOnce(s, comment, "agentsComment");
    await s.lastGoodSaveStands([WORDS]);
  }, LIMIT);

  boxIt("Stop on the failed opening stands when the dependency ends", async () => {
    const s = await crashScene(await open()), finish = await waits(s);
    const comment = await s.crashes(() => s.says(WORDS));
    s.ok(await s.stops((await s.fallen()).id));
    await finish();
    await s.goesOn(40);
    expect(await s.nextRuns(), await s.story()).toHaveLength(0);
    expect(await s.heard(comment, WORDS)).toBe(0);
    expect((await s.task()).status).toBe("blocked");
  }, LIMIT);

  const repeats = Array.from({ length: Number(process.env.CASE_RUNS ?? 1) }, (_, i) => i + 1);
  boxIt.each(repeats)("a changed task owner starts fresh, still for the comment writer (%i)", async () => {
    const s = await crashScene(await open()), finish = await waits(s);
    const comment = await s.crashes(() => s.says(WORDS));
    await s.goesToAnotherPerson();
    await finish();
    await s.goesOn(12);
    await heardOnce(s, comment, "latestRequest", "a new one", s.first);
    await s.lastGoodSaveStands();
  }, LIMIT);

  boxIt("another provider starts a new conversation without altering the last save", async () => {
    const s = await crashScene(await open()), finish = await waits(s);
    const comment = await s.crashes(() => s.says(WORDS));
    await s.otherProvider();
    await finish();
    await s.goesOn(12);
    await heardOnce(s, comment, "latestRequest", "a new one");
    await s.lastGoodSaveStands();
    expect(await s.currentSaves()).toHaveLength(2);
  }, LIMIT);

  boxIt.each(["intact", "damaged"])("the fallen start left its state file in the way: %s", async which => {
    const s = await crashScene(await open()), finish = await waits(s);
    const comment = await s.crashes(() => s.says(WORDS), "the Runner is out of reach");
    const left = s.left(), [first] = await s.runs();
    expect(left.stands()).toEqual({ fallen: (await s.fallen()).id, good: first!.id });
    if (which === "damaged") left.damage();
    await finish();
    await s.goesOn(40);
    const story = await s.story();
    if (which === "intact") {
      expect(left.foundByNextStart()[0], story).toEqual({ inTheWay: true, runners: 0 });
      await heardOnce(s, comment, "latestRequest");
      await s.lastGoodSaveStands([WORDS]);
    } else {
      const turns = await s.newTurns(), runs = await s.nextRuns();
      expect(runs.map(run => run.errorCode ?? run.status), story).toEqual(["native_checkpoint_resume_refused", "succeeded"]);
      expect(turns.map(s.inSaved), story).toEqual([false]);
      expect((await s.newOpens()).map(open => open.event), story).toEqual(["resume", "start"]);
      expect(await s.heard(comment, WORDS), story).toBe(1);
      expect(s.marked.latestRequest(turns[0]!.text, comment.id)).toBe(true);
      await s.actsOnlyFor(runs.at(-1)!, s.first);
      await s.lastGoodSaveStands();
    }
    expect(await askedPersons(s), story).toEqual([]);
    expect(await left.stillThere()).toEqual({ fallen: true, good: true });
  }, LIMIT);
});
