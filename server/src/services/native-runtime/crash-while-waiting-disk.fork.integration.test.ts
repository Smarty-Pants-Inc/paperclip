// test-budget:allow-standalone-db: the server caches its first storage provider for the life of this process.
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

describeEmbeddedPostgres("the waiting task keeps its files on disk", () => {
  const { boxIt, open } = crashStage("the server's disk");
  boxIt.each(["later", "while opening", "after a document", "another provider", "Pi refuses"])("%s", async which => {
    const s = await crashScene(await open()), finish = await waits(s);
    const comment = await s.crashes(() => s.says(WORDS), which === "while opening" ? () => finish() : undefined);
    if (which !== "while opening") {
      await s.goesOn(4);
      expect(await s.nextRuns(), await s.story()).toHaveLength(0);
      if (which === "after a document") s.ok(await s.board(s.first.id).put(`/api/issues/${s.issueId}/documents/report`)
        .send({ title: "Report", format: "markdown", body: "March." }));
      if (which === "another provider") await s.otherProvider();
      if (which === "Pi refuses") await s.stage.refuseOpenings!();
      await finish();
    }
    await s.goesOn(15);
    if (which === "Pi refuses") {
      expect((await s.newOpens()).map(open => open.event), await s.story()).toEqual(["resume", "resume"]);
      expect((await s.nextRuns()).map(run => run.status)).toEqual(["failed"]);
      expect(await askedPersons(s)).toHaveLength(1);
    } else await heardOnce(s, comment, "latestRequest", which === "another provider" ? "a new one" : "the saved one");
  }, LIMIT);
});
