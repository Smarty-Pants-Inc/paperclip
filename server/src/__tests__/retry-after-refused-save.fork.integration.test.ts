// Fork: the save of a run's files is refused, because the agent left a Git setting that no save can carry. The hold says that Retry, or the
// next message, tries the save once more. It is refused again, and only then the task goes on from its last saved files. When somebody had
// edited the blockers in between, none of that came. Real queue, routes, workers, PostgreSQL, object store, executor, Runner and saves; only
// the sandbox provider and the model are stand-ins. retry-after-blocker-edit.fork.integration.test.ts has the other cases.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { issueComments, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { GIT_STATE_RESTORED_TEXT } from "../services/git-state-restore.js";
import { getStorageService } from "../storage/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "./helpers/server-background-work.fork.js";

const WORDS = "Go on with April, please.";

describeEmbeddedPostgres("a Retry of a save that is refused again", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const told = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(comment => comment.body);
  const restored = async () => (await told()).includes(GIT_STATE_RESTORED_TEXT);
  const answered = async () => (await t.runs()).length > 2 && (await task()).status === "done";
  const seen = async () => JSON.stringify({ status: (await task()).status, runs: (await t.runs()).map(run => [run.status, run.errorCode]), told: await told(),
    holds: (await t.holds()).map(hold => [hold.cause, hold.status, hold.outcome, hold.evidence.freshContinuationCheck]) }, null, 1);

  /** The person's own routes, as the board has them. */
  function board() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] } as never; next(); });
    app.use("/api", issueRoutes(t.db, getStorageService(), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const send = async (method: "patch" | "post", path: string, body: object, status: number) => {
      const answer = await request(app)[method](`/api/issues/${path}`).send(body);
      expect(answer.status, JSON.stringify(answer.body)).toBe(status);
      return answer.body;
    };
    return { say: () => send("post", `${t.issueId}/comments`, { body: WORDS }, 201),
      retry: async () => expect(await send("post", `${t.issueId}/retry`, { observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() }, 202))
        .toMatchObject({ accepted: true }),
      waitFor: (id: string) => send("patch", t.issueId, { blockedByIssueIds: [id] }, 200), finish: (id: string) => send("patch", id, { status: "done" }, 200) };
  }
  const otherTask = async (status: "done" | "in_progress") =>
    (await t.db.insert(issues).values({ companyId: t.companyId, title: "Count the boxes", status }).returning())[0]!.id;

  /** March is saved. The turn after it leaves a repository behind that no save can carry. */
  async function refusedSave() {
    await t.worksInFolder();
    await t.say("Check March.");
    await t.drain();
    let left = false;
    t.provider.around = async (args, run) => {
      const [, , folder, snapshot] = args;
      if (!left && snapshot?.includes("/workspace-snapshots/")) {
        left = true;
        execFileSync("sh", ["-c", "git init -q left && git -C left config remote.left.url https://example.invalid/left.git && git -C left config remote.left.partialclonefilter sparse:oid=main"], {
          cwd: [...t.boxes.values()].at(-1)!.outside(folder!) });
      }
      return run();
    };
    await t.say("Check April.");
    await t.drain();
    const [hold] = await t.holds();
    expect(hold?.nextAction, await seen()).toContain("unsupported_git_setting");
    await serverWorksUntil(t, async () => (await t.holds())[0]!.nextAction.includes("Retry, or your next message, tries the save once more"), 60_000);
    expect(await task()).toMatchObject({ status: "blocked", statusVersion: (hold!.evidence.workspaceFinalizationBlock as { statusVersion: number }).statusVersion });
  }
  /** The server works on by itself; what it plans for a later hour comes at once. */
  async function serverGoesOn(done: () => Promise<boolean>, hours = 4) {
    for (let hour = 0; hour < hours && !await done(); hour++) {
      resetBacklogContinuationPacingForTests(t.db);
      await serverWorksUntil(t, done, 6_000, hour * 61 * 60_000);
    }
  }
  async function expectAnsweredOnce() {
    const saw = await seen();
    expect((await t.runs()).map(run => run.status), saw).toEqual(["succeeded", "failed", "succeeded"]);
    expect(await t.heard(WORDS), saw).toBe(1);
    expect(await task(), saw).toMatchObject({ status: "done" });
  }

  boxIt.each([["without an edit", false], ["after an edit of the blockers", true]])("restores the last saved files %s, and the next message goes on there", async (_when, edited) => {
    await refusedSave();
    const person = board();
    if (edited) await person.waitFor(await otherTask("done"));
    await person.retry();
    await serverGoesOn(restored);
    expect(await restored(), await seen()).toBe(true);
    expect(await t.runs(), "Retry alone starts no turn after such a refusal").toHaveLength(2);
    await person.say();
    await serverGoesOn(answered);
    await expectAnsweredOnce();
  }, 280_000);

  boxIt("goes on with a message alone after an edit of the blockers", async () => {
    await refusedSave();
    const person = board();
    await person.waitFor(await otherTask("done"));
    await person.say();
    await serverGoesOn(answered);
    await expectAnsweredOnce();
  }, 280_000);

  boxIt.each(["Retry", "a message"])("waits after %s for an open task that was added, and goes on when it is done", async ask => {
    await refusedSave();
    const person = board(), open = await otherTask("in_progress");
    await person.waitFor(open);
    await (ask === "Retry" ? person.retry() : person.say());
    await serverGoesOn(async () => await restored() || await answered());
    expect({ runs: (await t.runs()).length, restored: await restored(), status: (await task()).status }).toEqual({ runs: 2, restored: false, status: "blocked" });
    await person.finish(open);
    await serverGoesOn(ask === "Retry" ? restored : answered, 6);
    if (ask === "Retry") {
      expect(await restored(), await seen()).toBe(true);
      await person.say();
      await serverGoesOn(answered);
    }
    await expectAnsweredOnce();
  }, 280_000);
});
