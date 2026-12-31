// Fork: who may NOT write a document into a task. Today's answers, held fast for a change that no longer enters the writing run in the task.
// An agent's run on its task Y may write into its other task X while nothing runs on X. That must not become a way in for another agent,
// nor past a run that is at work on X, nor for a run that has ended. Real routes, services and PostgreSQL; the runs are rows, no model works.
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { heartbeatRuns, issues } from "@paperclipai/db";
import { issueService } from "../services/issues.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { taskWritesDatabase, twoTasks, type Db } from "./helpers/task-writes.fork.js";

const FREE = { checkoutRunId: null, executionRunId: null };
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a document is refused", () => {
  let database: Awaited<ReturnType<typeof taskWritesDatabase>>, db: Db, t: Awaited<ReturnType<typeof twoTasks>>;
  beforeAll(async () => { database = await taskWritesDatabase("task-write-refusals-"); db = database.db; }, 120_000);
  afterAll(async () => { await database?.close(); });
  beforeEach(async () => { t = await twoTasks(db); });

  /** Nothing was written, nobody was entered or thrown out, and the task is as it was. */
  async function nothingChanged(before: Awaited<ReturnType<typeof t.task>>) {
    expect(await t.documentsOf()).toEqual([]);
    const { updatedAt: _then, ...was } = before, { updatedAt: _now, ...is } = await t.task();
    expect(is).toEqual(was);
  }

  describe("from ANOTHER agent, into a task on which nothing runs", () => {
    for (const [name, ownTask] of [["whose run has a task of its own", true], ["whose run has no task", false]] as const) {
      it(name, async () => {
        const before = await t.task(), run = await t.run(ownTask ? t.y : null, { agentId: t.colleague });
        const answer = await t.writeDocument(t.as(run, t.colleague), "The colleague's text");
        expect(answer.status, JSON.stringify(answer.body)).toBe(409);
        expect(answer.body.code ?? answer.body.details?.code).toBe("issue_write_assignee_run_lock");
        await expect(issueService(db).assertCheckoutOwner(t.x, t.colleague, run)).rejects.toMatchObject({ status: 409, message: "Issue run ownership conflict" });
        await nothingChanged(before);
      });
    }
  });

  describe("from the same agent's run on another task, while the task's OWN run", () => {
    for (const [name, status, checkedOut] of [
      ["is at work", "running", true],
      ["is at work and has not checked the task out yet", "running", false],
      ["is waiting for its start", "queued", false],
    ] as const) {
      it(name, async () => {
        const xRun = await t.run(t.x, { status, ...(status === "queued" ? { startedAt: null } : {}) });
        await t.enter(t.x, { checkoutRunId: checkedOut ? xRun : null, executionRunId: xRun });
        const before = await t.task();
        const answer = await t.writeDocument(t.as(t.yRun), "Text of the run on Y");
        expect(answer.status, JSON.stringify(answer.body)).toBe(409);
        expect(answer.body.error).toBe("Issue run ownership conflict");
        await nothingChanged(before);
      });
    }
  });

  it("from a run that has ended", async () => {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, t.yRun));
    const before = await t.task();
    const answer = await t.writeDocument(t.as(t.yRun), "Text of the run on Y");
    expect(answer.status, JSON.stringify(answer.body)).toBe(409);
    expect(answer.body.error).toBe("Issue run ownership conflict");
    await nothingChanged(before);
  });

  // The check first reads the task without a lock and then decides under the task's lock. Here the task changes between the two.
  describe("when, after the check has seen the task free and before it has the task's lock,", () => {
    /** The check, with `change` done just before its n-th transaction. Returns how many it began. */
    async function check(issueId: string, before?: { nth: number; change(): Promise<unknown> }) {
      let begun = 0;
      const watched = new Proxy(db, { get(target, key) {
        if (key !== "transaction") return Reflect.get(target, key);
        return async (...args: Parameters<Db["transaction"]>) => {
          if (++begun === before?.nth) await before.change();
          return target.transaction(...args);
        };
      } }) as Db;
      const outcome = await issueService(watched).assertCheckoutOwner(issueId, t.worker, t.yRun).then(() => "let through", error => error);
      return { outcome, begun };
    }
    for (const [name, change] of [
      ["the task's own run begins", async () => { const xRun = await t.run(t.x); await t.enter(t.x, { checkoutRunId: null, executionRunId: xRun }); return xRun; }],
      ["the task goes to another agent", async () => { await db.update(issues).set({ assigneeAgentId: t.colleague }).where(eq(issues.id, t.x)); return null; }],
    ] as const) {
      it(name, async () => {
        // The last transaction of a check that finds the task free is the one that decides. Counted, so that a check with other steps is still met there.
        const free = await check(t.x);
        expect(free.outcome).toBe("let through");
        expect(free.begun).toBeGreaterThan(0);
        await t.enter(t.x, FREE);
        let xRun: string | null = null, changed = false;
        const late = await check(t.x, { nth: free.begun, change: async () => { xRun = await change(); changed = true; } });
        expect(changed, "the task changed before the deciding step").toBe(true);
        expect(late.outcome).toMatchObject({ status: 409, message: "Issue run ownership conflict" });
        expect(await t.entered()).toEqual({ checkoutRunId: null, executionRunId: xRun });
      });
    }
  });

  it("CONTROL: the same request goes through for the task's own run", async () => {
    const xRun = await t.run(t.x);
    await t.enter(t.x, { checkoutRunId: null, executionRunId: xRun });
    const answer = await t.writeDocument(t.as(xRun), "Text of the run on X");
    expect(answer.status, JSON.stringify(answer.body)).toBe(201);
    expect(await t.documentsOf()).toEqual([{ key: "notes", body: "Text of the run on X" }]);
    expect(await t.entered()).toEqual({ checkoutRunId: xRun, executionRunId: xRun });
  });
});
