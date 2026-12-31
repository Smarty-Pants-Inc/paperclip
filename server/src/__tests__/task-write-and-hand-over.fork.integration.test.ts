// Fork: an agent at work on its task Y saves a document or adds a file in its other task X, on which nothing runs. X stays free, so a person who
// writes there is heard at once. The save itself asks again whether X is still this agent's. Then X changes hands or is closed: the server stops the
// run of a task that changes hands, and Y's run is not the run of X, so it must go on. Beside it: states of X in which the write is refused.
// Real routes, services, queue and PostgreSQL. The runs are rows, and the queue starts none of them (its admission is closed).
import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { documentRevisions, documents, heartbeatRuns, issueAttachments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { afterPermission, checkedWith, taskWritesDatabase, twoTasks, type Db } from "./helpers/task-writes.fork.js";

const FREE = { checkoutRunId: null, executionRunId: null };
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a run on task Y that saved a document in task X", () => {
  let database: Awaited<ReturnType<typeof taskWritesDatabase>>, db: Db, t: Awaited<ReturnType<typeof twoTasks>>;
  beforeAll(async () => { database = await taskWritesDatabase("task-write-and-hand-over-"); db = database.db; closeProcessRunAdmission(); }, 120_000);
  afterAll(async () => { resetProcessRunAdmissionForTests(); await database?.close(); });
  beforeEach(async () => { t = await twoTasks(db); });

  const saves = async () => {
    const answer = await t.writeDocument(t.as(t.yRun), "Text of the run on Y");
    expect(answer.status, JSON.stringify(answer.body)).toBe(201);
  };
  const runOnY = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.yRun)))[0]!;
  /** Y's run was not stopped, nor asked to stop, and it still stands in its own task. */
  async function goesOn(before: Awaited<ReturnType<typeof runOnY>>) {
    const now = await runOnY();
    expect({ status: now.status, errorCode: now.errorCode, finishedAt: now.finishedAt, resultJson: now.resultJson })
      .toEqual({ status: "running", errorCode: null, finishedAt: null, resultJson: before.resultJson });
    expect(await t.entered(t.y)).toEqual({ checkoutRunId: t.yRun, executionRunId: t.yRun });
  }

  const changes = {
    "a new document": (run: string, through = db) => t.writeDocument(t.as(run, t.worker, through), "Text of the run on Y"),
    "a changed document": async (run: string, through = db) => {
      const { body } = await t.writeDocument(t.asPerson(), "The first text");
      return t.writeDocument(t.as(run, t.worker, through), "Text of the run on Y", { baseRevisionId: body.latestRevisionId });
    },
    "a file": (run: string, through = db) => t.addFile(run, undefined, through),
    "a file with its comment": async (run: string, through = db) => t.addFile(run, (await t.comment("The list for April.", run)).id, through),
  };
  const kinds = Object.keys(changes) as (keyof typeof changes)[];
  it.each(kinds)("leaves X free with %s, and a person's message there begins X's own run at once", async kind => {
    const answer = await changes[kind](t.yRun);
    expect(answer.status, JSON.stringify(answer.body)).toBe(kind === "a changed document" ? 200 : 201);
    expect(await t.entered()).toEqual(FREE);
    if (kind.startsWith("a file")) {
      const read = await request(t.asPerson()).get(answer.body.contentPath);
      expect([read.status, read.text, t.stored().length], "she can open it").toEqual([200, "April: 12\n", 1]);
    }
    const hers = await request(t.asPerson()).post(`/api/issues/${t.x}/comments`).send({ body: "Can you look at April as well?" });
    expect(hers.status, JSON.stringify(hers.body)).toBe(201);
    await expect.poll(async () => (await t.runsOf(t.x)).map(run => [run.status, run.contextSnapshot?.wakeCommentId]), { timeout: 20_000, interval: 50 }).toEqual([["queued", hers.body.id]]);
  });

  describe.each([
    ["closes X", { status: "done", completedAt: new Date() }, "This task is done now."],
    ["gives X to another agent", "another agent", "This task was handed on to another agent."],
    ["takes X over", { assigneeAgentId: null, assigneeUserId: "somebody" }, "This task was handed on to a person."],
  ] as const)("when a person %s between the check and the save", (_what, meanwhile, told) => {
    it.each(kinds)("%s is refused, and nothing is saved", async kind => {
      const values = meanwhile === "another agent" ? { assigneeAgentId: t.colleague } : "status" in meanwhile ? meanwhile : { assigneeAgentId: null, assigneeUserId: t.person };
      const answer = await changes[kind](t.yRun, afterPermission(db, () => db.update(issues).set(values).where(eq(issues.id, t.x))));
      expect([answer.status, answer.body.error, answer.body.details?.code], JSON.stringify(answer.body))
        .toEqual([409, `${told} Nothing was saved. You can still comment on it.`, "issue_changed_since_read"]);
      expect(await t.documentsOf()).toEqual(kind === "a changed document" ? [{ key: "notes", body: "The first text" }] : []);
      expect([await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, t.x)), t.stored()], "no file is left behind").toEqual([[], []]);
    });
  });

  it("goes on and is saved when X's own run begins between the check and the save. A document that this run has changed first is refused", async () => {
    const own = await t.run(t.x), begins = () => t.begin(own);
    expect((await changes["a file"](t.yRun, afterPermission(db, begins))).status).toBe(201);
    expect(await t.entered()).toEqual({ checkoutRunId: null, executionRunId: own });
    await t.enter(t.x, FREE);
    const first = await t.writeDocument(t.asPerson(), "The first text"), base = { baseRevisionId: first.body.latestRevisionId };
    const late = await t.writeDocument(t.as(t.yRun, t.worker, afterPermission(db, async () => {
      await begins();
      expect((await t.writeDocument(t.as(own), "Text of the run on X", base)).status).toBe(200);
    })), "Text of the run on Y", base);
    expect([late.status, late.body.error]).toEqual([409, "Document was updated by someone else"]);
    expect(await t.documentsOf()).toEqual([{ key: "notes", body: "Text of the run on X" }]);
  });

  it("writes one after the other with another run that changes the same document at the same moment: the second is told", async () => {
    const first = await t.writeDocument(t.asPerson(), "The first text"), base = { baseRevisionId: first.body.latestRevisionId };
    const [z] = await db.insert(issues).values({ companyId: t.companyId, title: "Task Z", status: "in_progress", assigneeAgentId: t.worker, responsibleUserId: t.person }).returning();
    const third = await t.run(z!.id, { runtimeMode: "native", nativeIssueId: z!.id });
    let allowed = 0, go!: () => void;
    const both = new Promise<void>(resolve => { go = resolve; });
    const through = () => afterPermission(db, async () => { if (++allowed === 2) go(); await both; });
    const answers = await Promise.all([t.yRun, third].map(run => t.writeDocument(t.as(run, t.worker, through()), `Text of ${run}`, base)));
    expect(answers.map(answer => answer.status).sort(), JSON.stringify(answers.map(answer => answer.body))).toEqual([200, 409]);
    expect(answers.find(answer => answer.status === 409)!.body.error).toBe("Document was updated by someone else");
  });

  it("is told 409 when it changes a document at the very same moment as a person, and can change it again", async () => {
    const first = await t.writeDocument(t.asPerson(), "The first text");
    // The person's save has written its revision and is not finished yet. The run's save takes the same number and waits for it.
    let wrote!: () => void, finish!: () => void;
    const written = new Promise<void>(resolve => { wrote = resolve; }), finished = new Promise<void>(resolve => { finish = resolve; });
    const save = db.transaction(async tx => {
      const [revision] = await tx.insert(documentRevisions).values({ companyId: t.companyId, documentId: first.body.id, revisionNumber: 2, title: "Notes",
        format: "markdown", body: "The second text", createdByUserId: t.person }).returning();
      wrote();
      await finished;
      await tx.update(documents).set({ latestBody: "The second text", latestRevisionId: revision!.id, latestRevisionNumber: 2 }).where(eq(documents.id, first.body.id));
    });
    await written;
    let over = false;
    const run = t.writeDocument(t.as(t.yRun), "Text of the run on Y", { baseRevisionId: first.body.latestRevisionId }).then(answer => { over = true; return answer; });
    await expect.poll(async () => over || (await db.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`))[0]!.count > 0, { timeout: 20_000, interval: 20 }).toBe(true);
    expect(over, "the run's save waits for the person's").toBe(false);
    finish();
    await save;
    const answer = await run;
    expect([answer.status, answer.body.error], JSON.stringify(answer.body)).toEqual([409, "Document was updated by someone else"]);
    const read = await request(t.as(t.yRun)).get(`/api/issues/${t.x}/documents/notes`);
    expect((await t.writeDocument(t.as(t.yRun), "Text of the run on Y", { baseRevisionId: read.body.latestRevisionId })).status).toBe(200);
    expect(await t.entered()).toEqual(FREE);
  });

  it.each(["an earlier revision of a document", "a deleted comment"] as const)("takes X with %s, as before", async what => {
    const first = await t.writeDocument(t.asPerson(), "The first text"), remark = await t.comment("An old remark");
    expect((await t.writeDocument(t.asPerson(), "The second text", { baseRevisionId: first.body.latestRevisionId })).status).toBe(200);
    const answer = what === "a deleted comment" ? await request(t.as(t.yRun)).delete(`/api/issues/${t.x}/comments/${remark.id}`)
      : await request(t.as(t.yRun)).post(`/api/issues/${t.x}/documents/notes/revisions/${first.body.latestRevisionId}/restore`).send({});
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect(await t.entered()).toEqual({ checkoutRunId: t.yRun, executionRunId: t.yRun });
  });

  // As a native run at work: with a conversation, and held by a server.
  describe("(while a server holds it)", () => {
    beforeEach(async () => {
      const boot = randomUUID(), until = new Date(Date.now() + 900_000);
      await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID(), controllerBootId: boot, controllerLeaseExpiresAt: until }).where(eq(heartbeatRuns.id, t.yRun));
      await db.insert(nativeRunFinalizations).values({ runId: t.yRun, companyId: t.companyId, issueId: t.y, phase: "observed", controllerBootId: boot,
        controllerGeneration: 1, leaseOwner: `another-server:${boot}`, leaseExpiresAt: until });
    });

    it("goes on when it then hands X to another agent, and that agent's run begins in X at once", async () => {
      const before = await runOnY();
      await saves();
      const answer = await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      expect((await t.task()).assigneeAgentId).toBe(t.colleague);
      await goesOn(before);
      await expect.poll(async () => (await t.runsOf(t.x)).map(run => [run.agentId, run.status]), { timeout: 20_000, interval: 50 }).toEqual([[t.colleague, "queued"]]);
      await goesOn(before);
    });

    it("goes on when it then hands X to a person", async () => {
      const before = await runOnY();
      await saves();
      const answer = await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: null, assigneeUserId: t.person });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      expect(await t.task()).toMatchObject({ assigneeAgentId: null, assigneeUserId: t.person, ...FREE });
      await goesOn(before);
    });

    it("goes on when a person then hands X to another agent", async () => {
      const before = await runOnY();
      await saves();
      const answer = await request(t.asPerson()).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      await goesOn(before);
    });

    it("goes on when a person then closes X", async () => {
      const before = await runOnY();
      await saves();
      const answer = await request(t.asPerson()).patch(`/api/issues/${t.x}`).send({ status: "done" });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      expect(await t.task()).toMatchObject({ status: "done", ...FREE });
      await goesOn(before);
    });

    it("may close X itself, and goes on", async () => {
      const before = await runOnY();
      await saves();
      const answer = await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ status: "done" });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      expect(await t.task()).toMatchObject({ status: "done", ...FREE });
      await goesOn(before);
    });
  });

  it("CONTROL: X's own run is stopped when a person hands X to another agent", async () => {
    const xRun = await t.run(t.x);
    expect(await t.begin(xRun)).toBe(true);
    const answer = await request(t.asPerson()).patch(`/api/issues/${t.x}`).send({ assigneeAgentId: t.colleague });
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, xRun)))[0]).toMatchObject({ status: "cancelled", errorCode: "issue_reassigned" });
  });

  it("is refused, and takes nothing over, when X's own next run is at work while X still names the run before it", async () => {
    // The queue records a run that begins as the one that executes the task. The run that checked the task out before it can still stand there.
    const [last, next] = [await t.run(t.x, { status: "failed", finishedAt: new Date() }), await t.run(t.x)];
    await t.enter(t.x, { checkoutRunId: last, executionRunId: next });
    const answer = await t.writeDocument(t.as(t.yRun), "Text of the run on Y");
    expect(answer.status, JSON.stringify(answer.body)).toBe(409);
    expect(answer.body.error).toBe("Issue run ownership conflict");
    expect(await t.documentsOf()).toEqual([]);
    expect(await t.entered()).toEqual({ checkoutRunId: last, executionRunId: next });
  });

  it.each(["a document", "a file", "a priority"] as const)("X's own run may save %s there, and takes the ended run's place", async what => {
    const [last, next] = [await t.run(t.x, { status: "failed", finishedAt: new Date() }), await t.run(t.x, { runtimeMode: "native", nativeIssueId: t.x })];
    await t.enter(t.x, { checkoutRunId: last, executionRunId: next });
    const answer = what === "a document" ? await t.writeDocument(t.as(next), "Text of the run on X") : what === "a file" ? await t.addFile(next)
      : await request(t.as(next)).patch(`/api/issues/${t.x}`).send({ priority: "high" });
    expect(answer.status, JSON.stringify(answer.body)).toBe(what === "a priority" ? 200 : 201);
    expect(await t.entered()).toEqual({ checkoutRunId: next, executionRunId: next });
  });

  it("is refused when X's own run has checked X out and X names no run that executes it", async () => {
    const xRun = await t.run(t.x), only = { checkoutRunId: xRun, executionRunId: null };
    await t.enter(t.x, only);
    const answer = await t.writeDocument(t.as(t.yRun), "Text of the run on Y");
    expect([answer.status, answer.body.error], JSON.stringify(answer.body)).toEqual([409, "Issue run ownership conflict"]);
    expect(await t.documentsOf()).toEqual([]);
    expect(await t.entered()).toEqual(only);
  });

  it("is refused when X is closed after the check has read it and before the check has its lock", async () => {
    const free = await checkedWith(db, t.x, t.worker, t.yRun);
    expect(free.outcome).toBe("let through");
    await t.enter(t.x, FREE);
    const late = await checkedWith(db, t.x, t.worker, t.yRun, { nth: free.begun, when: "before",
      change: () => db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.x)) });
    expect(late.changed, "X was closed before the deciding step").toBe(true);
    expect(late.outcome).toMatchObject({ status: 409, message: "Issue run ownership conflict" });
    expect(await t.entered()).toEqual(FREE);
  });

  it("is let through where it stands already as the run that executes X", async () => {
    await t.enter(t.x, { checkoutRunId: null, executionRunId: t.yRun });
    await saves();
    expect((await t.entered()).executionRunId).toBe(t.yRun);
  });
});
