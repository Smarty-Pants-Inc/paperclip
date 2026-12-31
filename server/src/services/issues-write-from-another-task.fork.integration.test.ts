// Fork: an agent has two tasks. Its run on the first writes on the second, which is in progress and which nobody holds.
// A priority alone leaves the second task free, so a person's message there is heard beside the first run. Any other write
// takes the second task. Nothing that somebody saves there in the meantime is undone. Whatever the first run does with the
// second task afterwards, a person who has written there is heard: here for handing it on; closing it has a rule and a test of its own.
// Real routes, services, queue and PostgreSQL; only the first run is a row without a program.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, goals, heartbeatRuns, issueComments, issues, issueThreadInteractions, projects, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "../__tests__/helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness } from "../__tests__/helpers/issue-queued-comments-harness.js";
import { heartbeatService } from "./heartbeat.js";
import { issueService } from "./issues.js";

const MARA = "mara";
const STAYS = "setInterval(() => {}, 1000)", ENDS = "process.exit(0)";
type Service = ReturnType<typeof issueService>;
type Change = Parameters<Service["update"]>[1];

describe.skipIf(!(await getEmbeddedPostgresTestSupport()).supported)("a run writes on another task of its agent", () => {
  const harness = createIssueQueuedCommentsHarness("write-on-other-task-");

  /** One agent with room for two runs, its two tasks, and its run at work on the first. */
  async function scene(program = ENDS, prefix = "TWO", mode: "native" | "legacy" = "native") {
    const db = harness.db, company = randomUUID(), agent = randomUUID(), first = randomUUID(), second = randomUUID();
    const now = new Date();
    await db.insert(authUsers).values({ id: MARA, name: "Mara", email: "mara@example.test", createdAt: now, updatedAt: now }).onConflictDoNothing();
    await db.insert(companies).values({ id: company, name: prefix, issuePrefix: prefix, defaultResponsibleUserId: MARA });
    await db.insert(companyMemberships).values({ companyId: company, principalType: "user", principalId: MARA, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agent, companyId: company, name: "Clerk", adapterType: "process", status: "running",
      adapterConfig: { command: process.execPath, args: ["-e", program], cwd: process.cwd() }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 2 } } });
    for (const [id, title] of [[first, "March"], [second, "April"]] as const) {
      await db.insert(issues).values({ id, companyId: company, title, status: "in_progress", priority: "medium",
        assigneeAgentId: agent, responsibleUserId: MARA, createdByUserId: MARA });
    }
    const begin = async (task: string | null, runtimeMode = "legacy") => {
      const [row] = await db.insert(heartbeatRuns).values({ companyId: company, agentId: agent, issueId: task, status: "running", runtimeMode,
        invocationSource: "assignment", responsibleUserId: MARA, startedAt: new Date(), contextSnapshot: task ? { issueId: task, taskId: task } : {} }).returning();
      return row!.id;
    };
    const end = (id: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    const hold = (id: string) => db.update(issues).set({ checkoutRunId: id, executionRunId: id, executionLockedAt: new Date() }).where(eq(issues.id, second));
    const look = async () => (await db.select().from(issues).where(eq(issues.id, second)))[0]!;
    const holder = async () => { const row = await look(); return [row.checkoutRunId, row.executionRunId]; };
    /** The second task as the given run reaches it over HTTP. */
    const by = (runId: string, through: Db = db) => {
      const app = harness.app(company, MARA, { agentId: agent, runId }, through as typeof db);
      return {
        patch: (body: object) => request(app).patch(`/api/issues/${second}`).send(body),
        saveDocument: () => request(app).put(`/api/issues/${second}/documents/notes`).send({ title: "Notes", format: "markdown", body: "One line." }),
      };
    };
    /** Mara writes on the second task. Says how to find the run that her message starts. */
    const maraWrites = async () => {
      const answer = await request(harness.app(company, MARA)).post(`/api/issues/${second}/comments`).send({ body: "Please add May." });
      expect(answer.status, JSON.stringify(answer.body)).toBe(201);
      return async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, second)))
        .find(row => row.contextSnapshot?.wakeCommentId === answer.body.id);
    };
    /** The second task's agent has asked Mara something there, and she answers. */
    const maraAnswers = async () => {
      const [card] = await db.insert(issueThreadInteractions).values({ companyId: company, issueId: second, kind: "ask_user_questions",
        createdByAgentId: agent, payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single",
          options: [{ id: "may", label: "May" }, { id: "june", label: "June" }] }] } }).returning();
      const answer = await request(harness.app(company, MARA)).post(`/api/issues/${second}/interactions/${card!.id}/respond`)
        .send({ answers: [{ questionId: "month", optionIds: ["may"] }] });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      return async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, second)))
        .find(row => row.contextSnapshot?.interactionId === card!.id);
    };
    return { db, company, agent, first, second, maraAnswers, writer: await begin(first, mode), begin, end, hold, look, holder, by, maraWrites, service: issueService(db) };
  }
  type Scene = Awaited<ReturnType<typeof scene>>;

  /** The same database, with a step that runs just before its n-th transaction begins. */
  function beforeTransaction(db: Db, n: number, step: () => Promise<unknown>): Db {
    let begun = 0;
    return Object.assign(Object.create(db) as Db, {
      transaction: async (...work: Parameters<Db["transaction"]>) => {
        if (++begun === n) await step();
        return db.transaction(...work);
      },
    });
  }
  const isHeard = (run: Awaited<ReturnType<Scene["maraWrites"]>>) =>
    expect.poll(async () => (await run())?.startedAt ?? null, { timeout: 15_000 }).not.toBeNull();

  it("records the assignee boundary decision even when the priority writer takes no checkout", async () => {
    const s = await scene();
    expect((await s.by(s.writer).patch({ priority: "high" })).status).toBe(200);
    expect(await s.holder()).toEqual([null, null]);
    const rows = await s.db.select().from(activityLog).where(and(eq(activityLog.entityId, s.second), eq(activityLog.action, "issue.updated")));
    expect(rows).toMatchObject([{ runId: s.writer, details: { authorizationReason: "allow_self", priority: "high" } }]);
  });

  it("hears Mara on the second task at once after a change of its priority", async () => {
    const s = await scene();
    expect((await s.by(s.writer).patch({ priority: "high" })).status).toBe(200);
    expect([(await s.look()).priority, ...await s.holder()]).toEqual(["high", null, null]);
    await isHeard(await s.maraWrites());
    await heartbeatService(s.db).drainActiveRunExecutions();
    const [first] = await s.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, s.writer));
    expect(first!.status).toBe("running");
  });

  it.each<[string, object | null]>([
    ["a title", { title: "April and May" }], ["a description", { description: "Rounds" }], ["the same status", { status: "in_progress" }],
    ["a project", { projectId: null }], ["a goal", { goalId: null }], ["a label", { kvLabels: { month: "may" } }],
    ["blockers", { blockedByIssueIds: [] }], ["a priority with a title", { priority: "high", title: "April and May" }],
    ["a priority with a comment", { priority: "high", comment: "Moved up." }], ["a document", null],
  ])("takes the second task with %s, and refuses the next run", async (_what, body) => {
    const s = await scene(), saved = body ? await s.by(s.writer).patch(body) : await s.by(s.writer).saveDocument();
    expect(saved.status, JSON.stringify(saved.body)).toBeLessThan(300);
    expect(await s.holder()).toEqual([s.writer, s.writer]);
    expect((await s.by(await s.begin(null)).patch({ priority: "low" })).status).toBe(409);
  });

  /** The same database, with a step right after the ownership check has allowed the write. */
  function afterPermission(db: Db, step: () => Promise<unknown>): Db {
    let allowed = false;
    return Object.assign(Object.create(db) as Db, {
      transaction: async (...work: Parameters<Db["transaction"]>) => {
        const outcome: unknown = await db.transaction(...work);
        if (allowed || !Object.hasOwn(Object(outcome), "checkoutRunId")) return outcome;
        allowed = true;
        await step();
        return outcome;
      },
    });
  }

  it("takes the second task with a priority that the review policy turns into a hand-over", async () => {
    const s = await scene(), stage = randomUUID(), mara = { type: "user", userId: MARA, agentId: null };
    await s.db.update(issues).set({
      executionPolicy: { mode: "normal", commentRequired: true, stages: [{ id: stage, type: "review", approvalsNeeded: 1, participants: [{ id: randomUUID(), ...mara }] }] },
      executionState: { status: "pending", currentStageId: stage, currentStageAttemptId: null, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: mara, returnAssignee: { type: "agent", agentId: s.agent, userId: null }, reviewRequest: null, completedStageIds: [],
        lastDecisionId: null, lastDecisionOutcome: null, monitor: null },
    }).where(eq(issues.id, s.second));
    let held: unknown;
    const answer = await s.by(s.writer, afterPermission(s.db, async () => { held = await s.holder(); })).patch({ priority: "high" });
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect(held).toEqual([s.writer, s.writer]);
    expect(await s.look()).toMatchObject({ status: "in_review", assigneeAgentId: null, assigneeUserId: MARA, priority: "high" });
  });

  /** The priority is allowed; then `change` is saved over a second connection, which commits once the priority waits for the row. */
  async function changedMeanwhile(s: Scene, change: Change, first = async () => {}) {
    let commit: Promise<void> | null = null;
    const through = afterPermission(s.db, async () => {
      await first();
      await new Promise<void>((saved, failed) => {
        commit = s.db.transaction(async tx => {
          await s.service.update(s.second, change, tx, [], []);
          saved();
          const blocked = sql`select pid from pg_stat_activity where pg_backend_pid() = any(pg_blocking_pids(pid))`;
          await expect.poll(async () => (await tx.execute(blocked)).length, { timeout: 10_000 }).toBe(1);
        });
        commit.catch(failed);
      });
    });
    const answer = await s.by(s.writer, through).patch({ priority: "high" });
    expect(commit, "saved meanwhile").not.toBeNull();
    await commit;
    const reported = await s.db.select({ action: activityLog.action }).from(activityLog)
      .where(and(eq(activityLog.entityId, s.second), eq(activityLog.runId, s.writer)));
    return { status: answer.status, error: answer.body.error, reported: reported.length, task: await s.look() };
  }
  const newGoal = async (s: Scene, title: string) =>
    (await s.db.insert(goals).values({ companyId: s.company, title }).returning())[0]!.id;

  it("keeps the goal that the second task's own run saves meanwhile, and that run's hold", async () => {
    const s = await scene(), own = await s.begin(s.second), old = await newGoal(s, "Old"), goalId = await newGoal(s, "New");
    await s.db.update(issues).set({ goalId: old }).where(eq(issues.id, s.second));
    const { status, task } = await changedMeanwhile(s, { goalId, actorAgentId: s.agent, actorRunId: own },
      async () => { await s.service.checkout(s.second, s.agent, ["in_progress"], own); });
    expect([status, task.priority, task.goalId, task.checkoutRunId, task.executionRunId]).toEqual([200, "high", goalId, own, own]);
  });

  it("rejects a foreign goal and still keeps the local goal saved while a priority waits", async () => {
    const s = await scene(), other = await scene(ENDS, "ELSE");
    const goalId = await newGoal(s, "Here");
    await expect(s.service.update(s.second, { goalId: await newGoal(other, "Elsewhere") }))
      .rejects.toThrow("Goal must belong to this company");
    const { status, task } = await changedMeanwhile(s, { goalId, actorUserId: MARA });
    expect([status, task.priority, task.goalId]).toEqual([200, "high", goalId]);
  });

  it("keeps the project that Mara saves meanwhile, with its goal", async () => {
    const s = await scene(), goalId = await newGoal(s, "Reports");
    const [project] = await s.db.insert(projects).values({ companyId: s.company, name: "Reports", goalId }).returning();
    const { status, task } = await changedMeanwhile(s, { projectId: project!.id, actorUserId: MARA });
    expect([status, task.priority, task.projectId, task.goalId]).toEqual([200, "high", project!.id, goalId]);
  });

  const checkAt = (nextCheckAt: string) => ({ monitorNextCheckAt: new Date(nextCheckAt), monitorScheduledBy: "assignee",
    executionPolicy: { mode: "normal", commentRequired: true, stages: [], monitor: { nextCheckAt, notes: null, scheduledBy: "assignee" } } });
  it.each<[string, Change, string]>([
    ["sets another priority", { priority: "low" }, "(priority)"],
    ["takes the task over", { assigneeAgentId: null, assigneeUserId: MARA }, "handed on to a person"],
    ["closes the task", { status: "done" }, "is done now"],
    ["books another check", checkAt("2100-06-01T00:00:00.000Z"), "(monitorNextCheckAt)"],
  ])("refuses the priority and reports nothing if Mara %s meanwhile", async (_what, change, told) => {
    const s = await scene();
    await s.db.update(issues).set(checkAt("2100-05-01T00:00:00.000Z")).where(eq(issues.id, s.second));
    const { task, ...answer } = await changedMeanwhile(s, { ...change, actorUserId: MARA });
    expect(answer).toEqual({ status: 409, error: expect.stringContaining(told), reported: 0 });
    expect(task).toMatchObject({ priority: "medium", ...change });
  });

  // The ownership check first clears ended holders in two transactions, then looks, then decides in the third.
  const ask = (s: Scene, db: Db, runId = s.writer) => issueService(db).assertCheckoutOwner(s.second, s.agent, runId, { leaveFree: true });

  it("refuses the priority if the second task's own run takes it between the look and the decision", async () => {
    const s = await scene(), own = await s.begin(s.second);
    await expect(ask(s, beforeTransaction(s.db, 3, () => s.hold(own)))).rejects.toMatchObject({ status: 409, details: { checkoutRunId: own } });
    expect(await s.holder()).toEqual([own, own]);
  });

  it("leaves the second task free if its holder ends in between", async () => {
    const s = await scene(), own = await s.begin(s.second);
    await s.hold(own);
    expect(await ask(s, beforeTransaction(s.db, 3, () => s.end(own)))).toMatchObject({ checkoutRunId: null, adoptedFromRunId: null });
    expect(await s.holder()).toEqual([null, null]);
  });

  it("doesn't take the second task from the run that follows an ended holder", async () => {
    const s = await scene(), ended = await s.begin(s.second), next = await s.begin(s.second);
    await s.hold(ended);
    const step = async () => { await s.end(ended); await s.db.update(issues).set({ executionRunId: next }).where(eq(issues.id, s.second)); };
    await expect(ask(s, beforeTransaction(s.db, 3, step))).rejects.toMatchObject({ status: 409, details: { remediation: expect.stringContaining(next) } });
    expect((await s.holder())[1]).toBe(next);
  });

  it("lets the second task's own run change the priority as its first write, though the task still names the ended run before it", async () => {
    const s = await scene(), ended = await s.begin(s.second), own = await s.begin(s.second, "native");
    await s.hold(ended);
    await s.end(ended);
    await s.db.update(issues).set({ executionRunId: own }).where(eq(issues.id, s.second));
    const answer = await s.by(own).patch({ priority: "high" });
    expect([answer.status, (await s.look()).priority, ...await s.holder()], JSON.stringify(answer.body)).toEqual([200, "high", own, own]);
  });

  it("refuses a run of another company", async () => {
    const s = await scene(), stranger = await scene(ENDS, "OTHER");
    await expect(ask(s, s.db, stranger.writer)).rejects.toMatchObject({ status: 409 });
    expect(await s.holder()).toEqual([null, null]);
  });

  it("still gives the second task to a run that checks it out, and with a priority to a run without a task or not native", async () => {
    const s = await scene();
    await s.service.checkout(s.second, s.agent, ["in_progress"], s.writer);
    expect(await s.holder()).toEqual([s.writer, s.writer]);
    const t = await scene(ENDS, "NONE"), roaming = await t.begin(null, "native");
    expect((await t.by(roaming).patch({ priority: "high" })).status).toBe(200);
    expect(await t.holder()).toEqual([roaming, roaming]);
    // A run that isn't native takes it as before.
    const u = await scene(ENDS, "PLAIN", "legacy");
    expect((await u.by(u.writer).patch({ priority: "high" })).status).toBe(200);
    expect(await u.holder()).toEqual([u.writer, u.writer]);
  });

  it("closes the second task without a change of priority, also after a message that its own ended turn has heard", async () => {
    const s = await scene(), own = await s.begin(s.second);
    await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.second, authorType: "user", authorUserId: MARA, body: "Said into the turn." });
    await s.end(own);
    const closing = await s.by(s.writer).patch({ status: "done" });
    expect([closing.status, (await s.look()).status], JSON.stringify(closing.body)).toEqual([200, "done"]);
  });

  /** While `work` runs, the database refuses every new priority of the second task (`times`: only the first ones, as after a deadlock). */
  async function refused<T>(s: Scene, work: () => Promise<T>, times?: number): Promise<T> {
    await s.db.execute(sql.raw("create sequence tried"));
    await s.db.execute(sql.raw(`create or replace function priority_trouble() returns trigger language plpgsql as $$ begin
      if nextval('tried') <= ${times ?? 1000} then raise exception 'the priority is refused' using errcode = '${times ? "40P01" : "P0001"}'; end if; return new; end $$`));
    await s.db.execute(sql.raw(`create trigger priority_trouble before update on issues for each row
      when (new.id = '${s.second}' and new.priority is distinct from old.priority) execute function priority_trouble()`));
    try { return await work(); } finally {
      await s.db.execute(sql.raw("drop trigger priority_trouble on issues"));
      await s.db.execute(sql.raw("drop sequence tried"));
    }
  }
  const lines = async (s: Scene) => (await s.db.select().from(activityLog).where(eq(activityLog.entityId, s.second))).map(row => row.action);
  const change = async (s: Scene) => await s.by(s.writer).patch({ priority: "high" });

  it("saves a priority again after a deadlock, once", async () => {
    const s = await scene(), answer = await refused(s, () => change(s), 1);
    expect([answer.status, (await s.look()).priority, ...await s.holder()], JSON.stringify(answer.body)).toEqual([200, "high", null, null]);
    expect(await lines(s)).toEqual(["issue.updated"]);
  });

  const another = async (s: Scene) =>
    (await s.db.insert(agents).values({ companyId: s.company, name: "Colleague", adapterType: "process", status: "idle",
      adapterConfig: { command: process.execPath, args: ["-e", ENDS], cwd: process.cwd() } }).returning())[0]!.id;
  const priorities: Record<string, (s: Scene) => Promise<unknown>> = {
    "is saved": async s => expect((await change(s)).status).toBe(200),
    "is refused by the database": async s => {
      expect((await refused(s, () => change(s))).status).toBe(500);
      expect([await lines(s), (await s.look()).priority, ...await s.holder()]).toEqual([[], "medium", null, null]);
    },
    "comes too late": async s => expect(await changedMeanwhile(s, { priority: "low", actorUserId: MARA })).toMatchObject({ status: 409, reported: 0 }),
  };
  const words = { message: (s: Scene) => s.maraWrites(), answer: (s: Scene) => s.maraAnswers() };
  it.each(["close", "hand on"])("can't %s the second task, after its priority, while the turn that hears Mara holds it", async ending => {
    const s = await scene(STAYS), heartbeat = heartbeatService(s.db);
    expect((await change(s)).status).toBe(200);
    const hers = await s.maraWrites();
    await isHeard(hers);
    expect((await s.by(s.writer).patch(ending === "close" ? { status: "done" } : { assigneeAgentId: await another(s) })).status).toBe(409);
    expect(await s.look()).toMatchObject({ status: "in_progress", assigneeAgentId: s.agent, executionRunId: (await hers())!.id });
    await heartbeat.cancelRun((await hers())!.id);
    await heartbeat.drainActiveRunExecutions();
  }, 60_000);

  it.each(Object.keys(priorities).flatMap(priority => (["message", "answer"] as const).map(word => [priority, word] as const)))(
    "hears Mara if the priority %s, her %s waits for a place, and then the first run hands the task on", async (priority, word) => {
      const s = await scene(), heartbeat = heartbeatService(s.db), other = await s.begin(null);
      await priorities[priority]!(s);
      const hers = await words[word](s);
      await expect.poll(async () => (await hers())?.status, { timeout: 15_000 }).toBe("queued");
      const waiting = (await hers())!.contextSnapshot!, named = String(waiting.wakeCommentId ?? waiting.interactionId);
      const ended = await s.by(s.writer).patch({ assigneeAgentId: await another(s) });
      for (const run of [other, s.writer]) await s.end(run);
      // By the agent that has the task then, whether the hand-over was allowed or refused; and in a turn that has gone through, not
      // only begun: a start can still be taken back before its program runs.
      await expect.poll(async () => {
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: s.company });
        await heartbeat.resumeQueuedRuns();
        const runs = await s.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, s.company), eq(heartbeatRuns.status, "succeeded")));
        const { assigneeAgentId } = await s.look();
        return runs.some(run => run.agentId === assigneeAgentId && JSON.stringify([run.contextSnapshot?.wakeCommentIds, run.contextSnapshot?.interactionId]).includes(named));
      }, { timeout: 20_000, interval: 200, message: `${ended.status} ${JSON.stringify(ended.body.error ?? ended.body.status)}` }).toBe(true);
      await heartbeat.drainActiveRunExecutions();
    }, 60_000);
});
