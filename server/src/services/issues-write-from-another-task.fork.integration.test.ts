// Fork: an agent has two tasks. Its run on the first writes on the second, which is in progress and which nobody holds.
// A priority alone leaves the second task free, so a person's message there is heard beside the first run. Any other write
// takes the second task. Nothing that somebody saves there in the meantime is undone, and the first run can't close it
// or hand it on.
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
    // A run that isn't native could close the task afterwards, so it takes it as before.
    const u = await scene(ENDS, "PLAIN", "legacy");
    expect((await u.by(u.writer).patch({ priority: "high" })).status).toBe(200);
    expect(await u.holder()).toEqual([u.writer, u.writer]);
  });

  it.each(["in the same second", "while her turn runs", "while every place is taken", "as the answer to a card"])(
    "can't close the second task after its priority, and Mara's word is heard: %s", async when => {
      const s = await scene(STAYS), heartbeat = heartbeatService(s.db);
      const other = when === "while every place is taken" || when === "as the answer to a card" ? await s.begin(null) : null;
      expect((await s.by(s.writer).patch({ priority: "high" })).status).toBe(200);
      const hers = when === "as the answer to a card" ? await s.maraAnswers() : await s.maraWrites();
      if (when === "while her turn runs") await isHeard(hers);
      if (other) await expect.poll(async () => (await hers())?.status, { timeout: 15_000 }).toBe("queued");
      const closing = await s.by(s.writer).patch({ status: "done" });
      expect([closing.status, (await s.look()).status], JSON.stringify(closing.body)).toEqual([409, "in_progress"]);
      if (other) { await s.end(other); await heartbeat.resumeQueuedRuns(); }
      await isHeard(hers);
      await heartbeat.cancelRun((await hers())!.id);
      await heartbeat.drainActiveRunExecutions();
    }, 60_000);

  const another = async (s: Scene) =>
    (await s.db.insert(agents).values({ companyId: s.company, name: "Colleague", adapterType: "process", status: "idle" }).returning())[0]!.id;

  it.each<[string, (s: Scene) => Promise<object>]>([
    ["another agent", async s => ({ assigneeAgentId: await another(s) })],
    ["another agent, as something to do", async s => ({ assigneeAgentId: await another(s), status: "todo" })],
    ["a person", async () => ({ assigneeAgentId: null, assigneeUserId: MARA })],
    ["a person, for review", async () => ({ assigneeAgentId: null, assigneeUserId: MARA, status: "in_review" })],
    ["nobody", async () => ({ assigneeAgentId: null })],
  ])("can't give the second task to %s after its priority, and Mara is heard by its own agent", async (_whom, change) => {
    const s = await scene(STAYS), heartbeat = heartbeatService(s.db), other = await s.begin(null);
    expect((await s.by(s.writer).patch({ priority: "high" })).status).toBe(200);
    const hers = await s.maraWrites();
    await expect.poll(async () => (await hers())?.status, { timeout: 15_000 }).toBe("queued");
    const giving = await s.by(s.writer).patch(await change(s));
    expect([giving.status, giving.body.error]).toEqual([409, expect.stringContaining("hand it to somebody else")]);
    expect(await s.look()).toMatchObject({ status: "in_progress", assigneeAgentId: s.agent, assigneeUserId: null });
    await s.end(other);
    await heartbeat.resumeQueuedRuns();
    await isHeard(hers);
    expect((await hers())!.agentId).toBe(s.agent);
    await heartbeat.cancelRun((await hers())!.id);
    await heartbeat.drainActiveRunExecutions();
  }, 60_000);

  it("gives the second task to Mara without a change of priority, and in the turn after one", async () => {
    const giving = { assigneeAgentId: null, assigneeUserId: MARA };
    for (const [name, before] of [["NONE", false], ["NEXT", true]] as const) {
      const s = await scene(ENDS, name);
      let run = s.writer;
      if (before) {
        expect((await s.by(run).patch({ priority: "high" })).status).toBe(200);
        await s.end(run);
        run = await s.begin(s.first, "native");
      }
      const given = await s.by(run).patch(giving);
      expect(given.status, JSON.stringify(given.body)).toBe(200);
      expect(await s.look()).toMatchObject(giving);
    }
  });

  it("can't close the second task after its priority while nobody has written either, but may comment there", async () => {
    const s = await scene();
    expect((await s.by(s.writer).patch({ priority: "high" })).status).toBe(200);
    expect((await s.by(s.writer).patch({ status: "done" })).status).toBe(409);
    expect([(await s.look()).status, ...await s.holder()]).toEqual(["in_progress", null, null]);
    expect((await s.by(s.writer).patch({ comment: "Moved up." })).status).toBe(200);
    // Nor once it has taken the task with another write.
    expect((await s.by(s.writer).patch({ title: "April and May" })).status).toBe(200);
    expect((await s.by(s.writer).patch({ assigneeAgentId: null, assigneeUserId: MARA })).status).toBe(409);
  });

  it("closes the second task without a change of priority, also after a message that its own ended turn has heard", async () => {
    const s = await scene(), own = await s.begin(s.second);
    await s.db.insert(issueComments).values({ companyId: s.company, issueId: s.second, authorType: "user", authorUserId: MARA, body: "Said into the turn." });
    await s.end(own);
    const closing = await s.by(s.writer).patch({ status: "done" });
    expect([closing.status, (await s.look()).status], JSON.stringify(closing.body)).toEqual([200, "done"]);
  });

  it("closes a second task whose priority it changed before the task was in progress", async () => {
    const s = await scene();
    await s.db.update(issues).set({ status: "todo" }).where(eq(issues.id, s.second));
    for (const change of [{ priority: "high" }, { status: "in_progress" }, { status: "done" }]) {
      const answer = await s.by(s.writer).patch(change);
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    }
    expect((await s.look()).status).toBe("done");
  });

  /** While `work` runs, the database refuses the line of the priority change, or takes two seconds for it. */
  async function withLine<T>(s: Scene, how: "refused" | "late", work: () => Promise<T>): Promise<T> {
    const step = how === "refused" ? "raise exception 'the line is refused'" : "perform pg_sleep(2)";
    await s.db.execute(sql.raw(`create or replace function line_trouble() returns trigger language plpgsql as $$ begin ${step}; return new; end $$`));
    await s.db.execute(sql.raw(`create trigger line_trouble before insert on activity_log for each row
      when (new.action = 'issue.updated' and new.entity_id = '${s.second}') execute function line_trouble()`));
    try { return await work(); } finally { await s.db.execute(sql.raw("drop trigger line_trouble on activity_log")); }
  }
  const linesOf = async (s: Scene) => (await s.db.select().from(activityLog).where(and(eq(activityLog.entityId, s.second),
    eq(activityLog.runId, s.writer), eq(activityLog.action, "issue.updated")))).map(row => row.details?.leftFree === true);
  const endings: [string, object][] = [["close", { status: "done" }], ["give away", { assigneeAgentId: null, assigneeUserId: MARA }]];

  it.each(endings)("saves neither the priority nor its line if the line is refused, and can't %s the task that Mara's run holds", async (_what, ending) => {
    const s = await scene(STAYS), heartbeat = heartbeatService(s.db);
    const answer = await withLine(s, "refused", async () => await s.by(s.writer).patch({ priority: "high" }));
    expect([answer.status, (await s.look()).priority, await linesOf(s)]).toEqual([500, "medium", []]);
    const hers = await s.maraWrites();
    await isHeard(hers);
    expect((await s.by(s.writer).patch(ending)).status).toBe(409);
    expect(await s.look()).toMatchObject({ status: "in_progress", assigneeAgentId: s.agent });
    await heartbeat.cancelRun((await hers())!.id);
    await heartbeat.drainActiveRunExecutions();
  }, 60_000);

  it.each(endings)("can't %s the second task while the line of its priority is late, and Mara is heard", async (_what, ending) => {
    const s = await scene(STAYS), heartbeat = heartbeatService(s.db), other = await s.begin(null);
    const [saved, hers, ended] = await withLine(s, "late", async () => {
      const saving = s.by(s.writer).patch({ priority: "high" }).then(answer => answer);
      await expect.poll(async () => (await s.look()).priority, { timeout: 15_000, interval: 20 }).toBe("high");
      const word = await s.maraWrites(), answer = await s.by(s.writer).patch(ending);
      return [await saving, word, answer] as const;
    });
    expect([saved.status, ended.status, await linesOf(s)], JSON.stringify(ended.body)).toEqual([200, 409, [true]]);
    expect(await s.look()).toMatchObject({ status: "in_progress", assigneeAgentId: s.agent });
    await s.end(other);
    await heartbeat.resumeQueuedRuns();
    await isHeard(hers);
    await heartbeat.cancelRun((await hers())!.id);
    await heartbeat.drainActiveRunExecutions();
  }, 60_000);

  /** The same database, with a step after the write was allowed and just before its save begins. */
  function beforeSave(db: Db, step: () => Promise<unknown>): Db {
    let allowed = false, stepped = false;
    return Object.assign(Object.create(db) as Db, {
      transaction: async (...work: Parameters<Db["transaction"]>) => {
        if (allowed && !stepped) { stepped = true; await step(); }
        const outcome: unknown = await db.transaction(...work);
        allowed ||= Object.hasOwn(Object(outcome), "checkoutRunId");
        return outcome;
      },
    });
  }

  it.each(endings)("can't %s the second task if that was allowed before its priority is saved, and is saved after it", async (_what, ending) => {
    const s = await scene();
    let ready = () => {}, prioritySaved = () => {}, begun = false;
    const endingWaits = new Promise<void>(done => { ready = done; }), priorityIsSaved = new Promise<void>(done => { prioritySaved = done; });
    const ended: Promise<{ status: number; body: unknown }>[] = [];
    const second = beforeSave(s.db, async () => { begun = true; ready(); await priorityIsSaved; });
    const first = afterPermission(s.db, async () => {
      ended.push(s.by(s.writer, second).patch(ending).then(answer => answer));
      await Promise.race([endingWaits, ...ended]);
    });
    const saved = await s.by(s.writer, first).patch({ priority: "high" });
    prioritySaved();
    const [answer] = await Promise.all(ended);
    expect([begun, saved.status, answer?.status, await linesOf(s)], JSON.stringify(answer?.body)).toEqual([true, 200, 409, [true]]);
    expect(await s.look()).toMatchObject({ status: "in_progress", assigneeAgentId: s.agent, priority: "high" });
  }, 60_000);

  it.each(endings)("never both leaves the second task free and gets to %s it, in twenty rounds with 0 to 40 ms between", async (_what, ending) => {
    const both: unknown[] = [];
    for (let round = 0; round < 20; round += 1) {
      const s = await scene(ENDS, `R${round}`), byWriter = s.by(s.writer), between = round * 40 / 19;
      const [saved, ended] = await Promise.all([byWriter.patch({ priority: "high" }).then(answer => answer),
        new Promise(done => setTimeout(done, between)).then(() => byWriter.patch(ending))]);
      const task = await s.look(), gone = task.status !== "in_progress" || task.assigneeAgentId !== s.agent;
      if (gone && (await linesOf(s)).includes(true)) both.push({ between, answers: [saved.status, ended.status], status: task.status });
    }
    expect(both).toEqual([]);
  }, 120_000);
});
