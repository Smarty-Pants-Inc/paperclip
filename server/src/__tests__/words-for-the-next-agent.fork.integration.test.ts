// Fork: task X has no agent. It stands in line: for the agent of its channel, or for a worker that asks for the next task, in the channel or without one. A
// person writes on it or answers its card. No start names her words, and it can take hours until an agent takes X up. Until then another agent's run can't
// close X, or nobody would hear her. What an agent has had already, and what was never meant for one, keeps no task open. Real routes, services, queue and
// PostgreSQL. The runs of other tasks are rows.
import { randomUUID } from "node:crypto";
import { and, eq, notInArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, channels, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { dispatchManagedChannelPool } from "../services/headless-managed-pool.js";
import { createClaimLeaseExpiryWorker } from "../services/headless-task-queue.js";
import { advanceStoredTimeBesideWork } from "./helpers/advance-stored-time-beside-work.fork.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { openQueue, taskWritesDatabase } from "./helpers/task-writes.fork.js";
import { waitingMessages } from "./helpers/waiting-messages.fork.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a person's words on a task that waits for its next agent", () => {
  let database: Awaited<ReturnType<typeof taskWritesDatabase>>, t: Awaited<ReturnType<typeof waitingMessages>>;
  beforeAll(async () => { database = await taskWritesDatabase("words-for-the-next-agent-"); }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await t?.heartbeat.drainActiveRunExecutions();
    await vi.waitFor(async () => {
      const [row] = await database.db.execute<{ quiet: boolean }>(sql`select coalesce(max(query_start) < now() - interval '1 second', true) as quiet
        from pg_stat_activity where datname = current_database() and query not like '%pg_stat_activity%'`);
      expect(row!.quiet).toBe(true);
    }, { timeout: 30_000, interval: 100 });
    await database?.close();
  });
  beforeEach(async () => { t = await waitingMessages(database); });

  const LINES = ["the agent of its channel", "a worker that asks in its channel", "a worker that asks without a channel"] as const;
  type Line = typeof LINES[number];
  const WORDS = ["a message", "an answer"] as const;
  const CLOSES = ["done", "cancelled"] as const;

  const set = (values: Partial<typeof issues.$inferInsert>, id = t.x) => t.db.update(issues).set(values).where(eq(issues.id, id));
  const anHourGoesBy = () => advanceStoredTimeBesideWork(t.db, 3_600_000);
  const patch = (server: Parameters<typeof request>[0], body: object) => request(server).patch(`/api/issues/${t.x}`).send(body);
  const close = (status: string, server = t.as(t.yRun)) => patch(server, { status });
  const short = (actor: object, path: string, body: object) => {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = { companyId: t.companyId, ...actor } as Express.Request["actor"]; next(); });
    server.use("/api", headlessQueuesEventsRoutes(t.db, { heartbeat: t.heartbeat, deploymentMode: "authenticated" }));
    server.use(errorHandler);
    return request(server).post(path === "claim" ? `/api/companies/${t.companyId}/tasks/claim` : `/api/issues/${t.x}/${path}`).send(body);
  };
  const byRun = (runId: string, agentId = t.worker) => ({ type: "agent", source: "agent_jwt", agentId, runId });
  const ok = <Answer extends { status: number; body: unknown }>(answer: Answer, status = 200) => {
    expect(answer.status, JSON.stringify(answer.body).slice(0, 400)).toBe(status);
    return answer;
  };

  let line: { id: string; path: string } | null, colleagueRun: string;
  /** X has no agent and stands in line. The channel's own agent has one place, and its task Y has it. */
  async function stands(where: Line, status = "todo") {
    line = null;
    if (where !== "a worker that asks without a channel") {
      const [made] = await t.db.insert(channels).values({ companyId: t.companyId, path: `line-${randomUUID()}`, createdByUserId: "local-board",
        ...(where === "the agent of its channel" ? { queueConfig: { managedPool: { agentId: t.worker, maxConcurrency: 1 } } } : {}) }).returning();
      line = made!;
      await set({ channelId: line.id }, t.y);
    }
    await set({ channelId: line?.id ?? null, assigneeAgentId: null, status });
    colleagueRun = await t.run(null, { agentId: t.colleague });
  }
  const dispatch = async () => (await dispatchManagedChannelPool(t.db, t.companyId, line!.id, { heartbeat: t.heartbeat })).dispatchedIssueIds;
  /** The colleague asks for its next task, and gets X. Returns its claim. */
  async function claims() {
    const claimed = ok(await short(byRun(colleagueRun, t.colleague), "claim", { ready: true, ...(line ? { channel: line.path } : {}) }));
    expect(claimed.body.issue?.id ?? claimed.body.claim?.issue?.id, JSON.stringify(claimed.body).slice(0, 300)).toBe(t.x);
    return (claimed.body.claimToken ?? claimed.body.claim?.token) as string;
  }
  const says = async (server = t.asPerson(), body = "Please wait, April is missing.") => ok(await request(server).post(`/api/issues/${t.x}/comments`).send({ body }), 201).body.id as string;
  /** Y's run asks her something by the short way, and that blocks X. Her answer opens X again. */
  async function answers(continuationPolicy?: "none") {
    const asked = ok(await short(byRun(t.yRun), "ask", { question: "Which month?", choices: ["March", "April"], ...(continuationPolicy ? { continuationPolicy } : {}) }));
    const card = (asked.body.id ?? asked.body.interaction?.id) as string;
    ok(await request(t.asPerson()).post(`/api/issues/${t.x}/interactions/${card}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["opt_2"] }] }));
    return card;
  }
  const words = (what: typeof WORDS[number]) => what === "a message" ? says() : answers();
  async function isRefused(status: string = "done", server = t.as(t.yRun)) {
    const before = await t.task(), answer = await close(status, server);
    expect({ status: answer.status, code: answer.body.details?.code }, JSON.stringify(answer.body).slice(0, 300)).toEqual({ status: 409, code: "person_message_waits" });
    expect(await t.task()).toMatchObject({ status: before.status, assigneeAgentId: before.assigneeAgentId, updatedAt: before.updatedAt });
  }
  async function goesThrough(status: string = "done", server = t.as(t.yRun)) {
    ok(await close(status, server));
    expect((await t.task()).status).toBe(status);
  }
  const seesAnswer = async (card: string) => (await t.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card)))[0]!.status;

  describe.each(LINES)("%s takes it up, hours later:", where => {
    it.each(WORDS.flatMap(what => CLOSES.map(status => [what, status] as const)))("%s keeps another run from setting it to %s until then", async (what, status) => {
      await stands(where);
      const hers = await words(what);
      expect((await t.task()).status, "her answer has opened it again").toBe("todo");
      if (where === "the agent of its channel") expect(await dispatch(), "its agent has no free place").toEqual([]);
      await isRefused(status);
      await anHourGoesBy();
      await isRefused(status);

      if (where === "the agent of its channel") {
        await t.yIsOver();
        expect(await dispatch()).toEqual([t.x]);
        await expect.poll(async () => (await t.runsOf(t.x)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
        // Now X has its agent, and the start waits for a place. That can last, too.
        await anHourGoesBy();
        await isRefused(status, t.as(colleagueRun, t.colleague));
        const end = await openQueue(database, t.heartbeat);
        try {
          await expect.poll(async () => {
            await t.heartbeat.resumeQueuedRuns();
            await t.heartbeat.drainActiveRunExecutions();
            return (await t.runsOf(t.x)).filter(run => run.status === "succeeded").length;
          }, { timeout: 30_000, interval: 250 }).toBeGreaterThan(0);
        } finally { await end(); closeProcessRunAdmission(); }
        const first = (await t.runsOf(t.x)).filter(run => run.status === "succeeded").sort((a, b) => a.startedAt!.getTime() - b.startedAt!.getTime())[0]!;
        expect(JSON.stringify(first.contextSnapshot), "the start brings her words").toContain(hers);
        // The program of a run reports nothing, so the server books one more by itself. That is no turn for her words.
        await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.issueId, t.x), notInArray(heartbeatRuns.status, ["succeeded", "failed"])));
        await t.enter(t.x, { checkoutRunId: null, executionRunId: null });
        await goesThrough(status, t.as(await t.run(null)));
        return;
      }
      const claimToken = await claims();
      if (what === "a message") expect((await request(t.as(colleagueRun, t.colleague)).get(`/api/issues/${t.x}/comments`)).text).toContain(hers);
      else expect(await seesAnswer(hers)).toBe("answered");
      ok(await short(byRun(colleagueRun, t.colleague), "claim/release", { claimToken }));
      expect((await t.task()).status).toBe("todo");
      await goesThrough(status);
    }, 90_000);
  });

  const LAST = "a worker that asks without a channel" as const;

  describe("is refused, too,", () => {
    it.each(WORDS)("when the worker that had claimed it went away and its claim ran out, while %s waited", async what => {
      await stands(LAST);
      await words(what);
      await claims();
      await anHourGoesBy();
      expect(await createClaimLeaseExpiryWorker(t.db).expireDueClaimLeases()).toBeGreaterThan(0);
      expect(await t.task()).toMatchObject({ status: "todo", claimTokenHash: null });
      await isRefused();
      // The next one keeps its claim, so it has read her.
      const claimToken = await claims();
      ok(await short(byRun(colleagueRun, t.colleague), "claim/release", { claimToken }));
      await goesThrough();
    }, 60_000);
    it("when she wrote to the worker that had claimed it, and it gave the task back after that", async () => {
      await stands(LAST);
      const claimToken = await claims();
      await anHourGoesBy();
      await says();
      await set({ claimLeaseExpiresAt: new Date(Date.now() + 60_000) });
      ok(await short(byRun(colleagueRun, t.colleague), "claim/release", { claimToken }));
      await anHourGoesBy();
      await isRefused();
    }, 60_000);
    it("when its agent's run gave it back to the line while her message waited behind that run", async () => {
      const own = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: own, executionRunId: own });
      await t.personWrites();
      ok(await request(t.as(own)).post(`/api/issues/${t.x}/release`).send({}));
      await t.end(own);
      await t.enter(t.x, { checkoutRunId: null, executionRunId: null });
      await anHourGoesBy();
      await isRefused();
    }, 60_000);
    it("when a person closed the task after her message and opened it again", async () => {
      await stands(LAST);
      await says();
      ok(await close("done", t.asPerson()));
      ok(await close("todo", t.asPerson()));
      await anHourGoesBy();
      await isRefused();
    }, 60_000);
    it("when she opened the task again with her message", async () => {
      await stands(LAST);
      ok(await close("done", t.asPerson()));
      ok(await patch(t.asPerson(), { status: "todo", comment: "Please wait, April is missing." }));
      await anHourGoesBy();
      await isRefused();
    }, 60_000);
    it.each(WORDS)("for an agent that has no run and cancels it by the short way, while %s waits", async what => {
      await stands(LAST);
      await words(what);
      await anHourGoesBy();
      const answer = await short(byRun(null as never, t.colleague), "cancel", { reason: "Not needed any more." });
      expect({ status: answer.status, code: answer.body.details?.code }, JSON.stringify(answer.body).slice(0, 300)).toEqual({ status: 409, code: "person_message_waits" });
      expect((await t.task()).status).toBe("todo");
    }, 60_000);
    it("when it has been put aside since. Putting it aside goes through: her message waits there as well", async () => {
      await stands(LAST);
      await says();
      await anHourGoesBy();
      ok(await patch(t.as(t.yRun), { status: "backlog" }));
      await isRefused();
      await isRefused("cancelled");
      const deleted = await request(t.as(t.yRun)).delete(`/api/issues/${t.x}`);
      expect({ status: deleted.status, code: deleted.body.details?.code }).toEqual({ status: 409, code: "person_message_waits" });
    }, 60_000);
  });

  describe("goes through", () => {
    it.each(WORDS)("for a person, while %s waits", async what => {
      await stands(LAST);
      await words(what);
      await anHourGoesBy();
      await goesThrough("done", t.asPerson());
    }, 60_000);
    it.each(["a checkout", "a claim"] as const)("for an agent that has taken the task up itself, by %s", async way => {
      await stands(LAST);
      await says();
      await anHourGoesBy();
      const server = t.as(colleagueRun, t.colleague);
      await isRefused("done", server);
      if (way === "a checkout") ok(await request(server).post(`/api/issues/${t.x}/checkout`).send({ agentId: t.colleague, expectedStatuses: ["todo"] }));
      else await claims();
      await goesThrough("done", server);
    }, 60_000);
    it("for the worker that has claimed the task, when she writes during its work", async () => {
      await stands(LAST);
      await claims();
      await says();
      await anHourGoesBy();
      await isRefused();
      await goesThrough("done", t.as(colleagueRun, t.colleague));
    }, 60_000);
    it("when only another agent has written", async () => {
      await stands(LAST);
      await says(t.as(colleagueRun, t.colleague));
      await anHourGoesBy();
      await goesThrough();
    }, 60_000);
    it("when she wrote a note on the closed task, and somebody opened it again later", async () => {
      await stands(LAST);
      ok(await close("done", t.asPerson()));
      await says(t.asPerson(), "Thank you, that was quick.");
      await anHourGoesBy();
      ok(await close("todo", t.asPerson()));
      await anHourGoesBy();
      await goesThrough();
    }, 60_000);
    it("when she answered a card that nobody waits for", async () => {
      await stands(LAST);
      await answers("none");
      await set({ status: "todo" });
      await anHourGoesBy();
      await goesThrough();
    }, 60_000);
    it("when a person has the task", async () => {
      await stands(LAST);
      await says();
      await set({ assigneeUserId: t.person });
      await anHourGoesBy();
      await goesThrough();
    }, 60_000);
    it("when a run of the task's former agent has had her message, and the task stands in line again", async () => {
      const hers = await t.personWrites(), [carrier] = await t.runsWith(hers);
      await t.db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, carrier!.id));
      await set({ assigneeAgentId: null, status: "todo" });
      await t.enter(t.x, { checkoutRunId: null, executionRunId: null });
      await anHourGoesBy();
      await goesThrough();
    }, 60_000);
    it("when a person stopped the run that had her message, and the task went back in line", async () => {
      const hers = await t.personWrites(), [carrier] = await t.runsWith(hers);
      await t.heartbeat.cancelRun(carrier!.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.person } });
      await set({ assigneeAgentId: null, status: "todo" });
      await t.enter(t.x, { checkoutRunId: null, executionRunId: null });
      await anHourGoesBy();
      await goesThrough();
    }, 60_000);
  });
});
