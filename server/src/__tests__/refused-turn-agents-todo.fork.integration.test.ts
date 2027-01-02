// Fork integration test (real PostgreSQL, the real routes, queue, heartbeat and executor; a scripted provider that refuses as the
// Pi driver reports it): a task whose text a provider refused is held for a person, and no agent's "To do" starts it again.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { policyRefusalBlocksAgentComment } from "../services/issue-comment-wakeup.js";
import { issueService } from "../services/issues.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const SOL = "gateway/gpt-6.1-sol", GEMINI = "gateway/gemini-neon", OPUS = "gateway/claude-opus-5-5", SECOND_GPT = "gateway/gpt-6.2-sol";
type Who = "another agent" | "the task's own agent" | "a person";

describe.skipIf(!support.supported)("an agent sets a task to 'To do' whose text was refused (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  afterEach(() => { vi.unstubAllEnvs(); });
  const model = (launch: { provider: unknown }) => (launch.provider as { model: string }).model;
  const models = (t: Seeded) => t.turns.map(turn => model(turn.program.launch));
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;

  /** One turn that works, then OpenAI's flag, after some work: the task is held. */
  async function held(list: { from: string; to: string }[] = [], refused = [SOL], first = SOL, output = "I looked at the files.") {
    const t = await seed({ bindAgent: false, model: first });
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: list } });
    expectStarted(await t.run(), null);
    t.gate.refuses = launch => refused.includes(model(launch)) ? FLAGGED : null;
    t.gate.speaksFirst = output || undefined;
    await t.run();
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    const lead = randomUUID(), other = randomUUID();
    await t.db.insert(agents).values({ id: lead, companyId: t.companyId, name: "Lead", role: "ceo", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Look after the others", status: "in_progress", assigneeAgentId: lead, responsibleUserId: t.owner });
    // The agents' own runs work on something else. The routes' server doesn't know the scripted provider: the worker's own run fills
    // its only place, so that whatever a request starts begins on the server that does.
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const writes = async (agentId: string, issueId: string | null) => (await t.db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: t.companyId, agentId, ...(issueId ? { issueId } : {}),
      status: "running", startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: issueId ? { issueId } : {} }).returning())[0]!;
    let own = await writes(t.agentId, null), others = await writes(lead, other);
    const api = (who: Who) => {
      const app = express(), run = who === "another agent" ? others : own;
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = who === "a person" ? { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
          memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }
          : { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: run.agentId, runId: run.id };
        next();
      });
      app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      return request(app);
    };
    const patch = async (who: Who, body: Record<string, unknown>) => {
      const { status, body: answer } = await api(who).patch(`/api/issues/${t.issueId}`).send(body);
      // The route asks for the start after its answer.
      if (status === 200 && body.status === "todo") await expect.poll(async () => (await t.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${t.issueId}`,
        eq(heartbeatRuns.status, "queued")))).length, { timeout: 20_000 }).toBe(1);
      return { status, answer };
    };
    /** The writers' own runs end, and the server looks twice for tasks that nobody works on. */
    const passes = async () => {
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
      for (let pass = 0; pass < 2; pass++) {
        await t.heartbeat.resumeQueuedRuns();
        await t.heartbeat.drainActiveRunExecutions();
        await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      }
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      own = await writes(t.agentId, null); others = await writes(lead, other);
    };
    /** A comment, and the wake that the route asks for. */
    const says = async (actor: { agentId: string } | { userId: string }) => {
      const kind = "agentId" in actor ? "agent" as const : "user" as const;
      const comment = await issueService(t.db).addComment(t.issueId, "My part is ready.", actor, { clientRequestId: randomUUID(), authorType: kind });
      await t.heartbeat.wakeup(t.agentId, { reason: "issue_commented", source: "automation", triggerDetail: "system", requestedByActorType: kind, requestedByActorId: "agentId" in actor ? actor.agentId : actor.userId,
        payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_commented", wakeCommentId: comment.id } });
      await passes();
    };
    return { ...t, lead, other, writes, api, patch, passes, says };
  }
  const REFUSED = { status: 409, answer: { error: expect.stringMatching(/^A model refused this task's text, .* A person can start it/), details: { code: "refused_text_stands" } } };

  describe.each([["one server", ""], ["several servers share the work", "true"]])("%s", (_name, shared) => {
    it.each([["another agent", "todo"], ["another agent", "in_progress"], ["the task's own agent", "todo"], ["the task's own agent", "in_progress"]] as const)(
      "%s sets %s: it hears why not, and the refused text is not asked again; a person's To do starts the task", async (who, status) => {
        const t = await held(), before = await task(t);
        const wakes = async () => (await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).length, asked = await wakes();
        vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
        const answer = await t.patch(who, { status });
        vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
        await t.passes();
        expect.soft(models(t), "no turn with the refused text").toEqual([SOL, SOL]);
        expect(answer).toMatchObject(REFUSED);
        expect(await wakes(), "the server's own looks ask for nothing").toBe(asked);
        expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: before.unblockDescriptor, statusVersion: before.statusVersion });
        t.gate.refuses = undefined;
        expect(await t.patch("a person", { status: "todo" })).toMatchObject({ status: 200 });
        await t.passes();
        expect(models(t)).toEqual([SOL, SOL, SOL]);
        expect(t.turns.at(-1)!.how).toBe("recovered");
      }, 180_000);
  });

  it("the task's own agent takes it by a checkout: the same", async () => {
    const t = await held();
    const { status, body } = await t.api("the task's own agent").post(`/api/issues/${t.issueId}/checkout`).send({ agentId: t.agentId, expectedStatuses: ["todo", "blocked"] });
    await t.passes();
    expect.soft(models(t), "no turn with the refused text").toHaveLength(2);
    expect({ status, answer: body }).toMatchObject(REFUSED);
    expect((await task(t)).status).toBe("blocked");
  }, 180_000);

  it.each(["done", "backlog", "in_review"] as const)("the task went to %s in between: an agent's To do does not start it either", async between => {
    const t = await held();
    await issueService(t.db).update(t.issueId, { status: between, actorUserId: t.owner });
    const answer = await t.patch("another agent", { status: "todo" });
    await t.passes();
    expect.soft(models(t), "no turn with the refused text").toHaveLength(2);
    expect(answer).toMatchObject(REFUSED);
    expect((await task(t)).status).not.toBe("todo");
  }, 180_000);

  it("the task is done, and an agent's comment asks to take it up again: the comment is kept, and the task stays done", async () => {
    const t = await held();
    await issueService(t.db).update(t.issueId, { status: "done", actorUserId: t.owner });
    const { status, body } = await t.api("another agent").post(`/api/issues/${t.issueId}/comments`).send({ body: "My part is ready.", resume: true });
    expect(status, JSON.stringify(body)).toBe(201);
    expect((await task(t)).status).toBe("done");
    expect(await t.patch("another agent", { comment: "Mine too.", resume: true })).toMatchObject({ status: 200, answer: { status: "done" } });
    await t.passes();
    expect(models(t), "no turn with the refused text").toHaveLength(2);
  }, 180_000);

  it("the task is in review: an agent's comment does not start it, and a person's does", async () => {
    const t = await held();
    await issueService(t.db).update(t.issueId, { status: "in_review", actorUserId: t.owner });
    await t.says({ agentId: t.lead });
    expect(models(t), "no turn with the refused text").toHaveLength(2);
    t.gate.refuses = undefined;
    await t.says({ userId: t.owner });
    expect(models(t)).toHaveLength(3);
  }, 180_000);

  it("a comment in the same request is not kept, and the answer says so; the comment alone is, and starts nothing", async () => {
    const t = await held(), written = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.body === "My part is ready.");
    const both = await t.patch("another agent", { status: "todo", comment: "My part is ready." });
    expect(both).toMatchObject(REFUSED);
    expect(both.answer.error).toContain("Nothing of this change was saved.");
    expect(await written()).toHaveLength(0);
    expect(await t.patch("another agent", { comment: "My part is ready." })).toMatchObject({ status: 200 });
    expect(await written()).toHaveLength(1);
    await t.passes();
    expect.soft(models(t), "no turn with the refused text").toHaveLength(2);
  }, 180_000);

  it("a link to another task raises the version of the held task: an agent's comment and its To do still do not start it", async () => {
    // The refusal came before any output.
    const t = await held([], [OPUS], OPUS, ""), before = await task(t);
    expect(models(t)).toEqual([OPUS, OPUS]);
    await issueService(t.db).update(t.issueId, { status: "blocked", blockedByIssueIds: [t.other], actorAgentId: t.lead });
    expect((await task(t)).statusVersion).toBeGreaterThan(before.statusVersion);
    expect(await t.patch("another agent", { comment: "My part is ready." })).toMatchObject({ status: 200 });
    await t.says({ agentId: t.lead });
    await issueService(t.db).update(t.issueId, { blockedByIssueIds: [], actorAgentId: t.lead });
    expect(await t.patch("another agent", { status: "todo" })).toMatchObject(REFUSED);
    await t.passes();
    expect(models(t), "no turn with the refused text").toEqual([OPUS, OPUS]);
    expect((await task(t)).status).toBe("blocked");
  }, 180_000);

  it("the same request names a result schema, which has a check of its own under that lock: both are asked", async () => {
    const t = await held();
    const answer = await t.patch("another agent", { status: "todo", resultSchemaRef: null });
    await t.passes();
    expect.soft(models(t), "no turn with the refused text").toHaveLength(2);
    expect(answer).toMatchObject(REFUSED);
    expect((await task(t)).status).toBe("blocked");
  }, 180_000);

  it("the task is held while the agent's change is on its way: it is asked under the task's lock", async () => {
    const t = await held();
    // Whoever holds the task has its row, and has not committed yet: the route still reads the task as it was.
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
    const waits = async () => (await t.db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length;
    const answer = await t.db.transaction(async tx => {
      await tx.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
      const asked = t.patch("another agent", { status: "todo" });
      await expect.poll(waits, { timeout: 20_000 }).toBeGreaterThan(0);
      return { asked };
    });
    expect(await answer.asked).toMatchObject(REFUSED);
    await t.passes();
    expect.soft(models(t), "no turn with the refused text").toHaveLength(2);
    expect((await task(t)).status).toBe("blocked");
  }, 180_000);

  describe("what lifts it", () => {
    const startsBy = async (t: Awaited<ReturnType<typeof held>>, body: Record<string, unknown> = {}) => {
      t.gate.refuses = undefined;
      const answer = await t.patch("another agent", { status: "todo", ...body });
      expect(answer.status, JSON.stringify(answer.answer)).toBe(200);
      await t.passes();
    };

    it("another agent on a different model gets the task, in the same request", async () => {
      const t = await held(), next = randomUUID();
      const [worker] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
      await t.db.insert(agents).values({ ...worker!, id: next, name: "Second worker", adapterConfig: { ...worker!.adapterConfig, model: OPUS } });
      await t.writes(next, null);
      await startsBy(t, { assigneeAgentId: next });
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
      expect(t.turns.at(-1)!.how).toBe("opened");
    }, 180_000);

    it.each(["in the agent's settings", "on the task", "on the task, in the same request"])("another model %s: To do starts it, and an agent's comment may", async where => {
      const t = await held(), assigneeAdapterOverrides = { adapterConfig: { model: OPUS, piRpcThinkingLevel: "high" } };
      expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(true);
      if (where === "in the agent's settings") await t.saveSettings({ model: OPUS });
      if (where === "on the task") await issueService(t.db).update(t.issueId, { assigneeAdapterOverrides, actorUserId: t.owner });
      if (!where.endsWith("request")) expect(await policyRefusalBlocksAgentComment(t.db, await task(t))).toBe(false);
      await startsBy(t, where.endsWith("request") ? { assigneeAdapterOverrides } : {});
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
    }, 180_000);

    it("another model on the task: an agent's comment starts it there", async () => {
      const t = await held();
      await issueService(t.db).update(t.issueId, { assigneeAdapterOverrides: { adapterConfig: { model: OPUS, piRpcThinkingLevel: "high" } }, actorUserId: t.owner });
      await t.says({ agentId: t.lead });
      expect(models(t)).toEqual([SOL, SOL, OPUS]);
    }, 180_000);

    it("another setting than the model does not", async () => {
      const t = await held();
      await t.saveSettings({ piRpcThinkingLevel: "low" });
      expect(await t.patch("another agent", { status: "todo" })).toMatchObject(REFUSED);
    }, 180_000);

    it("a fresh session", async () => {
      const t = await held();
      await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
      await startsBy(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(t.turns.at(-1)!.how).toBe("opened");
    }, 180_000);

    it("a turn that worked", async () => {
      const t = await held();
      t.gate.refuses = undefined;
      await t.patch("a person", { status: "todo" });
      await t.passes();
      await issueService(t.db).update(t.issueId, { status: "blocked", actorAgentId: t.lead, unblockDescriptor: { owner: { agentId: t.lead }, action: "Wait for my part." } });
      expect(models(t)).toHaveLength(3);
      await startsBy(t);
      expect(models(t)).toHaveLength(4);
    }, 180_000);
  });

  it("after the same model succeeds, later agent comments start normally", async () => {
    const t = await held();
    t.gate.refuses = undefined;
    expect((await t.patch("a person", { status: "todo" })).status).toBe(200);
    await t.passes();
    expect(models(t)).toEqual([SOL, SOL, SOL]);
    const lastProviderRun = async () => (await t.runs()).find(run => run.id === t.turns.at(-1)?.runId);
    expect((await lastProviderRun())?.status).toBe("succeeded");
    for (let n = 0; n < 2; n++) {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.says({ agentId: t.lead });
      expect(models(t)).toHaveLength(4 + n);
      expect((await lastProviderRun())?.status).toBe("succeeded");
    }
  }, 180_000);

  describe("the server had changed the model, and that one refused too", () => {
    const LIST = [{ from: OPUS, to: SECOND_GPT }];
    it("the choice of the server stands: the text would go to the same model again", async () => {
      const t = await held(LIST, [OPUS, SECOND_GPT], OPUS);
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT]);
      expect(await t.patch("another agent", { status: "todo" })).toMatchObject(REFUSED);
      await t.passes();
      expect(models(t)).toHaveLength(3);
    }, 180_000);

    it("the agent's settings name a third one, which ends that choice: To do starts the task there", async () => {
      const t = await held(LIST, [OPUS, SECOND_GPT], OPUS);
      // Another task has already established which model answers this name.
      const known = await seed({ bindAgent: false, model: GEMINI });
      known.gate.answers = () => GEMINI.split("/")[1]!;
      expectStarted(await known.run(), null);
      await t.saveSettings({ model: GEMINI });
      expect(await t.patch("another agent", { status: "todo" })).toMatchObject({ status: 200 });
      await t.passes();
      expect(models(t)).toEqual([OPUS, OPUS, SECOND_GPT, GEMINI]);
    }, 180_000);
  });
});
