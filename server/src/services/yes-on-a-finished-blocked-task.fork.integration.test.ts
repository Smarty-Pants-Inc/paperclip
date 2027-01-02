// Fork: a person's yes waits behind a turn, and that turn sets the task to Done while another open task still blocks it. Real route, queue,
// heartbeat, PostgreSQL and Runner. Only the provider is a stand-in; it writes down what each turn got.
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentWakeupRequests, issueComments, issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { longTaskConversation } from "../__tests__/helpers/long-task-conversation.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../__tests__/helpers/native-restart.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getStorageService } from "../storage/index.js";

describeEmbeddedPostgres("a person's yes behind a turn that finishes the task while another task blocks it", () => {
  const fixture = nativeRestartFixture();

  /** The turn for her message is at work. She decides on the card, and then the agent sets the task to Done. */
  async function finishedInFront(options: { kind?: "request_confirmation" | "request_checkbox_confirmation"; decision?: "accept" | "reject";
    askedByFormerAgent?: boolean } = {}) {
    const t = await longTaskConversation(fixture, { history: 2, bytes: 80, runs: 1, actionsPerRun: 0 });
    const { db, companyId, issueId, agentId, person } = t;
    const [other] = await db.insert(issues).values({ companyId, title: "Get the March file", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: other!.id, relatedIssueId: issueId, type: "blocks" });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, getStorageService(), {}), errorHandler);
    const box = options.kind === "request_checkbox_confirmation";
    const [former] = options.askedByFormerAgent ? await db.insert(agents).values({ companyId, name: "Former", role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {} }).returning() : [];
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: options.kind ?? "request_confirmation",
      createdByAgentId: former?.id ?? agentId, sourceRunId: t.earlierRuns[0], continuationPolicy: "wake_assignee", title: "File the ledger?",
      payload: { version: 1, prompt: "File the ledger?", ...(box ? { options: [{ id: "march", label: "March" }] } : {}) } }).returning();
    const requests = () => db.select({ status: agentWakeupRequests.status, error: agentWakeupRequests.error }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'interactionId' = ${card!.id}`));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const finish = () => db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, issueId));
    /** The task's status as each turn begins. */
    const began: string[] = [];
    t.hooks.beforeSelection = async () => {
      began.push((await task()).status);
      if (began.length === 1) {
        const saved = await request(app).post(`/api/issues/${issueId}/interactions/${card!.id}/${options.decision ?? "accept"}`).send(box ? { selectedOptionIds: ["march"] } : {});
        expect(saved.status, JSON.stringify(saved.body)).toBe(200);
        expect(await requests()).toEqual([{ status: "deferred_issue_execution", error: null }]);
        await finish();
      }
    };
    const go = async () => {
      do { await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions(); await t.heartbeat.resumeDeferredExecutionReceipts(); } while ((await t.runs()).some(run => run.status === "queued"));
    };
    await t.wake((await t.say("Check April.")).id);
    await go();
    return { ...t, began, finish, requests, cardId: card!.id, otherId: other!.id, status: async () => (await task()).status,
      lines: async () => (await db.select({ body: issueComments.body }).from(issueComments).where(and(eq(issueComments.issueId, issueId),
        eq(issueComments.authorType, "system")))).map(row => row.body),
      cardRuns: async () => (await t.runs()).filter(run => run.contextSnapshot?.interactionId === card!.id),
      /** Four hours pass, and the server looks after its tasks as it does all day. */
      async later() {
        for (let round = 0; round < 4; round++) {
          const by = sql.raw("interval '1 hour'");
          await db.execute(sql`update heartbeat_runs set created_at = created_at - ${by}, started_at = started_at - ${by}, finished_at = finished_at - ${by}, updated_at = updated_at - ${by} where company_id = ${companyId}`);
          await db.execute(sql`update agent_wakeup_requests set requested_at = requested_at - ${by}, finished_at = finished_at - ${by}, updated_at = updated_at - ${by} where company_id = ${companyId}`);
          await db.execute(sql`update issue_thread_interactions set created_at = created_at - ${by}, resolved_at = resolved_at - ${by}, updated_at = updated_at - ${by} where company_id = ${companyId}`);
          await db.execute(sql`update issues set updated_at = updated_at - ${by}, completed_at = completed_at - ${by} where company_id = ${companyId}`);
          await t.heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
          await go();
        }
      } };
  }

  realProcessIt.each([["request_confirmation", "blocked"], ["request_checkbox_confirmation", "blocked"], ["request_confirmation", "done"]] as const)(
    "the yes gets a turn of its own, once, while the task waits on for the other one: %s, and the task ends as %s", async (kind, end) => {
      const t = await finishedInFront({ kind });
      const once = async () => {
        expect((await t.cardRuns()).map(run => [run.status, run.contextSnapshot?.dependencyBlockedInteraction, run.contextSnapshot?.unresolvedBlockerIssueIds]))
          .toEqual([["succeeded", true, [t.otherId]]]);
        expect(await t.requests()).toEqual([{ status: "completed", error: null }]);
        expect(await t.turns()).toHaveLength(2);
      };
      await once();
      expect(await t.status()).toBe("blocked");
      expect(t.began).toEqual(["blocked", "blocked"]);
      expect((await t.turns())[1]!.text.replaceAll("\\", "")).toContain(`{"id":"${t.cardId}","kind":"${kind}","status":"accepted"`);
      if (end === "done") await t.finish();
      await t.later();
      await once();
      expect(await t.status()).toBe(end);
      expect((await t.lines()).filter(line => line.includes("wasn't carried out"))).toEqual([]);
    }, 180_000);

  realProcessIt("a yes to a former agent's card can't start this one: the task stays Done, and its page says once that the yes wasn't carried out", async () => {
    const t = await finishedInFront({ askedByFormerAgent: true });
    await t.later();
    expect(await t.cardRuns()).toEqual([]);
    expect(await t.turns()).toHaveLength(1);
    expect(await t.status()).toBe("done");
    expect(await t.lines()).toEqual([expect.stringMatching(/^Your yes wasn't carried out: /)]);
  }, 180_000);

  realProcessIt("a No orders no work: the task stays Done, and its page says that no turn was started", async () => {
    const t = await finishedInFront({ decision: "reject" });
    await t.later();
    expect(await t.cardRuns()).toEqual([]);
    expect(await t.status()).toBe("done");
    expect(await t.lines()).toEqual([expect.stringMatching(/^No turn was started for your answer: /)]);
  }, 180_000);
});
