// Fork: a task is Blocked and waits for other work. A turn on it is cut off although nobody pressed Stop: the driver ends it as cancelled, for
// example because the conversation could not be saved in time. The server held such a task for a person for good. Then neither the end of the other
// work nor a message started anything. Real queue, worker, PostgreSQL, object store, executor and Runner; the sandbox's provider and the model are
// stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { agents, heartbeatRunEvents, issueComments, issueRecoveryActions, issues, issueThreadInteractions, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";

const WORDS = "Can you look at April as well?", LATER = "And at May, please.", TOLD = "These messages may already stand in the turn that was cut.";
type By = { user: string } | { agent: string } | "system";

describeEmbeddedPostgres("a cut turn on a task that waits for other work", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  describe.each([["one server", ""], ["servers that share the work", "true"]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>), awaited: string;
    beforeEach(async () => {
      if (!boxSupported) return;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture);
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
      t.provider.reopenRecordedFolder = true;
      // One turn that goes well. Then the task waits for other work.
      await t.say("Check March.");
      await ended();
      expect((await t.runs())[0]!.status, (await t.runs())[0]!.error ?? "first turn").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
        { timeout: 60_000 }).toContain("current");
      awaited = randomUUID();
      await t.db.insert(issues).values({ id: awaited, companyId: t.companyId, title: "Close March", status: "in_progress", assigneeUserId: t.owner, responsibleUserId: t.owner });
      await issueService(t.db).update(t.issueId, { status: "blocked", blockedByIssueIds: [awaited] });
    });
    afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });

    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    const open = async () => (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status));
    const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);
    const told = async () => (await t.turns()).filter(turn => turn.text!.includes(TOLD)).length;
    /** What the server does by itself, now and later. */
    async function pass(...minutes: number[]) {
      for (const minute of [0, ...minutes]) {
        const at = new Date(Date.now() + minute * 60_000);
        await t.heartbeat.promoteDueScheduledRetries(at);
        await settleUnrecoverableExecutions(t.db, at);
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
        await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
        await ended();
      }
    }
    async function write(body: string, by: By = { user: t.owner }) {
      const actor = by === "system" ? { type: "system" as const, id: "notice" } : "user" in by ? { type: "user" as const, id: by.user } : { type: "agent" as const, id: by.agent };
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body, authorType: actor.type,
        ...(actor.type === "user" ? { authorUserId: actor.id } : actor.type === "agent" ? { authorAgentId: actor.id } : {}) }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: actor.type,
        requestedByActorId: actor.id, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    }
    /** The next turn is cut, and the server has let its run go. */
    async function cut(start: () => Promise<unknown>) {
      await t.cutNextTurn("cancelled");
      await start();
      await ended();
      expect((await t.runs())[1], "the cut run").toMatchObject({ status: "cancelled", nativeSessionId: (await t.runs())[0]!.nativeSessionId });
    }
    /** The awaited work is done, as its own page records it. */
    const finish = () => issueService(t.db).update(awaited, { status: "done" });
    async function sameConversation() {
      const [first, ...later] = await t.opens();
      expect(new Set(later.map(({ thread }) => thread)), "one conversation").toEqual(new Set(later.length ? [first!.thread] : []));
      expect(new Set((await t.runs()).map(run => run.nativeSessionId)).size).toBe(1);
    }

    boxIt("holds nothing, and starts when the other work is done", async () => {
      // It doesn't wait for this subtask, and nobody works on that.
      await t.db.insert(issues).values({ companyId: t.companyId, parentId: t.issueId, title: "Close May", status: "todo", responsibleUserId: t.owner });
      await cut(() => write("The server's own notice", "system"));
      expect(await open()).toEqual([]);
      await pass(3, 40);
      expect(await open()).toEqual([]);
      expect((await task()).status).toBe("blocked");
      expect(await t.runs(), "nothing starts while the other work goes on, and a notice is not sent again").toHaveLength(2);
      await finish();
      await pass(3, 40);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
      expect((await task()).status).not.toBe("blocked");
      await sameConversation();
    }, 420_000);

    boxIt("starts once when the other work ends during the cut turn", async () => {
      await cut(async () => {
        await t.waitForInput();
        const going = write("The server's own notice", "system");
        await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
        await finish();
        // The wake that the route sends for it waits behind the running turn.
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", requestedByActorType: "user",
          requestedByActorId: t.owner, payload: { issueId: t.issueId, resolvedBlockerIssueId: awaited, blockerIssueIds: [awaited] },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_blockers_resolved", source: "issue.blockers_resolved" } });
        await t.releaseAnswer();
        await going;
      });
      await pass(3, 40);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
      expect((await task()).status).not.toBe("blocked");
      await sameConversation();
    }, 420_000);

    boxIt.each(["a person", "another agent"])("asks the message of %s once more, and says that the turn before was cut", async who => {
      let by: By = { user: t.owner };
      if (who === "another agent") {
        by = { agent: randomUUID() };
        await t.db.insert(agents).values({ id: by.agent, companyId: t.companyId, name: "Lead", role: "ceo", status: "active", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
      }
      await cut(() => write(WORDS, by));
      await pass(3, 40);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
      expect([await t.heard(WORDS), await told()], "the cut turn, and one more that knows of it").toEqual([2, 1]);
      expect(await open()).toEqual([]);
      await sameConversation();
    }, 420_000);

    boxIt("asks it no third time when that turn is cut as well", async () => {
      await cut(async () => {
        await write(WORDS);
        await expect.poll(() => t.heard(WORDS), { timeout: 60_000 }).toBe(1);
        await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 60_000 }).not.toBe("running");
        await t.cutNextTurn("cancelled");
      });
      await pass(3, 40);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", "cancelled"]);
      expect(await open()).toEqual([]);
      await write(LATER);
      await pass();
      expect((await t.runs()).at(-1)!.status, "a new message is heard").toBe("succeeded");
      expect(await t.heard(WORDS), "the old one stands in the conversation").toBeLessThanOrEqual(3);
      await finish();
      await pass(3);
      expect((await task()).status).not.toBe("blocked");
    }, 420_000);

    boxIt.each(["during the cut turn", "after it"])("hears a message once that is written %s", async when => {
      await cut(async () => {
        if (when === "during the cut turn") await t.waitForInput();
        await write("The server's own notice", "system");
        if (when !== "during the cut turn") return;
        await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
        await write(LATER);
        // The one server lets it join the running turn. It is cut there, so it is asked once more.
        if (!shared) await expect.poll(async () => (await t.model()).filter(entry => entry.event === "steer").length, { timeout: 60_000 }).toBe(1);
        await t.releaseAnswer();
      });
      if (when === "after it") {
        // The task was let go. That holds also when the other work stands still since then.
        await t.db.update(issues).set({ status: "todo", assigneeUserId: null }).where(eq(issues.id, awaited));
        await write(LATER);
      }
      await pass(3, 40);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
      expect(await t.heard(LATER)).toBe(1);
      expect(await open()).toEqual([]);
      await sameConversation();
    }, 420_000);

    /** A person presses Stop on the page: the board's own route. */
    async function stop(runId: string) {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId],
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false } as never; next(); });
      app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
      app.use(errorHandler);
      const answer = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
      expect(answer.status, answer.body?.error).toBeLessThan(300);
    }

    boxIt.each(["while the turn is open", "as soon as the run shows its end", "when the task was let go already"])("starts nothing by itself after a person's Stop %s", async when => {
      let cutRun = "";
      await cut(async () => {
        await t.waitForInput();
        const going = write(WORDS);
        await expect.poll(() => t.heard(WORDS), { timeout: 60_000 }).toBe(1);
        cutRun = (await t.runs())[1]!.id;
        if (when === "while the turn is open") await stop(cutRun);
        await t.releaseAnswer();
        const ends = { timeout: 60_000, interval: 5 };
        if (when === "as soon as the run shows its end") await expect.poll(async () => (await t.runs())[1]!.status, ends).toBe("cancelled");
        if (when === "when the task was let go already") await expect.poll(async () => (await t.db.select().from(heartbeatRunEvents).where(and(
          eq(heartbeatRunEvents.runId, cutRun), eq(heartbeatRunEvents.eventType, "native.cut_turn_let_go")))).length, ends).toBe(1);
        if (when !== "while the turn is open") await stop(cutRun);
        await going;
      });
      await pass(3, 40);
      expect((await t.runs()).filter(run => run.status === "succeeded"), "only the turn before the cut").toHaveLength(1);
      expect(await t.heard(WORDS), "not asked again").toBe(1);
      expect((await task()).status).toBe("blocked");
      // A Stop that the open turn has answered leaves no hold: the end of the other work may start the task then, as before.
      if (when === "while the turn is open") return;
      expect((await open()).map(hold => hold.ownerType)).toEqual(["board"]);
      await finish();
      await pass(3, 40);
      expect((await t.runs()).filter(run => run.status === "succeeded")).toHaveLength(1);
      expect((await task()).status).toBe("blocked");
      await write(LATER);
      await pass();
      expect(await t.heard(LATER), "the person's next message goes on").toBe(1);
    }, 420_000);

    boxIt("lets a task go also behind many others that have to stay", async () => {
      await t.db.update(issues).set({ unblockDescriptor: { owner: "board", action: "Decide on March." } }).where(eq(issues.id, t.issueId));
      await cut(() => write(WORDS));
      const [held] = await open(), { id: runId, completionContractId } = (await t.runs())[1]!;
      // Thirty more tasks that were held in the same way, each newer, and before this one in the line.
      const others = Array.from({ length: 30 }, (_, n) => `0000000${shared ? 1 : 0}-0000-4000-8000-${String(n).padStart(12, "0")}`);
      for (const [n, other] of others.entries()) {
        const copy = (table: string, where: SQL, change: Record<string, unknown>) => t.db.execute(sql`insert into ${sql.raw(table)}
          select (jsonb_populate_record(source, ${JSON.stringify(change)}::jsonb)).* from ${sql.raw(table)} source where ${where}`);
        const id = randomUUID(), run = randomUUID(), result = randomUUID(), contract = randomUUID();
        await copy("issues", sql`source.id = ${t.issueId}`, { id, title: `Held ${n}`, execution_run_id: null, checkout_run_id: null });
        await copy("completion_contracts", sql`source.id = ${completionContractId}`, { id: contract, issue_id: id, supersedes_contract_id: null });
        await copy("heartbeat_runs", sql`source.id = ${runId}`, { id: run, completion_contract_id: contract, native_issue_id: id, issue_id: null, wakeup_request_id: null, context_snapshot: { issueId: id } });
        await copy("native_run_results", sql`source.run_id = ${runId}`, { id: result, run_id: run, issue_id: id, completion_contract_id: contract });
        await copy("native_run_finalizations", sql`source.run_id = ${runId}`, { run_id: run, issue_id: id, result_id: result, assessment_id: null, decision_id: null });
        await copy("issue_recovery_actions", sql`source.id = ${held!.id}`, { id: other, source_issue_id: id, created_at: new Date(Date.now() + 60_000).toISOString(),
          fingerprint: `native-continuation:${run}`, evidence: { ...held!.evidence, runId: run } });
      }
      const stillHeld = async () => (await t.db.select().from(issueRecoveryActions).where(and(inArray(issueRecoveryActions.id, others), eq(issueRecoveryActions.status, "active")))).length;
      await settleUnrecoverableExecutions(t.db, new Date());
      expect([(await open()).length, await stillHeld()]).toEqual([1, 30]);
      await t.db.update(issues).set({ unblockDescriptor: null }).where(eq(issues.id, t.issueId));
      await pass();
      expect([await open(), await stillHeld()], "this one alone").toEqual([[], 30]);
      expect((await t.runs()).filter(run => run.nativeIssueId === t.issueId).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
      expect(await t.heard(WORDS)).toBe(2);
    }, 420_000);

    boxIt.each(["the other work is not live", "the board has to act", "a question of the agent is open"])("keeps the hold while %s, and goes on after that", async why => {
      const now: Record<string, () => Promise<unknown>> = {
        "the other work is not live": () => t.db.update(issues).set({ status: "todo", assigneeUserId: null }).where(eq(issues.id, awaited)),
        "the board has to act": () => t.db.update(issues).set({ unblockDescriptor: { owner: "board", action: "Decide on March." } }).where(eq(issues.id, t.issueId)),
        "a question of the agent is open": () => t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
          status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, payload: { version: 1, questions: [{ id: "q1", prompt: "Which April?", selectionMode: "single", options: [{ id: "a", label: "This one" }] }] } as never }),
      };
      // A person's own message takes the place of an open question. So there it is a turn without one.
      const asked = why !== "a question of the agent is open";
      await now[why]!();
      await cut(() => write(WORDS, asked ? undefined : "system"));
      await pass(3, 40);
      expect((await open()).map(hold => hold.ownerType)).toEqual(["board"]);
      expect(await t.runs()).toHaveLength(2);
      await t.db.update(issues).set({ status: "in_progress", assigneeUserId: t.owner }).where(eq(issues.id, awaited));
      await t.db.update(issues).set({ unblockDescriptor: null }).where(eq(issues.id, t.issueId));
      await t.db.update(issueThreadInteractions).set({ status: "cancelled", resolvedAt: new Date() }).where(eq(issueThreadInteractions.issueId, t.issueId));
      await pass();
      await pass();
      expect(await open(), "as for a task that an older server left held").toEqual([]);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", ...(asked ? ["succeeded"] : [])]);
      expect(await t.heard(WORDS)).toBe(asked ? 2 : 1);
      expect((await task()).status).toBe("blocked");
      await finish();
      await pass(3);
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
      expect((await task()).status).not.toBe("blocked");
    }, 420_000);
  });
});
