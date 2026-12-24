// Real PostgreSQL, heartbeat, Runner process, task route and attention feed. The provider behind the Runner is a stand-in. No run is
// inserted: the server's own scheduler makes the retry of a failed start beside the run that a comment has started meanwhile.
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { eq } from "drizzle-orm";
import { issueComments, issues, statusDecisions } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { attentionService } from "../attention.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("a task whose run stops at the tool-call limit while an older run of the task still waits", () => {
  const open = piConversationFixture();

  realProcessIt("stays on the timer that the older run sets, and the timer starts its run", async () => {
    const t = await open();
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    const run = async (id: string) => (await t.runs()).find(row => row.id === id)!;

    // A start of the task fails before its turn.
    t.edits.beforeDispatch = async () => { throw new Error("The environment could not be prepared."); };
    await t.wake();
    t.edits.beforeDispatch = undefined;
    const failed = (await t.runs()).at(-1)!;
    expect(failed.status).toBe("failed");

    // A comment starts a run. While it opens, the server also schedules the retry of the failed start.
    await writeFile(t.mode, "cap");
    const seen: { older?: string; continuation?: string } = {};
    const nextCheckAt = new Date(Date.now() + 3_600_000);
    t.edits.duringSetup = async () => {
      const retry = await t.heartbeat.scheduleBoundedRetry(failed.id);
      if (retry.outcome !== "scheduled") throw new Error(`The retry was not scheduled: ${retry.outcome}`);
      seen.older = retry.run.id;
      await t.heartbeat.promoteDueScheduledRetries(retry.run.scheduledRetryAt!);
      // The older run starts after the limit. It asks somebody, sets the task's timer and ends.
      t.edits.duringSetup = async () => {
        t.edits.duringSetup = undefined;
        await writeFile(t.mode, "ok");
        const waiting = (await t.runs()).find(row => row.scheduledRetryReason === "pi_tool_call_limit_reached")!;
        seen.continuation = waiting.id;
        expect(waiting.createdAt.getTime()).toBeGreaterThan((await run(seen.older!)).createdAt.getTime());
        await t.heartbeat.promoteDueScheduledRetries(waiting.scheduledRetryAt!);
        expect(await run(waiting.id)).toMatchObject({ status: "cancelled", startedAt: null });
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: t.agentId, runId: seen.older! };
          next();
        });
        app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1]));
        app.use(errorHandler);
        const saved = await request(app).patch(`/api/issues/${t.issueId}`)
          .send({ executionPolicy: { monitor: { nextCheckAt: nextCheckAt.toISOString(), notes: "Read the answer." } } });
        expect(saved.status, JSON.stringify(saved.body)).toBe(200);
        const path = join(t.root, "reply.json"), report = JSON.parse(await readFile(path, "utf8"));
        report.reportedWorkDisposition = "yielded";
        report.continuation = { kind: "monitor", idempotencyKey: "check-the-answer", summary: "Read the answer when the timer is due." };
        report.completionClaim.objectiveSatisfied = false;
        for (const criterion of report.completionClaim.criteria) criterion.status = "not_satisfied";
        report.completionClaim.remainingWork = [{ description: "Read the answer", blocksCompletion: true }];
        await writeFile(path, JSON.stringify(report));
      };
    };
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user",
      authorUserId: t.owner, body: "Check the violet ledger" }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
    await t.drain();
    expect(seen.continuation, "the older run went on after the limit").toBeDefined();
    expect(await run(seen.older!)).toMatchObject({ status: "succeeded", runtimeMode: "native" });
    expect(await t.db.select().from(statusDecisions).where(eq(statusDecisions.runId, seen.older!))).toMatchObject([{ reasonCode: "scheduled_monitor_waiting" }]);

    // The recovery pass finds the unstarted continuation as the task's newest run.
    await t.heartbeat.reconcileStrandedAssignedIssues();
    const feed = await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "mine" });
    expect.soft(feed.items.filter(item => item.subject.id === t.issueId).map(item => item.whyNow), "cards for the person").toEqual([]);
    expect.soft(await task()).toMatchObject({ status: "in_progress", unblockDescriptor: null, monitorNextCheckAt: nextCheckAt });

    const before = (await t.runs()).length;
    await t.heartbeat.tickIssueMonitors(new Date(nextCheckAt.getTime() + 1_000));
    const after = await t.drain();
    expect(after.slice(before).map(row => [row.contextSnapshot?.wakeReason, row.status]), "the timer's run").toEqual([["issue_monitor_due", "succeeded"]]);
  }, 120_000);
});
