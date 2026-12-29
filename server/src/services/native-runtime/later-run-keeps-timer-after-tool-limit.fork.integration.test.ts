// Real PostgreSQL, heartbeat, Runner process, task route and attention feed, and another server in a process of its own. The provider
// behind the Runner is a stand-in. No run is inserted and no retry is asked for: a person closes the task that this one waits for.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { expect, onTestFinished } from "vitest";
import { eq } from "drizzle-orm";
import { issueComments, issueRelations, issues, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { attentionService } from "../attention.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

function anotherServer(databaseUrl: string) {
  const child = spawn(process.execPath, ["--import", import.meta.resolve("tsx"),
    join(import.meta.dirname, "../../__tests__/helpers/another-server-closes-task.fork.ts")],
  { env: { ...process.env, PEER_DATABASE_URL: databaseUrl }, stdio: ["pipe", "pipe", "pipe"] });
  let out = "", errors = "";
  child.stdout.setEncoding("utf8").on("data", part => { out += part; });
  child.stderr.setEncoding("utf8").on("data", part => { errors += part; });
  const said = (word: string) => new Promise<void>((resolve, reject) => {
    const look = () => { if (out.includes(`${word}\n`)) resolve(); };
    child.stdout.on("data", look);
    child.once("close", code => { look(); reject(new Error(`the other server ended with ${code}: ${errors}`)); });
  });
  const ready = said("READY"), done = said("DONE");
  ready.catch(() => undefined);
  done.catch(() => undefined);
  return { ready, closes: async (what: Record<string, string>) => { child.stdin.write(`${JSON.stringify(what)}\n`); await done; }, stop: () => { child.kill("SIGKILL"); } };
}

describeEmbeddedPostgres("a task whose run stops at the tool-call limit while an older run of the task still waits", () => {
  const open = piConversationFixture();

  realProcessIt("stays on the timer that the older run sets, and the timer starts its run", async () => {
    const t = await open();
    const { user, pass, host, port, database } = t.db.$client.options;
    const other = anotherServer(`postgres://${user}:${pass}@${host[0]}:${port[0]}/${database}`);
    onTestFinished(other.stop);
    await other.ready;
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    const setTimer = async (runId: string, nextCheckAt: Date) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: t.agentId, runId }; next(); });
      app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      const saved = await request(app).patch(`/api/issues/${t.issueId}`)
        .send({ executionPolicy: { monitor: { nextCheckAt: nextCheckAt.toISOString(), notes: "Read the answer." } } });
      expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    };
    /** Holds the task's folder in its save, as a large folder does: the provider is done, and the result isn't applied yet. */
    const whileSaving = async (runId: string, act: () => Promise<void>) => {
      for (;;) {
        const acted = await t.db.transaction(async tx => {
          const [row] = await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
          if (row?.phase === "committed") return true; // Too late: "the other server made a second run" fails below.
          if (row?.phase !== "workspace_finalizing" || row.leaseOwner !== null) return false;
          await act();
          return true;
        });
        if (acted) return;
        await new Promise(resolve => setTimeout(resolve, 5));
      }
    };

    // The task waits for another one. A comment starts a run all the same, and it works until the limit. While it's being saved, a
    // person closes the other task, and the server that hears it makes the run that this news needs.
    const blocker = randomUUID();
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Ask the bank", status: "in_progress", priority: "medium",
      assigneeUserId: t.owner, createdByUserId: t.owner, responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    await writeFile(t.mode, "cap");
    const nextCheck = new Date(Date.now() + 3_600_000);
    const seen: { older?: string; continuation?: string; saving?: Promise<void> } = {};
    t.edits.duringSetup = async () => {
      const capped = (await t.runs()).at(-1)!;
      seen.saving = whileSaving(capped.id, async () => {
        await other.closes({ companyId: t.companyId, userId: t.owner, taskId: blocker, waitingTaskId: t.issueId });
        seen.older = (await t.runs()).find(row => row.contextSnapshot?.wakeReason === "issue_blockers_resolved")?.id;
      });
      // The older run starts after the limit. It asks somebody, sets the task's timer and ends.
      t.edits.duringSetup = async () => {
        t.edits.duringSetup = undefined;
        await writeFile(t.mode, "ok");
        const all = await t.runs(), waiting = all.find(row => row.scheduledRetryReason === "pi_tool_call_limit_reached")!;
        seen.continuation = waiting.id;
        expect(waiting.createdAt.getTime()).toBeGreaterThan(all.find(row => row.id === seen.older)!.createdAt.getTime());
        await t.heartbeat.promoteDueScheduledRetries(waiting.scheduledRetryAt!);
        expect((await t.runs()).find(row => row.id === waiting.id)).toMatchObject({ status: "cancelled", startedAt: null });
        await setTimer(seen.older!, nextCheck);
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
    await seen.saving;
    await t.drain();
    expect(seen.older, "the other server made a second run").toBeDefined();
    expect(seen.continuation, "the older run went on after the limit").toBeDefined();
    expect((await t.runs()).find(row => row.id === seen.older)).toMatchObject({ status: "succeeded", runtimeMode: "native" });
    expect(await t.db.select().from(statusDecisions).where(eq(statusDecisions.runId, seen.older!))).toMatchObject([{ reasonCode: "scheduled_monitor_waiting" }]);

    // The recovery pass finds the unstarted continuation as the task's newest run.
    await t.heartbeat.reconcileStrandedAssignedIssues();
    const feed = await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "mine" });
    expect.soft(feed.items.filter(item => item.subject.id === t.issueId).map(item => item.whyNow), "cards for the person").toEqual([]);
    expect.soft(await task()).toMatchObject({ status: "in_progress", unblockDescriptor: null, monitorNextCheckAt: nextCheck });

    const before = (await t.runs()).length;
    await t.heartbeat.tickIssueMonitors(new Date(nextCheck.getTime() + 1_000));
    const after = await t.drain();
    expect(after.slice(before).map(row => [row.contextSnapshot?.wakeReason, row.status]), "the timer's run").toEqual([["issue_monitor_due", "succeeded"]]);
  }, 240_000);
});
