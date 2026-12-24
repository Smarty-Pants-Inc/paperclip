import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, like, sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describe("the last blocker finishes during an assignee's turn", () => {
  const pg = useEmbeddedPostgres("blockers-resolved-live-");

  async function fixture() {
    const { db } = pg;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Waiting for a dependency");
    const now = new Date();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const app = routeApp(db, actor, issueRoutes);
    const dir = await mkdtemp(join(tmpdir(), "dependency-wake-"));
    const gate = join(dir, "release");
    const program = join(dir, "turn.mjs");
    await writeFile(program, `
      import { existsSync, watch, writeFileSync } from "node:fs";
      const id = process.env.PAPERCLIP_RUN_ID;
      const released = () => existsSync("release") || existsSync("release-" + id);
      const observer = watch(".", () => { if (released()) observer.close(); });
      writeFileSync(id, "started");
      if (released()) observer.close();
    `);
    async function worker(name: string) {
      const id = randomUUID();
      await db.insert(agents).values({ id, companyId, name, role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: process.execPath, args: [program], cwd: dir, timeoutSec: 60 },
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 2 } } });
      return id;
    }
    const agentId = await worker("Worker");
    const blockerId = randomUUID(), issueId = randomUUID();
    await db.insert(issues).values([
      { companyId, id: blockerId, title: "Prerequisite", status: "todo" },
      { companyId, id: issueId, title: "Waiting", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId },
    ]);
    await request(app).patch(`/api/issues/${issueId}`).send({ status: "blocked", blockedByIssueIds: [blockerId] }).expect(200);
    const runs = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, issueId: heartbeatRuns.issueId,
      wakeId: heartbeatRuns.wakeupRequestId, reason: sql`${heartbeatRuns.contextSnapshot}->>'wakeReason'`,
      blocker: sql`${heartbeatRuns.contextSnapshot}->>'resolvedBlockerIssueId'` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(heartbeatRuns.createdAt);
    const wakes = () => db.select({ id: agentWakeupRequests.id, runId: agentWakeupRequests.runId,
      status: agentWakeupRequests.status, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        like(agentWakeupRequests.idempotencyKey, "issue_blockers_resolved:%")));
    const comment = (id: string) => request(app).post(`/api/issues/${id}/comments`).send({ body: "Please check progress." }).expect(201);
    const running = async (id: string, previous?: string) => vi.waitFor(async () => {
      const run = (await runs()).find(row => row.issueId === id && row.id !== previous && row.status === "running");
      expect(run?.status).toBe("running");
      expect(existsSync(join(dir, run!.id))).toBe(true);
      return run!.id;
    }, { timeout: 15_000 });
    const resolve = async () => {
      await request(app).patch(`/api/issues/${blockerId}`).send({ status: "done" }).expect(200);
      return vi.waitFor(async () => {
        const found = await wakes();
        expect(found).toHaveLength(1);
        expect(found[0].status === "deferred_issue_execution" || !!found[0].runId).toBe(true);
        return found[0];
      }, { timeout: 10_000 });
    };
    const release = async () => {
      await writeFile(gate, "finish");
      await heartbeatService(db).drainActiveRunExecutions();
      await rm(dir, { recursive: true, force: true });
    };
    const complete = async (first: string) => {
      await writeFile(`${gate}-${first}`, "finish");
      await running(issueId, first);
      await request(app).patch(`/api/issues/${issueId}`).send({ status: "done" }).expect(200);
    };
    return { companyId, userId, agentId, issueId, blockerId, worker, comment, running, runs, wakes, resolve, complete, release };
  }

  it.each(["issue column", "native column", "taskId", "issueId", "intact lock"])(
    "saves one wake and delivers it only after release: %s", async binding => {
      const f = await fixture();
      const { issueId } = f;
      let wakeId: string;
      try {
        await f.comment(issueId);
        const first = await f.running(issueId);
        if (binding !== "intact lock") {
          // Reproduce a cleared execution lock and the remaining binding on the live row.
          await pg.db.update(heartbeatRuns).set({
            issueId: binding === "issue column" ? issueId : null,
            nativeIssueId: binding === "native column" ? issueId : null,
            contextSnapshot: binding === "issueId" ? { issueId } : binding === "native column" ? {} : { taskId: issueId },
          }).where(eq(heartbeatRuns.id, first));
          await pg.db.update(issues).set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null })
            .where(eq(issues.id, issueId));
        }
        const wake = await f.resolve();
        wakeId = wake.id;
        expect(await f.runs()).toMatchObject([{ id: first, status: "running" }]);
        expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: {
          issueId, resolvedBlockerIssueId: f.blockerId, _paperclipWakeContext: { wakeReason: "issue_blockers_resolved" },
        } });
        const [task] = await pg.db.select({ owner: issues.executionRunId }).from(issues).where(eq(issues.id, issueId));
        expect(task.owner).toBe(first);
        await f.complete(first);
      } finally {
        await f.release();
      }
      const finished = await f.runs();
      expect(finished).toMatchObject([{ status: "succeeded" }, { status: "succeeded", wakeId, issueId,
        reason: "issue_blockers_resolved", blocker: f.blockerId }]);
      expect(await f.wakes()).toMatchObject([{ id: wakeId, runId: finished[1].id, status: "completed" }]);
    }, 45_000,
  );

  it.each(["same worker", "another worker"])("does not borrow a different task's turn: %s", async who => {
    const f = await fixture();
    try {
      const otherId = randomUUID();
      await pg.db.insert(issues).values({ companyId: f.companyId, id: otherId, title: "Other task", status: "todo",
        assigneeAgentId: who === "same worker" ? f.agentId : await f.worker("Second"), responsibleUserId: f.userId });
      await f.comment(otherId);
      const other = await f.running(otherId);
      // The immutable task column wins over a stale hint in the snapshot.
      await pg.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: otherId, taskId: f.issueId } })
        .where(eq(heartbeatRuns.id, other));
      const wake = await f.resolve();
      expect(wake.runId).not.toBeNull();
      const target = await f.running(f.issueId);
      expect(wake.runId).toBe(target);
      expect(await f.runs()).toMatchObject([{ id: other, status: "running" }, { id: target, status: "running" }]);
      const followup = await f.comment(f.issueId);
      await vi.waitFor(async () => {
        const saved = await pg.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.status, "deferred_issue_execution")));
        expect(saved).toMatchObject([{ runId: null, payload: { _paperclipWakeContext: { wakeCommentId: followup.body.id } } }]);
      }, { timeout: 10_000 });
      expect(await f.runs()).toHaveLength(2);
    } finally {
      await f.release();
    }
  }, 45_000);
});
