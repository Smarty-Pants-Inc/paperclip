import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { activityLog, agents, decisionRetention, heartbeatRunEvents, heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { attentionRoutes } from "../routes/attention.js";
import { decisionQueueRoutes } from "../routes/decision-queues.js";
import { attentionRetentionService } from "../services/attention-retention.js";
import { issueService } from "../services/issues.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A blocked task can show two notices: what it asks of the board, dated from the day it blocked, and that nothing
// moves it on, dated from its last change. Putting either away after 90 days hides both.
describe("an old request to the board beside a new blocker notice", () => {
  const pg = useEmbeddedPostgres("attention-shared-archive-");
  const daysAgo = (days: number) => new Date(Date.now() - days * 86_400_000);

  async function fixture() {
    const { db } = pg;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Shared archive");
    const [agent] = await db.insert(agents).values({ companyId, name: "Helper", status: "idle", adapterType: "process" }).returning();
    const task = async (values: Partial<typeof issues.$inferInsert> = {}) => (await db.insert(issues).values({ companyId,
      title: "Book the hall", identifier: `S-${randomUUID().slice(0, 8)}`, status: "blocked", assigneeAgentId: agent!.id, createdByUserId: userId,
      createdAt: daysAgo(91), updatedAt: daysAgo(1), ...values }).returning())[0]!.id;
    const request91 = { blockedTransitionAt: daysAgo(91), unblockDescriptor: { owner: "board" as const, action: "Choose a date" } };
    const app = routeApp(db, actor, attentionRoutes, decisionQueueRoutes);
    const inbox = async (query = "all=true") => {
      const feed = await request(app).get(`/api/companies/${companyId}/attention?${query}`).expect(200);
      return (feed.body.items as { dedupKey: string; subject: { id: string } }[])
        .map(item => [item.dedupKey.split(":")[0], item.subject.id]).sort();
    };
    // Check every notice, due or not. The worker does the same when a task changes after its deadline was read.
    const putAway = async () => {
      const service = attentionRetentionService(db);
      const { rows } = await service.load({ companyId });
      const left = [];
      for (const entry of rows!) left.push(await service.check(entry));
      return left.flatMap(entry => entry ? [entry.dueAt] : []);
    };
    const archived = async () => (await db.select({ id: activityLog.entityId }).from(activityLog)
      .where(eq(activityLog.action, "decision_retention.auto_archived"))).map(row => row.id);
    const waitsFor = (id: string, below: string) =>
      db.insert(issueRelations).values({ companyId, issueId: below, relatedIssueId: id, type: "blocks" });
    const changes = (id: string, patch: Record<string, unknown>) => issueService(db).update(id, { ...patch, actorUserId: userId });
    return { db, companyId, agentId: agent!.id, app, task, request91, inbox, putAway, archived, waitsFor, changes };
  }

  it("keeps both while the task changed yesterday, and puts both away once it has been quiet for 90 days", async () => {
    const f = await fixture();
    const id = await f.task(f.request91);
    const both = [["blocked-owner", id], ["blocker", id]];
    expect(await f.inbox()).toEqual(both);
    const next = await f.putAway();
    expect(await f.inbox()).toEqual(both);
    for (const at of next) expect(at).toBeGreaterThan(Date.now() + 88 * 86_400_000);
    expect(next).toHaveLength(2);

    await f.db.update(issues).set({ updatedAt: daysAgo(91) }).where(eq(issues.id, id));
    await f.putAway();
    expect(await f.inbox()).toEqual([]);
    expect((await f.archived()).filter(entity => entity === id)).toHaveLength(1);
  });

  it("puts the old request away by its own date when the notice belongs to another task", async () => {
    const f = await fixture();
    const id = await f.task(f.request91);
    const below = await f.task({ status: "todo", title: "Ask for the key" });
    await f.waitsFor(id, below);
    expect(await f.inbox()).toEqual([["blocked-owner", id], ["blocker", below]]);
    await f.putAway();
    expect(await f.inbox()).toEqual([["blocker", below]]);
  });

  it("does not put the request away during a turn that will leave the blocker notice behind", async () => {
    const f = await fixture();
    const id = await f.task(f.request91);
    const [run] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running",
      startedAt: daysAgo(0), contextSnapshot: { issueId: id } }).returning();
    await f.db.update(issues).set({ executionRunId: run!.id, updatedAt: daysAgo(1) }).where(eq(issues.id, id));
    expect(await f.inbox()).toEqual([["blocked-owner", id]]);
    await f.putAway();
    await f.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: daysAgo(0) }).where(eq(heartbeatRuns.id, run!.id));
    expect(await f.inbox()).toEqual([["blocked-owner", id], ["blocker", id]]);
  });

  it("shows the task's own notice again when the open subtask that hid it is done", async () => {
    const f = await fixture();
    const id = await f.task(f.request91);
    const below = await f.task({ status: "todo", title: "Ask for the key", parentId: id });
    await f.putAway();
    expect(await f.inbox()).toEqual([["blocker", below]]);
    await f.changes(below, { status: "done" });
    expect(await f.inbox()).toContainEqual(["blocker", id]);
    expect(await f.inbox("view=mine")).toContainEqual(["blocker", id]);
  });

  it("shows a new question on a task whose last one was rightly put away", async () => {
    const f = await fixture();
    const id = await f.task({ ...f.request91, updatedAt: daysAgo(91) });
    await f.putAway();
    expect(await f.inbox()).toEqual([]);
    await f.changes(id, { status: "todo" });
    await f.changes(id, { status: "blocked", unblockDescriptor: { owner: "board", action: "Choose a caterer" } });
    expect(await f.inbox()).toEqual([["blocked-owner", id], ["blocker", id]]);
    // Its own 90 days start now, and it can be put away again after them.
    expect((await f.putAway()).every(at => at > Date.now() + 88 * 86_400_000)).toBe(true);
    await f.db.update(issues).set({ updatedAt: daysAgo(91), blockedTransitionAt: daysAgo(91) }).where(eq(issues.id, id));
    await f.db.update(decisionRetention).set({ archivedAt: daysAgo(95) }).where(eq(decisionRetention.sourceId, id));
    await f.putAway();
    expect(await f.inbox()).toEqual([]);
    expect((await f.archived()).filter(entity => entity === id)).toHaveLength(2);
  });

  // The upstream task's walk ends at the eighth edge, so it names a task that has an open blocker of its own.
  it.each([[7, false], [8, true]])("keeps a notice that another task's chain of %i points at", async (edges, shared) => {
    const f = await fixture();
    const ids: string[] = [];
    for (let i = 0; i <= edges; i++) {
      ids.push(await f.task(i === 1 ? f.request91 : i === edges ? { status: "todo" } : {}));
      if (i) await f.waitsFor(ids[i - 1]!, ids[i]!);
    }
    const mine = async () => (await f.inbox("view=mine")).filter(([, id]) => id === ids[1]).map(([kind]) => kind);
    expect(await mine()).toEqual(shared ? ["blocked-owner", "blocker"] : ["blocked-owner"]);
    await f.putAway();
    expect(await mine()).toEqual(shared ? ["blocked-owner", "blocker"] : []);
  });

  it("does not let an old failed run take yesterday's blocker notice off the card", async () => {
    const f = await fixture();
    const id = await f.task();
    const old = daysAgo(91);
    const [run] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed",
      error: "adapter failed", errorCode: "adapter_failed", contextSnapshot: { issueId: id }, createdAt: old, finishedAt: old, updatedAt: old }).returning();
    await f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: run!.id, seq: 1, eventType: "lifecycle",
      createdAt: old, message: "Bounded retry exhausted after 3 scheduled attempts; no further automatic retry will be queued" });
    const both = await f.inbox("view=mine");
    expect(both).toHaveLength(2);
    await f.putAway();
    expect(await f.archived()).toContain(run!.id);
    expect(await f.inbox("view=mine")).toEqual(both);
    // A person can still put the whole card away, although its lead was put away for age before.
    await request(f.app).post(`/api/companies/${f.companyId}/decision-retention/failed_run/${run!.id}/archive`).expect(200);
    expect(await f.inbox("view=mine")).toEqual([]);
  });

  it("brings back a notice that was hidden with an old request before", async () => {
    const f = await fixture();
    const id = await f.task(f.request91);
    await f.db.insert(decisionRetention).values({ companyId: f.companyId, sourceKind: "blocker_attention", sourceId: id,
      sourceActivityAt: daysAgo(91), archivedAt: daysAgo(0.5), archivedReason: "idle_ttl", archivedByType: "system" });
    expect(await f.inbox()).toEqual([["blocked-owner", id], ["blocker", id]]);
    await request(f.app).post(`/api/companies/${f.companyId}/decision-retention/blocker_attention/${id}/archive`).expect(200);
    expect(await f.inbox()).toEqual([]);
    await f.changes(id, { title: "Book the small hall" });
    expect(await f.inbox()).toEqual([]);
  });
});
