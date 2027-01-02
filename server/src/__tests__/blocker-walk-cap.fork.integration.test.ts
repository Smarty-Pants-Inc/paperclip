import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  companies,
  companyMemberships,
  issueRelations,
  issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("many blocked tasks that wait for running work", () => {
  const h = createAttentionServiceHarness();
  const BLOCKERS_PER_TASK = 2;

  async function company(waitingTasks: number, shape: "pairs" | "tree" | "overlap" | "children" | "deep" = "pairs") {
    const { companyId, workerId, errorAgentId } = await h.seedCompany("CAP");
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    const userId = "decision-owner";
    await h.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "admin",
    });
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));

    let number = 0;
    const row = (status: string, title: string) => {
      number += 1;
      return {
        id: randomUUID(), companyId, identifier: `CAP-${number}`, title, status, priority: "medium",
        originKind: "manual", originFingerprint: "default", visibility: "open" as const, assigneeAgentId: workerId,
        ...(status === "blocked" ? { blockedTransitionAt: new Date() } : {}),
      };
    };
    const waiting = Array.from({ length: waitingTasks }, (_, i) => row("blocked", `Waits for running work ${i + 1}`));
    // Two hubs share the same leaves and one also blocks the other. The
    // graph fits in two thousand issues, but not in two thousand links.
    const hubCount = { pairs: 0, tree: 1, overlap: 2, children: 0, deep: 8 }[shape];
    const hubs = Array.from({ length: hubCount },
      (_, i) => row("todo", `Shared dependency ${i}`));
    const children = shape === "children" ? waiting.flatMap(parent => [0, 1].map(i => ({
      ...row("todo", `Open child ${i}`), parentId: parent.id,
    }))) : [];
    const running = Array.from(
      { length: shape === "tree" ? 2001 : shape === "overlap" ? 899 : shape === "pairs" ? waitingTasks * BLOCKERS_PER_TASK : 0 },
      (_, i) => row("in_progress", `Running work ${i + 1}`),
    );
    // The independent backlog blocker must never disappear behind a large or incomplete tree.
    const stuck = row("blocked", "Waits for a task that nobody starts");
    const parked = row("backlog", "Parked work");

    const all = [...waiting, ...running, ...hubs, ...children, ...(children.length ? [] : [stuck, parked])];
    for (let i = 0; i < all.length; i += 500) await h.db.insert(issues).values(all.slice(i, i + 500));
    const blocks = (issueId: string, relatedIssueId: string) => ({ companyId, issueId, relatedIssueId, type: "blocks" as const });
    const relations = [
      ...waiting.flatMap(task => (shape === "deep" ? hubs.slice(0, 1) : hubs).map(hub => blocks(hub.id, task.id))),
      ...hubs.slice(1).map((hub, i) => blocks(hub.id, hubs[i]!.id)),
      ...running.flatMap((blocker, i) => hubs.length ? hubs.map(hub => blocks(blocker.id, hub.id))
        : [blocks(blocker.id, waiting[Math.floor(i / BLOCKERS_PER_TASK)]!.id)]),
      ...(children.length ? [] : [blocks(parked.id, stuck.id)]),
    ];
    for (let i = 0; i < relations.length; i += 500) await h.db.insert(issueRelations).values(relations.slice(i, i + 500));
    const active = children.length ? waiting.filter((_, i) => i % 2 === 0) : running;
    const wakes = active.map((task) => ({
      companyId, agentId: workerId, source: "automation", reason: "issue_commented", status: "queued", payload: { issueId: task.id },
    }));
    for (let i = 0; i < wakes.length; i += 500) await h.db.insert(agentWakeupRequests).values(wakes.slice(i, i + 500));

    // Give the planner statistics for this graph, not the empty test database.
    await h.db.execute(sql`analyze issues, issue_relations, agent_wakeup_requests`);

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }],
      };
      next();
    });
    app.use(
      "/api",
      issueRoutes(h.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))),
      attentionRoutes(h.db),
    );
    app.use(errorHandler);
    const api = `/api/companies/${companyId}`;
    const timed = async (path: string) => {
      const started = performance.now();
      // Count reads of the shared fan-out, not wall time on a particular machine.
      let fanoutReads = 0;
      const debug = h.db.$client.options.debug;
      h.db.$client.options.debug = (_, query, params) => {
        if (hubs.length && query.includes("issue_relations") &&
          (query.includes("bounded_walk") || params.some(value => String(value).includes(hubs[0]!.id)))) fanoutReads++;
      };
      try {
        const { body } = await request(app).get(`${api}${path}`).expect(200);
        return { body, ms: Math.round(performance.now() - started), fanoutReads };
      } finally {
        h.db.$client.options.debug = debug;
      }
    };

    const count = waiting.length + (children.length ? 0 : 1);
    const pages = [];
    const path = "/issues?status=blocked&includeBlockedBy=true&limit=1000";
    for (let offset = 0; offset < count; offset += 1000) pages.push(await timed(`${path}&offset=${offset}`));
    const list = pages.flatMap(page => page.body);
    const byId = shape === "overlap" ? await timed(`${path}&sortField=id&sortDir=asc`) : null;
    const inbox = await timed("/attention?view=mine&all=true");
    const badge = await timed("/attention/summary");
    const fanoutReads = [pages[0]!.fanoutReads, inbox.fanoutReads, badge.fanoutReads];
    const cards = inbox.body.items.filter((item: { sourceKind: string }) => item.sourceKind === "blocker_attention");
    const alarms = (rows: typeof list) => rows.filter(task =>
      ["needs_attention", "stalled"].includes(task.blockerAttention.state) && !task.blockerAttention.blockingTreeLive)
      .map(task => task.id as string).sort();
    const subjects = cards.map((item: { subject: { id: string } }) => item.subject.id).sort();
    console.info(JSON.stringify({
      shape, nodes: all.length, fanoutReads, blocked: list.length, alarmsInList: alarms(list).length,
      byId: byId && alarms(byId.body).length, cardsInInbox: cards.length, badge: badge.body.totalCount,
      ms: { list: pages.reduce((sum, page) => sum + page.ms, 0), inbox: inbox.ms, badge: badge.ms },
    }));
    expect(list).toHaveLength(count);
    expect(new Set(list.map(task => task.id)).size).toBe(count);
    const expected = children.length ? waiting.filter((_, i) => i % 2 === 1).map(task => task.id).sort() : [stuck.id];
    expect.soft(alarms(list)).toEqual(expected);
    if (byId) {
      expect(byId.body).toHaveLength(count);
      expect.soft(alarms(byId.body)).toEqual(expected);
    }
    if (shape === "deep") {
      expect(list.find(task => task.id === waiting[0]!.id).blockerAttention.state).toBe("none");
    }
    const terminals = list.filter(task => expected.includes(task.id)).map(task => task.blockerAttention.terminalBlockerIssueId);
    expect.soft(subjects).toEqual(children.length ? terminals.sort() : [parked.id]);
    expect.soft(badge.body.totalCount).toBe(expected.length);
    return fanoutReads;
  }

  it.each([600, 867, 2999])("shows only the stuck task alongside %i pairs of running blockers", async count => {
    await company(count);
  }, 120_000);

  it("reads a shared tree of over two thousand blockers once per request", async () => {
    expect(await company(300, "tree")).toEqual([1, 1, 1]);
  }, 120_000);

  it("counts each issue once across depths in either list order", async () => {
    await company(999, "overlap");
  }, 120_000);

  it("counts open children and shows only the parents without active work", async () => {
    await company(700, "children");
  }, 120_000);

  it("does not turn an incomplete path into a card", async () => {
    await company(1, "deep");
  }, 120_000);
});
