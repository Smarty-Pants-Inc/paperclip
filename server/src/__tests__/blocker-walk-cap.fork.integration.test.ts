import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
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
import { BLOCKER_ATTENTION_MAX_NODES } from "../services/issues.js";
import {
  createAttentionServiceHarness,
  describeAttentionEmbeddedPostgres,
} from "./helpers/attention-service-harness.js";

// A company where many tasks wait for work that is running. Together they and
// their blockers pass BLOCKER_ATTENTION_MAX_NODES, which one read shares.
describeAttentionEmbeddedPostgres("many blocked tasks that wait for running work", () => {
  const h = createAttentionServiceHarness();
  const BLOCKERS_PER_TASK = 2;

  async function company(waitingTasks: number, sharedTree = false) {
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
    const hub = sharedTree ? row("in_progress", "Shared dependency") : null;
    const running = Array.from(
      { length: hub ? BLOCKER_ATTENTION_MAX_NODES + 1 : waitingTasks * BLOCKERS_PER_TASK },
      (_, i) => row("in_progress", `Running work ${i + 1}`),
    );
    // The one task that really needs a person: its blocker sits in the backlog, which starts nobody.
    const stuck = row("blocked", "Waits for a task that nobody starts");
    const parked = row("backlog", "Parked work");

    const all = [...waiting, ...running, ...(hub ? [hub] : []), stuck, parked];
    for (let i = 0; i < all.length; i += 500) await h.db.insert(issues).values(all.slice(i, i + 500));
    const blocks = (issueId: string, relatedIssueId: string) => ({ companyId, issueId, relatedIssueId, type: "blocks" as const });
    const relations = [
      ...(hub ? waiting.map(task => blocks(hub.id, task.id)) : []),
      ...running.map((blocker, i) => blocks(blocker.id, hub?.id ?? waiting[Math.floor(i / BLOCKERS_PER_TASK)]!.id)),
      blocks(parked.id, stuck.id),
    ];
    for (let i = 0; i < relations.length; i += 500) await h.db.insert(issueRelations).values(relations.slice(i, i + 500));
    const wakes = running.map((task) => ({
      companyId, agentId: workerId, source: "automation", reason: "issue_commented", status: "queued", payload: { issueId: task.id },
    }));
    for (let i = 0; i < wakes.length; i += 500) await h.db.insert(agentWakeupRequests).values(wakes.slice(i, i + 500));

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
        if (hub && query.includes("issue_relations") && params.includes(hub.id)) fanoutReads++;
      };
      try {
        const { body } = await request(app).get(`${api}${path}`).expect(200);
        return { body, ms: Math.round(performance.now() - started), fanoutReads };
      } finally {
        h.db.$client.options.debug = debug;
      }
    };

    const list = await timed("/issues?status=blocked&includeBlockedBy=true&limit=1000");
    const inbox = await timed("/attention?view=mine&all=true");
    const badge = await timed("/attention/summary");
    expect(list.body).toHaveLength(waitingTasks + 1);
    const fanoutReads = [list.fanoutReads, inbox.fanoutReads, badge.fanoutReads];
    const cards = inbox.body.items.filter((item: { sourceKind: string }) => item.sourceKind === "blocker_attention");
    const alarms = list.body.filter((task: { blockerAttention: { state: string; blockingTreeLive: boolean } }) =>
      ["needs_attention", "stalled"].includes(task.blockerAttention.state) && !task.blockerAttention.blockingTreeLive);
    console.info(JSON.stringify({
      nodes: all.length, fanoutReads, blocked: list.body.length, alarmsInList: alarms.length,
      cardsInInbox: cards.length, badge: badge.body.totalCount, ms: { list: list.ms, inbox: inbox.ms, badge: badge.ms },
    }));
    return {
      fanoutReads, stuck: stuck.identifier, parked: parked.id,
      alarms: alarms.map((task: { identifier: string }) => task.identifier) as string[],
      cards: cards.map((item: { subject: { id: string } }) => item.subject.id) as string[],
      badge: badge.body.totalCount as number,
    };
  }

  const perTask = 1 + BLOCKERS_PER_TASK;

  it("shows only the stuck task while all of them fit into one read", async () => {
    const seen = await company(Math.floor((BLOCKER_ATTENTION_MAX_NODES * 0.9) / perTask));
    expect(seen).toMatchObject({ alarms: [seen.stuck], cards: [seen.parked], badge: 1 });
  }, 120_000);

  it("shows only the stuck task when they pass the limit of one read", async () => {
    const seen = await company(Math.ceil((BLOCKER_ATTENTION_MAX_NODES * 1.3) / perTask));
    expect.soft(seen.alarms).toEqual([seen.stuck]);
    expect.soft(seen.cards).toEqual([seen.parked]);
    expect.soft(seen.badge).toBe(1);
  }, 120_000);

  it("bounds repeated reads when hundreds of tasks share one tree larger than the limit", async () => {
    const seen = await company(300, true);
    expect(seen).toMatchObject({ alarms: [seen.stuck], cards: [seen.parked], badge: 1 });
    for (const reads of seen.fanoutReads) {
      expect(reads).toBeGreaterThan(0);
      expect(reads).toBeLessThanOrEqual(8); // Fast path, canonical read and at most six retries.
    }
  }, 120_000);
});
