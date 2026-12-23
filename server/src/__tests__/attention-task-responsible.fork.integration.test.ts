import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import {
  agents, approvals, authUsers, budgetIncidents, budgetPolicies, channelAccessMembers, channels, companies, companyMemberships,
  issueApprovals, issues, issueThreadInteractions, projects,
} from "@paperclipai/db";
import type { AttentionFeed } from "@paperclipai/shared";
import { attentionRoutes } from "../routes/attention.js";
import { approvalRoutes } from "../routes/approvals.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import { resolveAttentionCardAudience } from "../services/attention-receipts.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describe("attention on agent-held tasks", () => {
  const pg = useEmbeddedPostgres("attention-task-responsible-");

  async function fixture() {
    const { db } = pg;
    const { companyId, actor, userId: decisionOwner } = await seedCompanyWithBoardAccess(db, "Attention");
    const responsible = randomUUID(), other = randomUUID();
    await db.insert(authUsers).values([decisionOwner, responsible, other].map(id => ({
      id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values([responsible, other].map(principalId => ({
      companyId, principalId, principalType: "user", membershipRole: principalId === responsible ? "member" : "admin", status: "active",
    })));
    await db.update(companies).set({ defaultDecisionOwnerUserId: decisionOwner, budgetOwnerUserId: other })
      .where(eq(companies.id, companyId));
    const [worker] = await db.insert(agents).values({ companyId, name: "Worker", status: "idle", adapterType: "process" }).returning();
    const api = (userId: string) => request(routeApp(db, { ...actor, userId, memberships: [{ companyId, status: "active",
      membershipRole: userId === decisionOwner ? "owner" : userId === responsible ? "member" : "admin" }] },
    attentionRoutes, approvalRoutes, headlessChannelsSchemasRoutes));
    const path = `/api/companies/${companyId}/attention`;
    const feed = async (userId: string, view = "mine") =>
      (await api(userId).get(`${path}?all=true&view=${view}`).expect(200)).body as AttentionFeed;
    const card = async (opts: { responsibleId?: string | null; projectId?: string; parentId?: string; addressee?: string; channelId?: string } = {}) => {
      const [task] = await db.insert(issues).values({ companyId, title: "Check the result", status: "in_progress",
        identifier: `T-${randomUUID().slice(0, 8)}`, createdByAgentId: worker.id, assigneeAgentId: worker.id,
        projectId: opts.projectId, parentId: opts.parentId, channelId: opts.channelId,
        responsibleUserId: opts.responsibleId === undefined ? responsible : opts.responsibleId,
      }).returning();
      const [interaction] = await db.insert(issueThreadInteractions).values({ companyId, issueId: task.id,
        createdByAgentId: worker.id, addresseeUserId: opts.addressee, kind: "request_confirmation", status: "pending",
        continuationPolicy: "none", requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
        title: "Approve the result?", payload: { version: 1, prompt: "Approve the result?" },
      }).returning();
      return interaction.id;
    };
    const audience = async (user: string, id: string) => (await feed(user)).items.find(item => item.subject.id === id)?.audience;
    return { companyId, decisionOwner, responsible, other, workerId: worker.id, api, path, feed, card, audience };
  }

  it("places the request and badge with the responsible person instead of the default decision owner", async () => {
    const f = await fixture();
    const id = await f.card();
    const mine = await f.feed(f.responsible);
    const fallback = await f.feed(f.decisionOwner);
    expect.soft(mine.items).toMatchObject([{ subject: { id }, audience: { kind: "user", userId: f.responsible, reason: "responsible" } }]);
    expect.soft(fallback.items.map(item => item.subject.id)).not.toContain(id);
    for (const [user, expected] of [[f.responsible, 1], [f.decisionOwner, 0]] as const) {
      const summary = await f.api(user).get(`${f.path}/summary`).expect(200);
      expect.soft(summary.body.deskBadgeCount).toBe(expected);
    }
  });

  it("sends the handled-for receipt to the same person when someone else withdraws the card", async () => {
    const f = await fixture();
    const id = await f.card();
    await f.api(f.decisionOwner).post(`${f.path}/issue_thread_interaction/${id}/close`)
      .send({ mode: "withdraw", reason: "No longer needed" }).expect(200);
    expect.soft((await f.feed(f.responsible)).receipts).toMatchObject([{ sourceId: id, actorUserId: f.decisionOwner, outcome: "withdrawn" }]);
    expect((await f.feed(f.decisionOwner)).receipts).toEqual([]);
    const history = await f.api(f.responsible).get(`${f.path}/history?scope=mine&handledForMe=true`).expect(200);
    expect(history.body.items).toMatchObject([{ sourceId: id, handledForUserId: f.responsible }]);
  });

  it("prefers the responsible person to the project owner but not a named recipient or a human ancestor", async () => {
    const f = await fixture();
    const [project] = await pg.db.insert(projects).values({ companyId: f.companyId, name: "Review", decisionOwnerUserId: f.other }).returning();
    const [parent] = await pg.db.insert(issues).values({ companyId: f.companyId, title: "Human task", status: "todo",
      originKind: "manual", createdByUserId: f.other }).returning();
    const named = await f.card({ parentId: parent.id, addressee: f.decisionOwner });
    const child = await f.card({ parentId: parent.id });
    const ordinary = await f.card({ projectId: project.id });
    const noPerson = await f.card({ projectId: project.id, responsibleId: null });
    expect(await f.audience(f.decisionOwner, named)).toMatchObject({ userId: f.decisionOwner, reason: "addressee" });
    expect(await f.audience(f.other, child)).toMatchObject({ userId: f.other, reason: "instigator" });
    expect(await f.audience(f.other, noPerson)).toMatchObject({ userId: f.other, reason: "project_owner" });
    expect(await f.audience(f.responsible, ordinary)).toMatchObject({ userId: f.responsible, reason: "responsible" });
  });

  it("falls back when the responsible user is missing, suspended or only active in another company", async () => {
    const f = await fixture();
    const foreign = await seedCompanyWithBoardAccess(pg.db, "Other company");
    await pg.db.update(companyMemberships).set({ status: "suspended" }).where(and(eq(companyMemberships.companyId, f.companyId),
      eq(companyMemberships.principalId, f.responsible)));
    const ids = await Promise.all([null, f.responsible, foreign.userId].map(responsibleId => f.card({ responsibleId })));
    const mine = await f.feed(f.decisionOwner);
    for (const id of ids) expect(mine.items.find(item => item.subject.id === id)?.audience)
      .toMatchObject({ userId: f.decisionOwner, reason: "escalation_owner" });
  });

  it("moves the card, count and receipt to the fallback after removal from a private channel", async () => {
    const f = await fixture();
    const [channel] = await pg.db.insert(channels).values({ companyId: f.companyId, path: "private/decisions",
      visibility: "private", createdByUserId: f.decisionOwner }).returning();
    await pg.db.insert(channelAccessMembers).values([f.responsible, f.other].map(subjectId => ({
      companyId: f.companyId, channelId: channel.id, subjectType: "user", subjectId,
    })));
    const id = await f.card({ channelId: channel.id });
    const count = async (user: string) => (await f.api(user).get(`${f.path}/summary`).expect(200)).body.deskBadgeCount;
    expect(await f.audience(f.responsible, id)).toMatchObject({ reason: "responsible" });
    expect(await count(f.responsible)).toBe(1);
    expect(await count(f.decisionOwner)).toBe(0);
    const removed = await f.api(f.decisionOwner).delete(`/api/companies/${f.companyId}/channels/members`)
      .send({ channel: channel.id, userId: f.responsible }).expect(200);
    expect(removed.body.removed).toBe(true);
    expect(await f.audience(f.responsible, id)).toBeUndefined();
    expect.soft(await f.audience(f.decisionOwner, id)).toMatchObject({ userId: f.decisionOwner, reason: "escalation_owner" });
    expect.soft(await count(f.responsible)).toBe(0);
    expect.soft(await count(f.decisionOwner)).toBe(1);
    await f.api(f.other).post(`${f.path}/issue_thread_interaction/${id}/close`)
      .send({ mode: "withdraw", reason: "No longer needed" }).expect(200);
    expect((await f.feed(f.responsible)).receipts).toEqual([]);
    expect((await f.feed(f.decisionOwner)).receipts).toMatchObject([{ sourceId: id, actorUserId: f.other }]);
  });

  it.each(["link", "issueId", "sourceIssueId", "private project", "private ancestor", "readable"])(
    "checks the responsible member's access to every task on each approval: %s", async reference => {
      const f = await fixture();
      const [first, second] = [randomUUID(), randomUUID()].sort();
      const [project] = await pg.db.insert(projects).values({ companyId: f.companyId, name: "Restricted", visibility: "private" }).returning();
      const [parent] = await pg.db.insert(issues).values({ companyId: f.companyId, title: "Private work", visibility: "private",
        responsibleUserId: f.decisionOwner }).returning();
      const payloadRef = reference === "issueId" || reference === "sourceIssueId";
      await pg.db.insert(issues).values([
        { id: first, companyId: f.companyId, title: "Shared", status: "in_progress", createdByAgentId: f.workerId,
          assigneeAgentId: f.workerId, responsibleUserId: f.responsible },
        { id: second, companyId: f.companyId, title: "Additional task", status: "todo",
          visibility: reference === "link" || payloadRef ? "private" : "open",
          projectId: reference === "private project" ? project.id : null,
          privacyParentIssueId: reference === "private ancestor" ? parent.id : null,
          responsibleUserId: reference === "private ancestor" ? null : f.decisionOwner },
      ]);
      const [approval, sibling] = await pg.db.insert(approvals).values([
        { companyId: f.companyId, type: "request_board_approval", status: "pending", requestedByAgentId: f.workerId,
          payload: { title: "Check both", ...(payloadRef ? { [reference]: second } : {}) } },
        { companyId: f.companyId, type: "request_board_approval", status: "pending", requestedByAgentId: f.workerId,
          payload: { title: "Only the first" } },
      ]).returning();
      await pg.db.insert(issueApprovals).values([
        { companyId: f.companyId, issueId: first, approvalId: approval.id },
        { companyId: f.companyId, issueId: first, approvalId: sibling.id },
        ...(payloadRef ? [] : [{ companyId: f.companyId, issueId: second, approvalId: approval.id }]),
      ]);
      const canRead = reference === "readable";
      await f.api(f.decisionOwner).get(`/api/approvals/${approval.id}`).expect(200);
      await f.api(f.responsible).get(`/api/approvals/${approval.id}`).expect(canRead ? 200 : 404);
      if (!canRead) await f.api(f.responsible).post(`/api/approvals/${approval.id}/approve`).send({}).expect(404);
      const expected = canRead ? f.responsible : f.decisionOwner;
      expect.soft(await f.audience(expected, approval.id)).toMatchObject({ userId: expected });
      expect.soft(await f.audience(canRead ? f.decisionOwner : f.responsible, approval.id)).toBeUndefined();
      expect(await f.audience(f.responsible, sibling.id)).toMatchObject({ userId: f.responsible, reason: "responsible" });
      const summary = await f.api(f.responsible).get(`${f.path}/summary`).expect(200);
      expect.soft(summary.body.deskBadgeCount).toBe(canRead ? 2 : 1);
      const target = await resolveAttentionCardAudience(pg.db, f.companyId, { sourceKind: "approval", sourceId: approval.id });
      expect(target?.audience).toMatchObject({ userId: expected });
    },
  );

  it("keeps company alerts and the budget owner's hard stop in their own views", async () => {
    const f = await fixture();
    const [policy] = await pg.db.insert(budgetPolicies).values({ companyId: f.companyId, scopeType: "company", scopeId: f.companyId,
      metric: "billed_cents", windowKind: "calendar_month_utc", amount: 100 }).returning();
    const [hard, soft] = await pg.db.insert(budgetIncidents).values(["hard", "soft"].map(thresholdType => ({
      companyId: f.companyId, policyId: policy.id, scopeType: "company", scopeId: f.companyId, metric: "billed_cents",
      windowKind: "calendar_month_utc", windowStart: new Date("2026-01-01"), windowEnd: new Date("2026-02-01"),
      thresholdType, amountLimit: 100, amountObserved: 100, status: "open",
    }))).returning();
    const company = await f.feed(f.responsible, "company");
    expect(company.items.find(item => item.subject.id === soft.id)?.audience).toMatchObject({ kind: "company", reason: "none" });
    expect(await f.audience(f.other, hard.id)).toMatchObject({ userId: f.other, reason: "budget_owner", alsoInCompany: true });
    expect((await f.feed(f.responsible)).items).toEqual([]);
  });
});
