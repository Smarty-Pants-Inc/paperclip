import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { Router } from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, issueThreadInteractions,
  projects,
} from "@paperclipai/db";
import type { AttentionFeed } from "@paperclipai/shared";
import { attentionRoutes } from "../routes/attention.js";
import { companyRoutes } from "../routes/companies.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const companySettingsRoutes = (db: Parameters<typeof companyRoutes>[0]) => Router().use("/companies", companyRoutes(db));

describe("cards and the company's service accounts", () => {
  const pg = useEmbeddedPostgres("attention-service-accounts-");

  async function fixture() {
    const { db } = pg;
    const { companyId, actor, userId: owner } = await seedCompanyWithBoardAccess(db, "Service accounts");
    const setup = randomUUID(), member = randomUUID();
    const roles = new Map([[owner, "owner"], [setup, "owner"], [member, "member"]]);
    await db.insert(authUsers).values([owner, setup, member].map(id => ({
      id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values([setup, member].map(principalId => ({
      companyId, principalId, principalType: "user", membershipRole: roles.get(principalId)!, status: "active",
    })));
    await db.update(companies).set({ defaultDecisionOwnerUserId: owner }).where(eq(companies.id, companyId));
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", status: "idle", adapterType: "process" }).returning();
    const api = (userId: string) => request(routeApp(db, { ...actor, userId, memberships: [{ companyId, status: "active",
      membershipRole: roles.get(userId)! }] }, attentionRoutes, companySettingsRoutes));
    const path = `/api/companies/${companyId}/attention`;
    const feed = async (userId: string) =>
      (await api(userId).get(`${path}?all=true&view=mine`).expect(200)).body as AttentionFeed;
    const badge = async (userId: string) => (await api(userId).get(`${path}/summary`).expect(200)).body.deskBadgeCount as number;
    const nameServiceAccounts = (ids: string[], by = owner) =>
      api(by).patch(`/api/companies/${companyId}`).send({ serviceAccountUserIds: ids });
    const task = async (values: Partial<typeof issues.$inferInsert>) => (await db.insert(issues).values({
      companyId, title: "Check the result", status: "in_progress", identifier: `T-${randomUUID().slice(0, 8)}`,
      assigneeAgentId: agent.id, ...values,
    }).returning())[0];
    const card = async (issueId: string, addresseeUserId?: string) => (await db.insert(issueThreadInteractions).values({
      companyId, issueId, createdByAgentId: agent.id, addresseeUserId, kind: "ask_user_questions", status: "pending",
      continuationPolicy: "none", requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      title: "Which way?", payload: { version: 1, questions: [] },
    }).returning())[0].id;
    const audience = async (user: string, id: string) => (await feed(user)).items.find(item => item.subject.id === id)?.audience;
    return { companyId, owner, setup, member, agent, api, feed, badge, nameServiceAccounts, task, card, audience };
  }

  it("sends a card on a task the service account filed by hand to the setup filer until the account is named", async () => {
    const f = await fixture();
    const filed = await f.task({ createdByUserId: f.setup, originKind: "manual", responsibleUserId: f.setup });
    const child = await f.task({ parentId: filed.id, createdByAgentId: f.agent.id });
    const [onFiled, onChild] = [await f.card(filed.id), await f.card(child.id)];
    expect(await f.audience(f.setup, onFiled)).toMatchObject({ userId: f.setup, reason: "instigator" });
    expect(await f.audience(f.setup, onChild)).toMatchObject({ userId: f.setup, reason: "instigator" });
    expect(await f.badge(f.owner)).toBe(0);

    const named = await f.nameServiceAccounts([f.setup, f.setup]).expect(200);
    expect(named.body.serviceAccountUserIds).toEqual([f.setup]);
    for (const id of [onFiled, onChild]) {
      expect.soft(await f.audience(f.owner, id)).toMatchObject({ userId: f.owner, reason: "escalation_owner" });
      expect.soft(await f.audience(f.setup, id)).toBeUndefined();
    }
    expect(await f.badge(f.owner)).toBe(2);
    expect(await f.badge(f.setup)).toBe(0);
  });

  it("does not treat the service account as the responsible member of a task it did not file by hand", async () => {
    const f = await fixture();
    const chatTask = await f.task({ createdByUserId: f.setup, originKind: "chat_channel", responsibleUserId: f.setup });
    const agentTask = await f.task({ createdByAgentId: f.agent.id, responsibleUserId: f.setup });
    const ids = [await f.card(chatTask.id), await f.card(agentTask.id)];
    for (const id of ids) expect(await f.audience(f.setup, id)).toMatchObject({ reason: "responsible" });
    await f.nameServiceAccounts([f.setup]).expect(200);
    for (const id of ids) expect(await f.audience(f.owner, id)).toMatchObject({ userId: f.owner, reason: "escalation_owner" });
  });

  it("goes to the project's decision owner first, and skips a decision owner that is a service account", async () => {
    const f = await fixture();
    const [project] = await pg.db.insert(projects).values({ companyId: f.companyId, name: "Review", decisionOwnerUserId: f.member }).returning();
    const filed = await f.task({ createdByUserId: f.setup, originKind: "manual", responsibleUserId: f.setup, projectId: project.id });
    const id = await f.card(filed.id);
    await f.nameServiceAccounts([f.setup]).expect(200);
    expect(await f.audience(f.member, id)).toMatchObject({ userId: f.member, reason: "project_owner" });
    expect(await f.audience(f.owner, id)).toBeUndefined();
    await f.nameServiceAccounts([f.setup, f.member]).expect(200);
    expect(await f.audience(f.owner, id)).toMatchObject({ userId: f.owner, reason: "escalation_owner" });
    await pg.db.update(companies).set({ defaultDecisionOwnerUserId: f.setup }).where(eq(companies.id, f.companyId));
    expect((await f.feed(f.setup)).items.map(item => item.subject.id)).not.toContain(id);
    expect((await f.feed(f.owner)).items.map(item => item.subject.id)).not.toContain(id);
  });

  it("keeps a card that names the service account, and a task a person filed, with their own person", async () => {
    const f = await fixture();
    await f.nameServiceAccounts([f.setup]).expect(200);
    const filed = await f.task({ createdByUserId: f.setup, originKind: "manual" });
    const byPerson = await f.task({ createdByUserId: f.member, originKind: "manual", responsibleUserId: f.member });
    const named = await f.card(filed.id, f.setup);
    const mine = await f.card(byPerson.id);
    expect(await f.audience(f.setup, named)).toMatchObject({ userId: f.setup, reason: "addressee" });
    expect(await f.audience(f.member, mine)).toMatchObject({ userId: f.member, reason: "instigator" });
  });

  it("moves decision and approval cards past the service account; a blocker and a failed run keep their reader", async () => {
    const f = await fixture();
    const [project] = await pg.db.insert(projects).values({ companyId: f.companyId, name: "Review", decisionOwnerUserId: f.setup }).returning();
    const filed = await f.task({
      createdByUserId: f.setup, originKind: "manual", responsibleUserId: f.setup, projectId: project.id, status: "blocked",
      unblockDescriptor: { owner: "board", action: "Pick the owner" }, blockedTransitionAt: new Date(),
    });
    const [run] = await pg.db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.agent.id, invocationSource: "automation", status: "failed", errorCode: "adapter_failed",
      error: "The command failed", contextSnapshot: { issueId: filed.id },
    }).returning();
    await pg.db.insert(heartbeatRunEvents).values({
      companyId: f.companyId, runId: run.id, agentId: f.agent.id, seq: 1, eventType: "lifecycle",
      message: "Bounded retry exhausted after 4 scheduled attempts; no further automatic retry will be queued",
    });
    const ask = await f.card(filed.id);
    const others = [filed.id, run.id];
    for (const id of [ask, ...others]) expect.soft(await f.audience(f.setup, id)).toMatchObject({ userId: f.setup });

    await f.nameServiceAccounts([f.setup]).expect(200);
    expect(await f.audience(f.owner, ask)).toMatchObject({ userId: f.owner, reason: "escalation_owner" });
    expect(await f.audience(f.setup, ask)).toBeUndefined();
    for (const id of others) {
      expect.soft(await f.audience(f.setup, id)).toMatchObject({ userId: f.setup, reason: "instigator" });
      expect.soft(await f.audience(f.owner, id)).toBeUndefined();
    }
    await f.nameServiceAccounts([]).expect(200);
    for (const id of [ask, ...others]) expect.soft(await f.audience(f.setup, id)).toMatchObject({ userId: f.setup });
  });

  it("keeps another company's service accounts out of the directory and out of every read of it", async () => {
    const f = await fixture();
    const other = await seedCompanyWithBoardAccess(pg.db, "Other company");
    const marker = `marker-${randomUUID()}`;
    await pg.db.update(companies).set({ serviceAccountUserIds: [marker] }).where(eq(companies.id, other.companyId));
    await f.nameServiceAccounts([f.setup]).expect(200);
    for (const path of ["/api/companies", "/api/companies?scope=accessible"]) {
      const directory = await f.api(f.member).get(path).expect(200);
      expect(directory.body.map((row: { id: string }) => row.id)).toEqual([f.companyId]);
      expect(directory.body[0]).not.toHaveProperty("serviceAccountUserIds");
      expect(JSON.stringify(directory.body)).not.toContain(marker);
    }
    await f.api(f.owner).get(`/api/companies/${other.companyId}`).expect(403);
    const own = await f.api(f.owner).get(`/api/companies/${f.companyId}`).expect(200);
    expect(own.body.serviceAccountUserIds).toEqual([f.setup]);
  });

  it("lets only an owner or admin name accounts, and only active user members", async () => {
    const f = await fixture();
    await f.nameServiceAccounts([f.setup], f.member).expect(403);
    await f.nameServiceAccounts([randomUUID()]).expect(422);
    await pg.db.update(companyMemberships).set({ status: "suspended" }).where(eq(companyMemberships.principalId, f.member));
    await f.nameServiceAccounts([f.member]).expect(422);
    const cleared = await f.nameServiceAccounts([f.setup]).then(() => f.nameServiceAccounts([])).then(res => res.body);
    expect(cleared.serviceAccountUserIds).toEqual([]);
  });
});
