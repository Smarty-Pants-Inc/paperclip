import { randomUUID } from "node:crypto";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, companyMemberships, issueRelations, issues } from "@paperclipai/db";
import type { AttentionFeed } from "@paperclipai/shared";
import { attentionRoutes } from "../routes/attention.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// A person's card says what blocks a task. Only a blocker that still holds the task may stand there.
describeEmbeddedPostgres("the blocker that a blocked task's card names", () => {
  const pg = useEmbeddedPostgres("finished-blocker-card-");

  /** A task that the server blocked for a person, with blockers in this order, and the person's card for it. */
  async function cardWithBlockers(...statuses: string[]) {
    const { db } = pg;
    const { companyId, actor } = await seedCompanyWithBoardAccess(db, "Cards");
    const responsibleUserId = randomUUID();
    await db.insert(authUsers).values({ id: responsibleUserId, name: "Responsible", email: `${responsibleUserId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: responsibleUserId, principalType: "user",
      membershipRole: "member", status: "active" });
    const [worker] = await db.insert(agents).values({ companyId, name: "Worker", status: "idle", adapterType: "process" }).returning();
    const task = async (values: Partial<typeof issues.$inferInsert>) => {
      const [row] = await db.insert(issues).values({ companyId, title: "Task", identifier: `T-${randomUUID().slice(0, 8)}`,
        createdByAgentId: worker!.id, assigneeAgentId: worker!.id, responsibleUserId, ...values }).returning();
      return row!;
    };
    const held = await task({ title: "Held", status: "blocked", blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: "board", action: "Check the failed run, then retry the task." } });
    const blockers = [];
    for (const [index, status] of statuses.entries()) {
      const blocker = await task({ title: `Blocker ${index}`, status });
      await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: held.id, type: "blocks",
        createdAt: new Date(Date.now() - 60_000 + index * 1_000) });
      blockers.push(blocker);
    }
    const app = routeApp(db, { ...actor, userId: responsibleUserId,
      memberships: [{ companyId, status: "active", membershipRole: "member" }] }, attentionRoutes);
    const response = await request(app).get(`/api/companies/${companyId}/attention?all=true&view=mine`).expect(200);
    const card = (response.body as AttentionFeed).items.find(item => item.subject.id === held.id);
    return { card, blockers };
  }

  it("names none when every blocker is done, and says the next step instead", async () => {
    const { card } = await cardWithBlockers("done", "done");
    expect(card).toMatchObject({ whyNow: "Check the failed run, then retry the task.", detail: { kind: "blocker", blockingIssue: null } });
  });

  it("names the open blocker, not an older one that is done", async () => {
    const { card, blockers } = await cardWithBlockers("done", "todo");
    expect(card?.detail).toMatchObject({ kind: "blocker", blockingIssue: { id: blockers[1]!.id, title: "Blocker 1" } });
  });

  it("still names a cancelled blocker, which goes on holding the task", async () => {
    const { card, blockers } = await cardWithBlockers("done", "cancelled");
    expect(card?.detail).toMatchObject({ kind: "blocker", blockingIssue: { id: blockers[1]!.id, title: "Blocker 1" } });
  });
});
