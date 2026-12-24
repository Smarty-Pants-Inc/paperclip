import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents,
  approvals,
  authUsers,
  channelAccessMembers,
  channels,
  companies,
  companyMemberships,
  issueApprovals,
  issues,
  issueThreadInteractions,
} from "@paperclipai/db";
import type { AttentionFeed } from "@paperclipai/shared";
import { attentionRoutes } from "../routes/attention.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
  type BoardActor,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("attention task responsible route proof", () => {
  const pg = useEmbeddedPostgres("attention-task-responsible-routes-");
  let previousPrivacyMode: string | undefined;

  beforeAll(() => {
    previousPrivacyMode = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
  });

  afterAll(() => {
    if (previousPrivacyMode === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacyMode;
  });

  async function fixture() {
    const { db } = pg;
    const seeded = await seedCompanyWithBoardAccess(db, "Route proof");
    const companyId = seeded.companyId;
    const escalationOwner = seeded.userId;
    const responsible = randomUUID();

    await db.insert(authUsers).values([
      { id: escalationOwner, name: "Escalation Owner", email: `${escalationOwner}@example.test`, createdAt: new Date(), updatedAt: new Date() },
      { id: responsible, name: "Responsible Member", email: `${responsible}@example.test`, createdAt: new Date(), updatedAt: new Date() },
    ]);
    await db.insert(companyMemberships).values({
      companyId,
      principalId: responsible,
      principalType: "user",
      membershipRole: "member",
      status: "active",
      updatedAt: new Date(),
    });
    await db.update(companies).set({ defaultDecisionOwnerUserId: escalationOwner })
      .where(eq(companies.id, companyId));
    const [worker] = await db.insert(agents).values({
      companyId, name: "Worker", status: "idle", adapterType: "process",
    }).returning();

    const actorFor = (userId: string): BoardActor => ({
      ...seeded.actor,
      userId,
      memberships: [{
        companyId,
        membershipRole: userId === escalationOwner ? "owner" : "member",
        status: "active",
      }],
    });
    const apps = new Map<string, ReturnType<typeof routeApp>>();
    const appFor = (userId: string) => {
      let app = apps.get(userId);
      if (!app) {
        app = routeApp(db, actorFor(userId), attentionRoutes, approvalRoutes, issueRoutes);
        apps.set(userId, app);
      }
      return app;
    };
    const label = (userId: string) => userId === escalationOwner ? "escalation_owner" : "responsible";

    // Evidence lines name the request, the status and the returned ids only.
    // Titles, prompts, reasons and other response text never enter the log.
    const record = (actor: string, method: string, path: string, status: number, ids: string[]) => {
      console.log(`ROUTE-PROOF ${JSON.stringify({ actor, request: `${method} ${path}`, status, ids })}`);
    };

    async function insertTask(opts: {
      id?: string;
      responsibleId?: string | null;
      channelId?: string | null;
      visibility?: "open" | "private";
    } = {}) {
      const [task] = await db.insert(issues).values({
        ...(opts.id ? { id: opts.id } : {}),
        companyId,
        title: "Route proof task",
        status: "in_progress",
        identifier: `T-${randomUUID().slice(0, 8)}`,
        createdByAgentId: worker.id,
        assigneeAgentId: worker.id,
        responsibleUserId: opts.responsibleId ?? null,
        channelId: opts.channelId ?? null,
        visibility: opts.visibility ?? "open",
      }).returning();
      return task;
    }

    async function cardOnTask(opts: {
      responsibleId?: string | null;
      channelId?: string | null;
    } = {}) {
      const task = await insertTask(opts);
      const [card] = await db.insert(issueThreadInteractions).values({
        companyId,
        issueId: task.id,
        createdByAgentId: worker.id,
        addresseeUserId: null,
        kind: "request_confirmation",
        status: "pending",
        continuationPolicy: "none",
        requestedResolverPolicy: "human_only",
        effectiveResolverPolicy: "human_only",
        title: "Approve the result?",
        payload: { version: 1, prompt: "Approve the result?" },
      }).returning();
      return { task, card };
    }

    async function insertApproval(linkedIssueIds: string[]) {
      const [approval] = await db.insert(approvals).values({
        companyId,
        type: "request_board_approval",
        status: "pending",
        requestedByAgentId: worker.id,
        payload: { title: "Approve the release" },
      }).returning();
      await db.insert(issueApprovals).values(linkedIssueIds.map((issueId) => ({
        companyId, issueId, approvalId: approval.id,
      })));
      return approval;
    }

    async function feed(userId: string) {
      const path = `/api/companies/${companyId}/attention?all=true&view=mine`;
      const response = await request(appFor(userId)).get(path);
      const body = response.body as AttentionFeed;
      const ids = [
        ...(body.items ?? []).map((item) => item.subject.id),
        ...(body.receipts ?? []).map((receipt) => receipt.sourceId),
      ];
      record(label(userId), "GET", path, response.status, ids);
      return response;
    }

    async function history(userId: string) {
      const path = `/api/companies/${companyId}/attention/history?scope=mine&handledForMe=true`;
      const response = await request(appFor(userId)).get(path);
      const ids = ((response.body?.items ?? []) as Array<{ sourceId: string }>)
        .map((item) => item.sourceId);
      record(label(userId), "GET", path, response.status, ids);
      return response;
    }

    async function readIssue(userId: string, issueId: string) {
      const path = `/api/issues/${issueId}`;
      const response = await request(appFor(userId)).get(path);
      const ids = response.status === 200 && typeof response.body?.id === "string"
        ? [response.body.id] : [];
      record(label(userId), "GET", path, response.status, ids);
      return response;
    }

    async function readApproval(userId: string, approvalId: string) {
      const path = `/api/approvals/${approvalId}`;
      const response = await request(appFor(userId)).get(path);
      const ids = response.status === 200 && typeof response.body?.id === "string"
        ? [response.body.id] : [];
      record(label(userId), "GET", path, response.status, ids);
      return response;
    }

    async function closeCard(userId: string, sourceKind: "issue_thread_interaction" | "approval", sourceId: string) {
      const path = `/api/companies/${companyId}/attention/${sourceKind}/${sourceId}/close`;
      const response = await request(appFor(userId)).post(path)
        .send({ mode: "withdraw", reason: "No longer needed" });
      const ids = [response.body?.sourceId, response.body?.issueId]
        .filter((value): value is string => typeof value === "string");
      record(label(userId), "POST", path, response.status, ids);
      return response;
    }

    return {
      db,
      companyId,
      escalationOwner,
      responsible,
      worker,
      feed,
      history,
      readIssue,
      readApproval,
      closeCard,
      insertTask,
      cardOnTask,
      insertApproval,
    };
  }

  const feedIds = (response: request.Response) =>
    ((response.body as AttentionFeed).items ?? []).map((item) => item.subject.id);
  const receiptIds = (response: request.Response) =>
    ((response.body as AttentionFeed).receipts ?? []).map((receipt) => receipt.sourceId);
  const historyIds = (response: request.Response) =>
    ((response.body?.items ?? []) as Array<{ sourceId: string }>).map((item) => item.sourceId);
  const itemAudience = (response: request.Response, sourceId: string) =>
    ((response.body as AttentionFeed).items ?? []).find((item) => item.subject.id === sourceId)?.audience;

  it("routes a readable task card to the responsible member's inbox and its receipt routes", async () => {
    const f = await fixture();
    const { task, card } = await f.cardOnTask({ responsibleId: f.responsible });

    const responsibleRead = await f.readIssue(f.responsible, task.id);
    expect.soft(responsibleRead.status).toBe(200);

    const responsibleFeed = await f.feed(f.responsible);
    const escalationFeed = await f.feed(f.escalationOwner);
    expect.soft(responsibleFeed.status).toBe(200);
    expect.soft(feedIds(responsibleFeed)).toContain(card.id);
    expect.soft(feedIds(escalationFeed)).not.toContain(card.id);
    expect.soft(itemAudience(responsibleFeed, card.id)).toMatchObject({
      kind: "user", userId: f.responsible, reason: "responsible",
    });

    const closed = await f.closeCard(f.escalationOwner, "issue_thread_interaction", card.id);
    expect.soft(closed.status).toBe(200);

    const responsibleAfter = await f.feed(f.responsible);
    const escalationAfter = await f.feed(f.escalationOwner);
    expect.soft(receiptIds(responsibleAfter)).toContain(card.id);
    expect.soft(receiptIds(escalationAfter)).not.toContain(card.id);

    const responsibleHistory = await f.history(f.responsible);
    const escalationHistory = await f.history(f.escalationOwner);
    expect.soft(responsibleHistory.status).toBe(200);
    expect.soft(historyIds(responsibleHistory)).toContain(card.id);
    expect.soft(historyIds(escalationHistory)).not.toContain(card.id);
  });

  it("falls back to the escalation owner when no responsible member can read the task", async () => {
    const f = await fixture();
    const noResponsible = await f.cardOnTask({ responsibleId: null });

    const [channel] = await f.db.insert(channels).values({
      companyId: f.companyId,
      path: `private/route-proof-${randomUUID().slice(0, 8)}`,
      visibility: "private",
      createdByUserId: f.escalationOwner,
    }).returning();
    await f.db.insert(channelAccessMembers).values({
      companyId: f.companyId,
      channelId: channel.id,
      subjectType: "user",
      subjectId: f.escalationOwner,
    });
    const unreadable = await f.cardOnTask({
      responsibleId: f.responsible,
      channelId: channel.id,
    });

    const responsibleRead = await f.readIssue(f.responsible, unreadable.task.id);
    const escalationRead = await f.readIssue(f.escalationOwner, unreadable.task.id);
    expect.soft(responsibleRead.status).toBe(404);
    expect.soft(escalationRead.status).toBe(200);

    for (const expected of [noResponsible, unreadable]) {
      const responsibleFeed = await f.feed(f.responsible);
      const escalationFeed = await f.feed(f.escalationOwner);
      expect.soft(feedIds(responsibleFeed)).not.toContain(expected.card.id);
      expect.soft(feedIds(escalationFeed)).toContain(expected.card.id);
      expect.soft(itemAudience(escalationFeed, expected.card.id)).toMatchObject({
        kind: "user", userId: f.escalationOwner, reason: "escalation_owner",
      });
    }
  });

  it("never shows a private approval the responsible member cannot read in their inbox or receipts", async () => {
    const f = await fixture();
    const [sharedId, privateId] = [randomUUID(), randomUUID()].sort();
    const shared = await f.insertTask({ id: sharedId, responsibleId: f.responsible });
    const privateTask = await f.insertTask({
      id: privateId,
      responsibleId: f.escalationOwner,
      visibility: "private",
    });

    const privateReadResponsible = await f.readIssue(f.responsible, privateTask.id);
    const privateReadOwner = await f.readIssue(f.escalationOwner, privateTask.id);
    expect.soft(privateReadResponsible.status).toBe(404);
    expect.soft(privateReadOwner.status).toBe(200);

    const privateApproval = await f.insertApproval([shared.id, privateTask.id]);
    const approvalReadResponsible = await f.readApproval(f.responsible, privateApproval.id);
    const approvalReadOwner = await f.readApproval(f.escalationOwner, privateApproval.id);
    expect.soft(approvalReadResponsible.status).toBe(404);
    expect.soft(approvalReadOwner.status).toBe(200);

    const responsibleFeed = await f.feed(f.responsible);
    const escalationFeed = await f.feed(f.escalationOwner);
    expect.soft(feedIds(responsibleFeed)).not.toContain(privateApproval.id);
    expect.soft(feedIds(escalationFeed)).toContain(privateApproval.id);
    expect.soft(itemAudience(escalationFeed, privateApproval.id)).toMatchObject({
      kind: "user", userId: f.escalationOwner, reason: "escalation_owner",
    });

    // A receipt written while the approval was readable must disappear from
    // that member's receipt routes once a private linked task hides it.
    const readableApproval = await f.insertApproval([shared.id]);
    const readableByResponsible = await f.readApproval(f.responsible, readableApproval.id);
    expect.soft(readableByResponsible.status).toBe(200);
    const beforeClose = await f.feed(f.responsible);
    expect.soft(feedIds(beforeClose)).toContain(readableApproval.id);
    expect.soft(itemAudience(beforeClose, readableApproval.id)).toMatchObject({
      kind: "user", userId: f.responsible, reason: "responsible",
    });

    const closed = await f.closeCard(f.escalationOwner, "approval", readableApproval.id);
    expect.soft(closed.status).toBe(200);
    const withReceipt = await f.feed(f.responsible);
    expect.soft(receiptIds(withReceipt)).toContain(readableApproval.id);
    expect.soft(historyIds(await f.history(f.responsible))).toContain(readableApproval.id);

    await f.db.insert(issueApprovals).values({
      companyId: f.companyId, issueId: privateTask.id, approvalId: readableApproval.id,
    });
    const hiddenRead = await f.readApproval(f.responsible, readableApproval.id);
    expect.soft(hiddenRead.status).toBe(404);

    const afterPrivacy = await f.feed(f.responsible);
    const historyAfterPrivacy = await f.history(f.responsible);
    expect.soft(feedIds(afterPrivacy)).not.toContain(readableApproval.id);
    expect.soft(receiptIds(afterPrivacy)).not.toContain(readableApproval.id);
    expect.soft(historyIds(historyAfterPrivacy)).not.toContain(readableApproval.id);
  });

  it("drops a private task receipt from the responsible member's receipt routes", async () => {
    const f = await fixture();
    const { task, card } = await f.cardOnTask({ responsibleId: f.responsible });
    const readable = await f.readIssue(f.responsible, task.id);
    expect.soft(readable.status).toBe(200);

    const routed = await f.feed(f.responsible);
    expect.soft(feedIds(routed)).toContain(card.id);
    const closed = await f.closeCard(f.escalationOwner, "issue_thread_interaction", card.id);
    expect.soft(closed.status).toBe(200);
    const withReceipt = await f.feed(f.responsible);
    expect.soft(receiptIds(withReceipt)).toContain(card.id);
    expect.soft(historyIds(await f.history(f.responsible))).toContain(card.id);

    const [channel] = await f.db.insert(channels).values({
      companyId: f.companyId,
      path: `private/task-proof-${randomUUID().slice(0, 8)}`,
      visibility: "private",
      createdByUserId: f.escalationOwner,
    }).returning();
    await f.db.update(issues).set({ channelId: channel.id }).where(eq(issues.id, task.id));

    const hiddenRead = await f.readIssue(f.responsible, task.id);
    expect.soft(hiddenRead.status).toBe(404);
    const afterPrivacy = await f.feed(f.responsible);
    const historyAfterPrivacy = await f.history(f.responsible);
    expect.soft(feedIds(afterPrivacy)).not.toContain(card.id);
    expect.soft(receiptIds(afterPrivacy)).not.toContain(card.id);
    expect.soft(historyIds(historyAfterPrivacy)).not.toContain(card.id);
  });
});
