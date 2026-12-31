import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, authUsers, companyMemberships, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// An open question waits in a person's Inbox until it is answered, withdrawn, dismissed or expired, or its task closes.
// No comment takes it away: not the person's own, not anybody else's, on a task or in a chat, also when it names nobody.
describe("an open question in a person's Inbox", () => {
  const pg = useEmbeddedPostgres("attention-named-question-");
  const at = (minutes: number) => new Date(Date.now() - 3_600_000 + minutes * 60_000);

  async function fixture() {
    const { db } = pg;
    const { companyId, actor, userId: named } = await seedCompanyWithBoardAccess(db, "Named question");
    const colleague = randomUUID();
    await db.insert(authUsers).values([named, colleague].map(id => ({
      id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values({ companyId, principalId: colleague, principalType: "user", membershipRole: "owner", status: "active" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Helper", status: "idle", adapterType: "process" }).returning();
    const api = (userId: string) => request(routeApp(db, { ...actor, userId }, attentionRoutes, issueRoutes));
    const inbox = async (userId: string) => {
      const feed = await api(userId).get(`/api/companies/${companyId}/attention?view=mine&all=true`).expect(200);
      const summary = await api(userId).get(`/api/companies/${companyId}/attention/summary`).expect(200);
      return { cards: feed.body.items.map((item: { subject: { id: string } }) => item.subject.id), badge: summary.body.deskBadgeCount };
    };
    const task = async (values: Partial<typeof issues.$inferInsert> = {}) => (await db.insert(issues).values({ companyId, title: "Plan the day",
      status: "in_review", identifier: `N-${randomUUID().slice(0, 8)}`, createdByUserId: named, assigneeAgentId: agent!.id, ...values }).returning())[0]!.id;
    const chat = async () => {
      const made = await api(named).post(`/api/companies/${companyId}/chats/${agent!.id}`).send({});
      expect(made.status, JSON.stringify(made.body)).toBeLessThan(300);
      return made.body.id as string;
    };
    const question = async (issueId: string, addresseeUserId: string | null) => (await db.insert(issueThreadInteractions).values({ companyId, issueId,
      createdByAgentId: agent!.id, addresseeUserId, kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", title: "Which day?",
      payload: { version: 1, supersedeOnUserComment: false, questions: [{ id: "day", prompt: "Which day?", selectionMode: "single", options: [{ id: "a", label: "Friday" }] }] },
      createdAt: at(0), updatedAt: at(0) }).returning())[0]!.id;
    const says = (issueId: string, authorUserId: string, body: string, minutes = 5) =>
      db.insert(issueComments).values({ companyId, issueId, authorUserId, authorType: "user", body, createdAt: at(minutes), updatedAt: at(minutes) });
    const pending = async (id: string) => (await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, id)))[0]!.status;
    return { named, colleague, api, inbox, task, chat, question, says, pending };
  }

  it("stays after another person comments on the task, in the Inbox, its count and the chat's list of open questions", async () => {
    const f = await fixture();
    const issueId = await f.task(), chatId = await f.chat(), id = await f.question(issueId, f.named);
    expect(await f.inbox(f.named)).toEqual({ cards: [id], badge: 1 });
    await f.says(issueId, f.colleague, "I moved the notes to the shared folder.");
    expect(await f.pending(id)).toBe("pending");
    expect.soft(await f.inbox(f.named)).toEqual({ cards: [id], badge: 1 });
    expect.soft(await f.inbox(f.colleague)).toEqual({ cards: [], badge: 0 });
    const open = await f.api(f.named).get(`/api/issues/${chatId}/pending-questions`).expect(200);
    expect(open.body.map((item: { subject: { id: string } }) => item.subject.id)).toEqual([id]);
  });

  it("stays in the person's own chat while they write about other things, until they dismiss it", async () => {
    const f = await fixture();
    const issueId = await f.chat(), first = await f.question(issueId, f.named), second = await f.question(issueId, f.named);
    await f.says(issueId, f.named, "What is on for Friday?");
    await f.says(issueId, f.named, "And did the notes arrive?", 6);
    const inbox = await f.inbox(f.named);
    expect(inbox.cards.sort()).toEqual([first, second].sort());
    expect(inbox.badge).toBe(2);
    await f.api(f.named).post(`/api/issues/${issueId}/interactions/${first}/dismiss`).send({}).expect(200);
    expect(await f.inbox(f.named)).toEqual({ cards: [second], badge: 1 });
  });

  it("does not come back after the person dismissed it, also when the company narrows who may answer", async () => {
    const f = await fixture();
    const chatId = await f.chat(), taskId = await f.task(), ids: string[] = [];
    for (const issueId of [chatId, taskId]) {
      const id = await f.question(issueId, f.named);
      await pg.db.update(issueThreadInteractions).set({ requestedResolverPolicy: "anyone", effectiveResolverPolicy: "human_only",
        effectiveResolverPolicySource: "company_cap" }).where(eq(issueThreadInteractions.id, id));
      ids.push(id);
    }
    await f.says(chatId, f.named, "What is on for Friday?");
    await f.says(taskId, f.colleague, "I moved the notes to the shared folder.");
    expect((await f.inbox(f.named)).cards.sort()).toEqual([...ids].sort());
    await f.api(f.named).post(`/api/issues/${chatId}/interactions/${ids[0]}/dismiss`).send({}).expect(200);
    await f.api(f.named).post(`/api/issues/${taskId}/interactions/${ids[1]}/dismiss`).send({}).expect(200);
    expect(await f.inbox(f.named)).toEqual({ cards: [], badge: 0 });
  });

  it("stays after the named person's own comment on the task, or anybody's when it names nobody, until the task is done", async () => {
    const f = await fixture();
    const namedTask = await f.task(), openTask = await f.task();
    const ids = [await f.question(namedTask, f.named), await f.question(openTask, null)];
    expect((await f.inbox(f.named)).cards.sort()).toEqual([...ids].sort());
    await f.says(namedTask, f.named, "The notes are in the shared folder.");
    await f.says(openTask, f.colleague, "Any day is fine.");
    const after = await f.inbox(f.named);
    expect(after.cards.sort()).toEqual([...ids].sort());
    expect(after.badge).toBe(2);
    await f.api(f.named).patch(`/api/issues/${namedTask}`).send({ status: "done" }).expect(200);
    expect(await f.inbox(f.named)).toEqual({ cards: [ids[1]], badge: 1 });
  });
});
