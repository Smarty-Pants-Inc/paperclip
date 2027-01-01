import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, authUsers, companyMemberships, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { attentionRoutes } from "../routes/attention.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { issueRoutes } from "../routes/issues.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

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
    const api = (userId: string) => request(routeApp(db, { ...actor, userId }, attentionRoutes, issueRoutes, headlessQueuesEventsRoutes));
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
    const question = async (
      issueId: string, addresseeUserId: string | null,
      { createdByUserId, ...flags }: { createdByUserId?: string; supersedeOnUserComment?: boolean } = {},
    ) => (await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByUserId,
      createdByAgentId: createdByUserId ? null : agent!.id, addresseeUserId, kind: "ask_user_questions",
      status: "pending", continuationPolicy: "wake_assignee", title: "Which day?",
      payload: { version: 1, ...flags, questions: [{ id: "day", prompt: "Which day?", selectionMode: "single", options: [{ id: "a", label: "Friday" }] }] },
      createdAt: at(0), updatedAt: at(0) }).returning())[0]!.id;
    const says = (issueId: string, authorUserId: string, body: string, minutes = 5) =>
      db.insert(issueComments).values({ companyId, issueId, authorUserId, authorType: "user", body, createdAt: at(minutes), updatedAt: at(minutes) });
    const pending = async (id: string) => (await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, id)))[0]!.status;
    return { companyId, named, colleague, api, inbox, task, chat, question, says, pending };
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

  it("still leaves once the named person comments on the task, or anybody does when it names nobody", async () => {
    const f = await fixture();
    const namedTask = await f.task(), openTask = await f.task();
    const ids = [await f.question(namedTask, f.named), await f.question(openTask, null)];
    expect((await f.inbox(f.named)).cards.sort()).toEqual(ids.sort());
    await f.says(namedTask, f.named, "Take Friday.");
    await f.says(openTask, f.colleague, "Any day is fine.");
    expect(await f.inbox(f.named)).toEqual({ cards: [], badge: 0 });
  });

  it("keeps a question after the named person's own task comment when supersedeOnUserComment is false", async () => {
    const f = await fixture();
    const task = await f.task(), id = await f.question(task, f.named, { supersedeOnUserComment: false });
    await f.says(task, f.named, "The notes are in the shared folder.");
    expect(await f.inbox(f.named)).toEqual({ cards: [id], badge: 1 });
  });

  it("keeps an unaddressed question after a comment when supersedeOnUserComment is false", async () => {
    const f = await fixture();
    const task = await f.task(), id = await f.question(task, null, { supersedeOnUserComment: false });
    await f.says(task, f.colleague, "I moved the notes.");
    expect(await f.inbox(f.named)).toEqual({ cards: [id], badge: 1 });
  });

  it("keeps a transferred legacy /ask question in the recipient's Inbox after the asker comments", async () => {
    const f = await fixture();
    // Seed the old /ask payload without supersedeOnUserComment, independent of what new requests save.
    const task = await f.task(), id = await f.question(task, null, { createdByUserId: f.named });
    await f.api(f.named).post(`/api/companies/${f.companyId}/attention/issue_thread_interaction/${id}/transfer`)
      .send({ userId: f.colleague }).expect(200);
    expect(await f.inbox(f.colleague)).toEqual({ cards: [id], badge: 1 });
    await f.api(f.named).post(`/api/issues/${task}/comments`).send({ body: "The notes are in the shared folder." }).expect(201);
    expect(await f.pending(id)).toBe("pending");
    expect(await f.inbox(f.colleague)).toEqual({ cards: [id], badge: 1 });
    await f.api(f.colleague).post(`/api/issues/${task}/comments`).send({ body: "Take Friday." }).expect(201);
    expect(await f.inbox(f.colleague)).toEqual({ cards: [], badge: 0 });
  });

  it("keeps a legacy /ask question when it is handed to a person who commented before the hand-over", async () => {
    const f = await fixture();
    const task = await f.task(), id = await f.question(task, f.named);
    await f.says(task, f.colleague, "I moved the notes to the shared folder.");
    expect(await f.inbox(f.named)).toEqual({ cards: [id], badge: 1 });
    await f.api(f.named).post(`/api/companies/${f.companyId}/attention/issue_thread_interaction/${id}/transfer`)
      .send({ userId: f.colleague }).expect(200);
    expect(await f.pending(id)).toBe("pending");
    expect(await f.inbox(f.named)).toEqual({ cards: [], badge: 0 });
    expect(await f.inbox(f.colleague)).toEqual({ cards: [id], badge: 1 });
    await f.api(f.colleague).post(`/api/issues/${task}/comments`).send({ body: "Take Friday." }).expect(201);
    expect(await f.inbox(f.colleague)).toEqual({ cards: [], badge: 0 });
  });

  it("keeps a new /ask question after people comment on the task", async () => {
    const f = await fixture();
    const task = await f.task();
    const asked = await f.api(f.named).post(`/api/issues/${task}/ask`).send({ question: "Which day?", choices: ["Friday", "Monday"] });
    expect(asked.status, JSON.stringify(asked.body)).toBe(200);
    const [card] = await pg.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, task));
    for (const person of [f.named, f.colleague]) {
      await f.api(person).post(`/api/issues/${task}/comments`).send({ body: "The notes are in the shared folder." }).expect(201);
      expect(await f.pending(card!.id)).toBe("pending");
      expect((await f.inbox(f.named)).cards).toContain(card!.id);
    }
  });

  it("keeps a named question in the person's own chat even when supersedeOnUserComment is true", async () => {
    const f = await fixture();
    const chat = await f.chat(), id = await f.question(chat, f.named, { supersedeOnUserComment: true });
    await f.says(chat, f.named, "Did the notes arrive?");
    expect(await f.pending(id)).toBe("pending");
    expect(await f.inbox(f.named)).toEqual({ cards: [id], badge: 1 });
  });

  it.each(["done", "cancelled"])("does not list historical questions on a %s task, regardless of the flag", async (status) => {
    const f = await fixture();
    const task = await f.task();
    const ids = [
      await f.question(task, f.named),
      await f.question(task, f.named, { supersedeOnUserComment: false }),
      await f.question(task, f.named, { supersedeOnUserComment: true }),
    ];
    await f.says(task, f.colleague, "I moved the notes.");
    expect((await f.inbox(f.named)).cards.sort()).toEqual(ids.sort());
    if (status === "done") {
      await f.api(f.named).patch(`/api/issues/${task}`).send({ status }).expect(200);
    } else {
      // Keep the rows pending to test the list filter, not cancellation's automatic expiry.
      await pg.db.update(issues).set({ status }).where(eq(issues.id, task));
    }
    for (const id of ids) expect(await f.pending(id)).toBe("pending");
    expect(await f.inbox(f.named)).toEqual({ cards: [], badge: 0 });
  });
});
