import { eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, authUsers, companies, issueThreadInteractions } from "@paperclipai/db";
import { approvalRoutes } from "../routes/approvals.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// Task B waits for task A. A is parked and nobody works on it, so a person has to see that B is stuck,
// unless a request on A is still theirs to answer: then that request is the card.
describe("a request on a parked blocker and the waiting task's card", () => {
  const pg = useEmbeddedPostgres("answered-request-blocker-card-");

  async function waitingTask() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(pg.db, "Requests");
    await pg.db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await pg.db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    // The agent takes no wake, so nothing but the request can cover A.
    const [worker] = await pg.db.insert(agents).values({ companyId, name: "Worker", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }).returning();
    const api = request(routeApp(pg.db, actor, issueRoutes, attentionRoutes, approvalRoutes));
    const post = async (path: string, body: object) => {
      const response = await api.post(`/api${path}`).send(body);
      expect(response.status, `${path} ${JSON.stringify(response.body)}`).toBeLessThan(300);
      return response.body;
    };
    const task = (title: string) => post(`/companies/${companyId}/issues`, { title, status: "backlog", assigneeAgentId: worker!.id });
    const a = await task("Parked"), b = await task("Waits for the parked task");
    await api.patch(`/api/issues/${b.id}`).send({ status: "blocked", blockedByIssueIds: [a.id] }).expect(200);
    const ask = () => post(`/issues/${a.id}/interactions`, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "q", prompt: "Which one?", selectionMode: "single",
        options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] } });
    const confirm = (target?: object) => post(`/issues/${a.id}/interactions`, { kind: "request_confirmation",
      continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Go ahead?", target } });
    const plan = async () => {
      const saved = await api.put(`/api/issues/${a.id}/documents/plan`).send({ title: "Plan", format: "markdown", body: "Do A." });
      expect(saved.status, JSON.stringify(saved.body)).toBeLessThan(300);
      return confirm({ type: "issue_document", key: "plan", revisionId: saved.body.latestRevisionId });
    };
    const approve = () => post(`/companies/${companyId}/approvals`, { type: "request_board_approval",
      requestedByAgentId: worker!.id, payload: { title: "May I?", summary: "One thing to approve" }, issueIds: [a.id] });
    const signIn = () => pg.db.insert(issueThreadInteractions).values({ companyId, issueId: a.id, kind: "connection_intent",
      status: "pending", createdByAgentId: worker!.id, continuationPolicy: "wake_assignee", requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only", addresseeUserId: userId, payload: { version: 1, serviceSlug: "calendar",
        serviceName: "Calendar", requestingAgentId: worker!.id, requestingAgentName: "Worker", phase: "requested" } });
    const comment = () => post(`/issues/${a.id}/comments`, { body: "Take A, please." });

    // The task page reads the graph from the database; the Inbox and its count hand it rows they already loaded.
    async function read() {
      const page = (await api.get(`/api/issues/${b.id}`).expect(200)).body.blockerAttention;
      const [row] = (await api.get(`/api/companies/${companyId}/issues/summaries`).query({ ids: b.id }).expect(200)).body;
      const feed = (await api.get(`/api/companies/${companyId}/attention?view=mine&all=true`).expect(200)).body;
      const count = (await api.get(`/api/companies/${companyId}/attention/summary`).expect(200)).body;
      return { page: page.state, live: page.blockingTreeLive, row: row.blockerAttention.state, count: count.totalCount,
        cards: feed.items.map((item: { sourceKind: string }) => item.sourceKind) };
    }
    return { a, post, ask, confirm, plan, approve, signIn, comment, read };
  }
  type Waiting = Awaited<ReturnType<typeof waitingTask>>;

  const stuck = { page: "needs_attention", live: false, row: "needs_attention", count: 1, cards: ["blocker_attention"] };
  const covered = (card: string) => ({ page: "covered", live: true, row: "covered", count: 1, cards: [card] });

  it.each<[string, (t: Waiting) => Promise<unknown>]>([
    ["there is no request", async () => {}],
    ["the person answered the question with a comment", async t => { await t.ask(); await t.comment(); }],
    ["the person put the question away", async t => {
      await t.post(`/issues/${t.a.id}/interactions/${(await t.ask()).id}/dismiss`, {});
    }],
    ["the person sent the approval back for changes", async t => {
      await t.post(`/approvals/${(await t.approve()).id}/request-revision`, { decisionNote: "Please change it first." });
    }],
  ])("shows the stuck task when %s", async (_name, arrange) => {
    const t = await waitingTask();
    await arrange(t);
    expect(await t.read()).toEqual(stuck);
  });

  it.each<[string, string, (t: Waiting) => Promise<unknown>]>([
    ["a question", "issue_thread_interaction", t => t.ask()],
    ["a new question after an answered one", "issue_thread_interaction", async t => { await t.ask(); await t.comment(); await t.ask(); }],
    ["a verdict, also after a comment", "issue_thread_interaction", async t => { await t.confirm(); await t.comment(); }],
    ["a plan, also after a comment", "issue_thread_interaction", async t => { await t.plan(); await t.comment(); }],
    ["a sign-in, also after a comment", "issue_thread_interaction", async t => { await t.signIn(); await t.comment(); }],
    ["an approval", "approval", t => t.approve()],
  ])("shows only the request while the person still has %s", async (_name, card, arrange) => {
    const t = await waitingTask();
    await arrange(t);
    expect(await t.read()).toEqual(covered(card));
  });
});
