import { boardHttp, issueApi } from "./helpers/authenticated-routes.fork.js";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  activityLog, agents, chatTaskHandoffs, heartbeatRuns, issueRelations, issues, issueThreadInteractions,
} from "@paperclipai/db";
import { activityRoutes } from "../routes/activity.js";
import { attentionRoutes } from "../routes/attention.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("bounded issue summaries (fork guards)", () => {
  const ctx = useEmbeddedPostgres("paperclip-issue-summaries-");
  const oldPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  beforeAll(() => { process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce"; });
  afterAll(() => {
    if (oldPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = oldPrivacy;
  });

  async function fixture() {
    const company = await seedCompanyWithBoardAccess(ctx.db, "Summaries");
    const rows = await ctx.db.insert(issues).values([
      { companyId: company.companyId, title: "First", description: "Do not serialize this".repeat(100), status: "todo" },
      { companyId: company.companyId, title: "Second", status: "done" },
    ]).returning();
    const http = await boardHttp(ctx.db, company.userId, issueApi(ctx.db), activityRoutes(ctx.db), attentionRoutes(ctx.db));
    return { ...company, http, rows };
  }
  const url = (companyId: string) => `/api/companies/${companyId}/issues/summaries`;

  // Catch: all task glyph consumers must agree with the authorized detail route.
  it.each(["compact", "index", "rows", "summaries", "search", "attention", "chat-handoffs", "run-activity", "run-context", "blockedBy", "blocks"] as const)(
    "keeps blocked-sign parity on %s", async (surface) => {
      const f = await fixture(), companyId = f.companyId, userId = f.userId;
      const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Reader", role: "engineer", adapterType: "process" }).returning();
      const descriptor = { owner: { userId }, action: "Share the release decision" };
      const tasks = await ctx.db.insert(issues).values([
        { companyId, title: "Parity person", status: "blocked", unblockDescriptor: descriptor, blockedTransitionAt: new Date(), assigneeAgentId: agent!.id },
        { companyId, title: "Parity none", status: "blocked", assigneeAgentId: agent!.id },
        { companyId, title: "Parity derived", status: "in_progress", assigneeAgentId: agent!.id },
      ]).returning();
      await ctx.db.insert(issueThreadInteractions).values(tasks.map(task => ({ companyId, issueId: task.id,
        kind: "request_confirmation", addresseeUserId: userId, effectiveResolverPolicy: "human_only" as const,
        payload: { version: 1 as const, prompt: "Confirm the release" } })));
      const http = f.http, path = `/api/companies/${companyId}`;
      const expected = new Map<string, { unblockDescriptor: unknown; displayStatus: string }>();
      for (const task of tasks) {
        const detail = (await http.get(`/api/issues/${task.id}`).query({ view: "core" }).expect(200)).body;
        expect(detail.unblockDescriptor).toEqual(task.id === tasks[0]!.id ? descriptor : null);
        expect(detail.displayStatus).toBe(task.status === "in_progress" ? "in_review" : "blocked");
        expected.set(task.id, { unblockDescriptor: detail.unblockDescriptor, displayStatus: detail.displayStatus });
      }
      let rows: Array<{ id?: string; issueId?: string; unblockDescriptor?: unknown; displayStatus?: string }>;
      if (surface === "compact" || surface === "index" || surface === "rows") {
        rows = (await http.get(`${path}/issues`).query({ view: surface, ...(surface === "compact" ? { q: "Parity" } : { ids: tasks.map(task => task.id).join(",") }) }).expect(200)).body;
      } else if (surface === "summaries") {
        rows = (await http.get(url(companyId)).query({ ids: tasks.map(task => task.id).join(",") }).expect(200)).body;
      } else if (surface === "search") {
        rows = (await http.get(`${path}/search`).query({ q: "Parity", scope: "issues" }).expect(200)).body.results.map((result: { issue: unknown }) => result.issue);
      } else if (surface === "attention") {
        const feed = (await http.get(`${path}/attention`).query({ all: "true" }).expect(200)).body;
        rows = feed.items.flatMap((item: { subject: { kind: string; id: string }; relatedIssue: { kind: string; id: string } | null }) =>
          [item.subject, item.relatedIssue].filter(subject => subject?.kind === "issue" && expected.has(subject.id)));
      } else if (surface === "chat-handoffs") {
        const [chat] = await ctx.db.insert(issues).values({ companyId, title: "Chat", conversationAgentId: agent!.id, conversationUserId: userId, assigneeAgentId: agent!.id, conversationState: "active" }).returning();
        await ctx.db.insert(chatTaskHandoffs).values(tasks.map(task => ({ companyId, taskId: task.id,
          conversationId: chat!.id, agentId: agent!.id, sessionGeneration: 0 })));
        rows = (await http.get(`/api/issues/${chat!.id}/chat-handoffs`).expect(200)).body.items;
      } else if (surface === "run-activity") {
        const [run] = await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, status: "succeeded" }).returning();
        await ctx.db.insert(activityLog).values(tasks.map(task => ({ companyId, runId: run!.id, entityType: "issue", entityId: task.id,
          actorType: "user", actorId: userId, action: "issue.updated" })));
        rows = (await http.get(`/api/heartbeat-runs/${run!.id}/issues`).expect(200)).body;
      } else if (surface === "run-context") {
        rows = [];
        for (const task of tasks) {
          const [run] = await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, issueId: task.id, status: "succeeded" }).returning();
          rows.push(...(await http.get(`/api/heartbeat-runs/${run!.id}/issues`).expect(200)).body);
        }
      } else {
        const anchor = f.rows[0]!;
        await ctx.db.insert(issueRelations).values(tasks.map(task => ({ companyId, type: "blocks" as const,
          issueId: surface === "blockedBy" ? task.id : anchor.id, relatedIssueId: surface === "blockedBy" ? anchor.id : task.id })));
        rows = (await http.get(`/api/issues/${anchor.id}`).expect(200)).body[surface];
      }
      expect(new Set(rows.map(row => row.issueId ?? row.id))).toEqual(new Set(expected.keys()));
      for (const row of rows) {
        const { unblockDescriptor, displayStatus } = expected.get((row.issueId ?? row.id)!)!;
        expect(row).toMatchObject({ displayStatus });
        if ((surface === "blockedBy" || surface === "blocks") && unblockDescriptor === null) {
          expect(row).not.toHaveProperty("unblockDescriptor");
        } else {
          expect(row).toHaveProperty("unblockDescriptor", unblockDescriptor);
        }
      }
    },
  );

  // The list next to the page asks for these. issue-summaries-routes.test.ts expects the row without its block sign.
  it("gives each readable task one short row in the asked order, and nothing of its text or of a private task", async () => {
    const f = await fixture(), { companyId, userId } = f;
    const [blocked] = await ctx.db.insert(issues).values({ companyId, title: "Blocked", description: "Words only the task page shows",
      status: "blocked", blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: { userId }, action: "Share the release decision" } }).returning();
    const [hidden] = await ctx.db.insert(issues).values({ companyId, title: "Somebody else's private task", visibility: "private",
      responsibleUserId: "another-person", createdByUserId: "another-person" }).returning();
    await ctx.db.update(issues).set({ privacyRootIssueId: hidden!.id }).where(eq(issues.id, hidden!.id));

    const statements: string[] = [];
    const previous = ctx.db.$client.options.debug;
    ctx.db.$client.options.debug = (_connection: number, statement: string) => { statements.push(statement); };
    const asked = [blocked!.id.toUpperCase(), hidden!.id, f.rows[0]!.id, blocked!.id];
    const answer = await f.http.get(url(companyId)).query({ ids: ` ${asked.join(",")} ` });
    ctx.db.$client.options.debug = previous;
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);

    expect(answer.headers["cache-control"]).toBe("private, no-store");
    const row = (task: { id: string; title: string; status: string; updatedAt: Date }) => ({ id: task.id, companyId, title: task.title,
      identifier: null, status: task.status, displayStatus: task.status, updatedAt: task.updatedAt.toISOString(), externalConversationState: null });
    expect(answer.body).toEqual([
      { ...row(blocked!), unblockDescriptor: { owner: { userId }, action: "Share the release decision" },
        blockerAttention: expect.objectContaining({ state: "needs_attention", sampleBlockerIdentifier: null }) },
      { ...row(f.rows[0]!), unblockDescriptor: null },
    ]);
    // It doesn't load the long text only to leave it out.
    expect(statements.some((statement) => statement.includes('from "issues"'))).toBe(true);
    expect(statements.filter((statement) => /"issues"\."description"|select \* from "issues"/.test(statement))).toEqual([]);
  });
});
