// Ours (fork): a long chat's first read carries each tool call's name, not its audit record.
// On one long chat (Dec 2026) the 50 newest activity rows were 141 KB of the 316 KB chat-bootstrap, and 123 KB of them were tool
// gateway rows: the redacted result, arguments and headers of each call. The page waits for the bootstrap before it
// draws the newest message, and no chat reader uses those fields. The recent window (both chat-bootstrap forms and
// `GET /issues/:id/activity?view=recent`) keeps every row in order, every task row as stored, and a tool row's name;
// the full read keeps everything. Real PostgreSQL and the real issue and activity routes; nothing is mocked.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { expect, it } from "vitest";
import { activityLog, agents, issues } from "@paperclipai/db";
import { activityRoutes } from "../routes/activity.js";
import { issueRoutes } from "../routes/issues.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

type Row = { id: string; action: string; details: Record<string, unknown> | null };

// About the size of one call's record there: a redacted result summary of a few KB, plus arguments and headers.
const summary = (kind: string, n: number) => ({ kind, redacted: true, preview: `${kind} `.repeat(Math.ceil(n / (kind.length + 1))).slice(0, n) });

describeEmbeddedPostgres("a chat's first read carries each tool call's name, not its audit record", () => {
  const ctx = useEmbeddedPostgres("paperclip-chat-bootstrap-recent-activity-");

  /** A chat shaped like that chat's newest 50 rows: 34 tool gateway rows among the task's own. */
  async function chat() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Recent activity");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Smarty" }).returning();
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id,
      conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "waiting" });
    const start = Date.UTC(2026, 11, 20, 11, 0, 0);
    const tool = { tool: "mcp.paperclip:call_api", upstreamToolName: "call_api", source: "agent", decision: "allowed" };
    const rows = Array.from({ length: 50 }, (_, i) => {
      const at = new Date(start + i * 30_000);
      const base = { companyId, actorType: "agent", actorId: agent!.id, agentId: agent!.id, entityType: "issue", entityId: issueId, createdAt: at };
      switch (i % 10) {
        case 0: return { ...base, action: "issue.comment_added", details: { commentId: randomUUID(), bodySnippet: "Done.", followUpRequested: true } };
        case 1: return { ...base, action: "issue.queued_comment_steered", details: { commentId: randomUUID(), targetRunId: randomUUID() } };
        case 2: return { ...base, action: "issue.updated", details: { status: "in_progress", conversationState: "waiting" } };
        case 3: return { ...base, action: "tool_gateway.discovery", details: { ...tool, visibleToolsHash: "a".repeat(64), visibleToolCount: 75,
          gatewaySessionId: randomUUID(), runId: randomUUID(), issueId, gatewayId: randomUUID(), reasonCode: "listed" } };
        case 4: case 5: case 6: return { ...base, action: "tool_gateway.call_allowed", details: { ...tool,
          argumentsSummary: summary("arguments", 330), gatewaySessionId: randomUUID(), runId: randomUUID(), issueId, connectionId: randomUUID(),
          invocationId: randomUUID(), applicationId: randomUUID(), catalogEntryId: randomUUID(), applicationKey: "paperclip" } };
        default: return { ...base, action: "tool_gateway.call_completed", details: { ...tool, result: "ok",
          resultSummary: summary("result", 4_000), execution: { attempt: 1, durationMs: 512, outcome: "succeeded", notes: summary("execution", 480) },
          argumentsSummary: summary("arguments", 320), headerSummary: summary("headers", 220), promptInjection: { verdict: "clean", score: 0.01 },
          gatewaySessionId: randomUUID(), runId: randomUUID(), issueId, invocationId: randomUUID() } };
      }
    });
    await ctx.db.insert(activityLog).values(rows);
    return { companyId, issueId, app: routeApp(ctx.db, actor, issueRoutes, activityRoutes) };
  }

  it("keeps the recent window's rows, its task rows as stored and each tool row's name, and drops the tool rows' records", async () => {
    const f = await chat();
    const full = await request(f.app).get(`/api/issues/${f.issueId}/activity`);
    const one = await request(f.app).get(`/api/issues/${f.issueId}/chat-bootstrap`);
    const many = await request(f.app).get(`/api/companies/${f.companyId}/issues/chat-bootstrap`).query({ ids: f.issueId });
    const recent = await request(f.app).get(`/api/issues/${f.issueId}/activity`).query({ view: "recent" });
    const stored = full.body as Row[];
    const byId = new Map(stored.map((row) => [row.id, row]));
    const windows: Row[][] = [one.body?.recentActivity ?? [], many.body?.items?.[0]?.recentActivity ?? [], recent.body ?? []];
    const named = (details: Record<string, unknown> | null) =>
      Object.fromEntries(["tool", "upstreamToolName", "toolTitle", "source", "decision", "reasonCode"]
        .filter((key) => details && key in details).map((key) => [key, details![key]]));
    const read = (rows: Row[]) => ({
      rows: rows.map((row) => row.id),
      taskRowsAsStored: rows.filter((row) => !row.action.startsWith("tool_gateway.")).every((row) =>
        JSON.stringify(row.details) === JSON.stringify(byId.get(row.id)?.details)),
      toolRowsNamedOnly: rows.filter((row) => row.action.startsWith("tool_gateway.")).every((row) =>
        JSON.stringify(row.details) === JSON.stringify(named(byId.get(row.id)?.details ?? null))),
      toolRows: rows.filter((row) => row.action.startsWith("tool_gateway.")).length,
      // That chat's 50 rows were 141 KB, 123 KB of it tool rows; these are about 130 KB as stored. Only the tool rows' names stay.
      underAQuarter: JSON.stringify(rows).length < JSON.stringify(stored.slice(0, 50)).length / 4,
    });
    const want = { rows: stored.slice(0, 50).map((row) => row.id), taskRowsAsStored: true, toolRowsNamedOnly: true, toolRows: 35, underAQuarter: true };
    expect({
      status: [full.status, one.status, many.status, recent.status],
      fullKeepsRecords: stored.filter((row) => row.action === "tool_gateway.call_completed").every((row) => typeof row.details?.resultSummary === "object"),
      fullSize: JSON.stringify(stored).length > 100_000,
      windows: windows.map(read),
    }).toEqual({ status: [200, 200, 200, 200], fullKeepsRecords: true, fullSize: true, windows: [want, want, want] });
  }, 60_000);
});
