// test-budget:allow-standalone-db: measure the real issue history plan with isolated event statistics.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRuns, issueComments, issues,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { activityRoutes } from "../routes/activity.js";

type Plan = { "Relation Name"?: string; Alias?: string; "Actual Rows": number; "Actual Loops": number; Plans?: Plan[] };
function previewRows(plan: Plan): number {
  const rows = plan["Relation Name"] === "heartbeat_run_events" && ["e", "c"].includes(plan.Alias ?? "")
    ? plan["Actual Rows"] * plan["Actual Loops"] : 0;
  return rows + (plan.Plans ?? []).reduce((sum, child) => sum + previewRows(child), 0);
}

it("keeps the whole chat run list but only reads work for the recent window or explicitly requested runs", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("issue-preview-");
  const db = createDb(postgres.connectionString);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), commentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "History", issuePrefix: "HIST" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", conversationAgentId: agentId,
      conversationUserId: "local-board", assigneeAgentId: agentId, conversationState: "waiting" });
    const replyId = randomUUID();
    const runs = Array.from({ length: 169 }, (_, i) => ({
      id: randomUUID(), companyId, agentId, issueId: i % 2 === 0 && i < 162 ? issueId : null,
      runtimeMode: "native", status: "succeeded", livenessState: "completed",
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, 169 - i)),
      contextSnapshot: { issueId, wakeCommentId: i === 168 ? commentId : randomUUID() },
      resultJson: i === 168 ? { presentationDecision: { chosenSource: "existing_issue_comment", commentId: replyId } } : null,
    }));
    await db.insert(heartbeatRuns).values(runs);
    const oldest = runs.at(-1)!;
    await db.insert(issueComments).values({ companyId, issueId, id: replyId, body: "Answer", createdByRunId: oldest.id });
    await db.insert(activityLog).values(runs.filter(run => !run.issueId).map(run => ({ companyId, actorType: "agent",
      actorId: agentId, action: "issue.updated", entityType: "issue", entityId: issueId, runId: run.id })));
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, payload)
      select company_id, id, agent_id, n, 'research.completed', jsonb_build_object('prpEvent', jsonb_build_object(
        'schema', 'paperclip.prp.event.v1', 'schemaVersion', 1, 'runId', id::text, 'eventType', 'research.completed',
        'payload', '{"schema":"paperclip.research.v1","researchId":"search","status":"completed"}'::jsonb))
      from heartbeat_runs cross join generate_series(1, 6) n where company_id = ${companyId}`);
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, payload)
      select company_id, id, agent_id, 7, 'context.compacted',
        '{"prpEvent":{"payload":{"schema":"paperclip.context.compacted.v1","preTokens":80,"postTokens":20}}}'::jsonb
      from heartbeat_runs where company_id = ${companyId}`);
    await db.execute(sql`analyze heartbeat_run_events`);
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", companyIds: [companyId], userId: "local-board" };
      next();
    });
    app.use("/api", activityRoutes(db));
    const url = `/api/issues/${issueId}/runs`;
    const queries: { query: string; parameters: unknown[] }[] = [];
    db.$client.options.debug = (_, query, parameters) => {
      if (query.includes("from heartbeat_run_events e") && query.includes("from heartbeat_run_events c")) {
        queries.push({ query, parameters: [...parameters] });
      }
    };
    const { body: rows } = await request(app).get(url).expect(200);
    expect(rows.map((row: { runId: string }) => row.runId)).toEqual(runs.map(run => run.id));
    expect(rows.at(-1)).toMatchObject({ status: "succeeded", agentId, wakeCommentId: commentId,
      nativeAnswerCompletions: [expect.objectContaining({ commentId: replyId })] });
    expect(queries).toHaveLength(1);
    const [statement] = queries;
    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement!.query}`, statement!.parameters as never[]);
    const examined = previewRows((explain!["QUERY PLAN"] as { Plan: Plan }[])[0]!.Plan);
    // Six work events and one compaction per run. Count the actual subplan work, not just returned marks.
    expect(examined).toBe(14);
    const preview = [expect.objectContaining({ kind: "progress", name: "research" }),
      expect.objectContaining({ kind: "compaction", preTokens: 80, postTokens: 20 })];
    expect(rows[0].workPreview).toEqual(preview);
    expect(rows[1].workPreview).toEqual(preview);
    expect(rows.slice(2).every((row: object) => !("workPreview" in row))).toBe(true);
    expect((await request(app).get(url).query({ view: "recent" }).expect(200)).body).toEqual(rows.slice(0, 2));
    const older = runs.slice(-3);
    for (const query of [{ runIds: older.map(run => run.id).join(",") },
      { requestCommentIds: older.map(run => run.contextSnapshot.wakeCommentId).join(",") }]) {
      expect((await request(app).get(url).query(query).expect(200)).body)
        .toEqual(rows.slice(-3).map((row: object) => ({ ...row, workPreview: preview })));
    }
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
