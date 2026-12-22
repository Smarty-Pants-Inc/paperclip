// test-budget:allow-standalone-db: needs an isolated wake history and one dedicated backend for plan inspection
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

it("checks a restricted run's exact task without reading unrelated wakes", async () => {
  const fixture = await startEmbeddedPostgresTestDatabase("human-directed-read-");
  const db = createDb(fixture.connectionString, { maxConnections: 1, prepare: true });
  const previous = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const rootIssueId = randomUUID();
    const trustBoundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId, issueIds: [rootIssueId] };
    await db.insert(companies).values({ id: companyId, name: "Board", issuePrefix: "DIR" });
    await db.insert(issues).values({ id: rootIssueId, companyId, title: "Review scope" });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Reviewer", adapterType: "process",
      permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: { trustBoundary } },
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agentId, status: "active", membershipRole: "member",
    });
    await db.insert(issues).values({ id: issueId, companyId, title: "Outside scope", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", contextSnapshot: { issueId },
    });
    const app = express();
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const token = createLocalAgentJwt(agentId, companyId, "process", runId);
    const read = () => request(app).get(`/api/issues/${issueId}`).set("Authorization", `Bearer ${token}`);
    const client = db.$client;
    const denied = await read();
    expect([403, 404]).toContain(denied.status);
    const statements = await client`select statement from pg_prepared_statements
<<<<<<< 2915f192afca5a8321ab6961344e19afa1918422
      where statement like '%WITH RECURSIVE current_run%' and statement not like '%pg_prepared_statements%'`;
=======
      where statement like '%WITH RECURSIVE current_task%' and statement not like '%pg_prepared_statements%'`;
>>>>>>> fe4a5389cb8c9bcf60c717954d8e530a3fb9fe21
    expect(statements).toHaveLength(1);
    const query = String(statements[0]!.statement);
    // The run probe names the company once more than the statement before this change.
    const params = [...(query.includes("$9") ? "rcacaacca" : "rcacaaca")].map(k => k === "r" ? runId : k === "c" ? companyId : agentId);
    // Exercise the statement prepared by GET, including exact row identity and
    // multiplicity. Roll each independent history back on this test backend.
    const otherCompany = randomUUID(), otherAgent = randomUUID(), parent = randomUUID();
    await db.insert(companies).values({ id: otherCompany, name: "Other", issuePrefix: "OTH" });
    await db.insert(agents).values({ id: otherAgent, companyId, name: "Next reviewer" });
    await db.insert(heartbeatRuns).values({
      id: parent, companyId, agentId, status: "failed", contextSnapshot: { taskId: issueId },
    });
    type Wake = {
      company?: string; agent?: string; run?: string | null; source?: string; reason?: string;
      status?: string; actor?: string; actorId?: string; key?: string; payload?: unknown;
    };
    const board = { issueId, _paperclipWakeContext: { source: "issue.comment" } };
    const assignment = { run: null, reason: "issue_human_assignment" };
    const cases: Array<[string, boolean, Wake[], string?]> = [
      ["direct", true, [{}]],
      ["retry", true, [{ run: parent }], "retry"],
      ["retry cycle", true, [{ run: parent }], "cycle"],
      ["cycle without direction", false, [], "cycle"],
      ["cancelled ancestor", false, [{ run: parent }], "cancelled"],
      ["old assignment", true, [{ source: "assignment", reason: "issue_assigned", payload: { taskId: issueId } }]],
      ["no origin on automation", false, [{ payload: { issueId } }]],
      ["plugin", false, [{ payload: { issueId, _paperclipWakeContext: { source: "plugin:example" } } }]],
      ["external", false, [{ key: "chat-inbound:message" }]],
      ["skipped", false, [{ status: "skipped" }]],
      ["cancelled", false, [{ status: "cancelled" }]],
      ["not a user", false, [{ actor: "agent" }]],
      ["empty actor", false, [{ actorId: "  " }]],
      ["other task", false, [{ payload: { ...board, issueId: rootIssueId, taskId: issueId } }]],
      ["other agent", false, [{ agent: otherAgent }]],
      ["other company", false, [{ company: otherCompany }]],
      ["reassigned", false, [{}], "reassigned"],
      ["run context string", false, [{}], "string"],
      ["wake context string", false, [{ payload: { issueId, _paperclipWakeContext: JSON.stringify(board._paperclipWakeContext) } }]],
      ["conversation", true, [], "conversation"],
      ["retained", true, [assignment]],
      ["retained nested task", true, [{ ...assignment, payload: { _paperclipWakeContext: { source: "issue.assigned", taskId: issueId } } }]],
      ["retained other company", false, [{ ...assignment, company: otherCompany }]],
      ["incomplete", false, [{ ...assignment, status: "queued" }]],
      ["unrelated run", false, [{ ...assignment, run: parent }]],
      ["task prefix only", false, [{ ...assignment, payload: { ...board, taskId: issueId + "x", issueId: null } }]],
      ["both paths", true, [assignment, {}, {}]],
    ];
    await client.begin(async sp => {
      for (const [name, allowed, wakes, state] of cases) {
        await sp.unsafe("savepoint history");
        if (state === "reassigned") await sp`update issues set assignee_agent_id = ${otherAgent} where id = ${issueId}`;
        if (state === "string") await sp`update heartbeat_runs set context_snapshot = to_jsonb(context_snapshot::text) where id = ${runId}`;
        if (state === "conversation") await sp`update issues set conversation_agent_id = ${agentId},
          conversation_user_id = 'board-user', conversation_state = 'active' where id = ${issueId}`;
        if (state === "retry" || state === "cycle" || state === "cancelled") {
          await sp`update heartbeat_runs set retry_of_run_id = ${parent} where id = ${runId}`;
          if (state === "cycle") await sp`update heartbeat_runs set retry_of_run_id = ${runId} where id = ${parent}`;
          if (state === "cancelled") await sp`update heartbeat_runs set status = 'cancelled' where id = ${parent}`;
        }
        for (const wake of wakes) {
          await sp`insert into agent_wakeup_requests
            (company_id, agent_id, run_id, source, reason, status, requested_by_actor_type, requested_by_actor_id, idempotency_key, payload)
            values (${wake.company ?? companyId}, ${wake.agent ?? agentId}, ${wake.run === undefined ? runId : wake.run},
              ${wake.source ?? "automation"}, ${wake.reason ?? "issue_commented"}, ${wake.status ?? "completed"},
              ${wake.actor ?? "user"}, ${wake.actorId ?? "board-user"}, ${wake.key ?? null}, ${JSON.stringify(wake.payload ?? board)}::text::jsonb)`;
        }
        const rows = await sp.unsafe(query, params);
        expect([...rows], name).toEqual(allowed ? [{ id: issueId }] : []);
        await sp.unsafe("rollback to history");
        await sp.unsafe("release history");
      }
    });
    const count = 20_000;
    await client`insert into agent_wakeup_requests
        (company_id, agent_id, source, reason, status, run_id, requested_by_actor_type, requested_by_actor_id, payload)
      select ${companyId}, ${agentId}, 'assignment',
        case when n % 20 = 0 then 'issue_human_assignment' else 'issue_assigned' end,
        'completed', case when n % 10 <> 0 then gen_random_uuid() end, 'user', 'board-user',
        jsonb_build_object('issueId', gen_random_uuid(), '_paperclipWakeContext', jsonb_build_object('source','issue.assignment'))
      from generate_series(1, ${count}::int) n`;
    // A generic plan assumes an average agent. With many small agents it may read this one's whole index range.
    await client`insert into agents (company_id, name) select ${companyId}, 'peer ' || n from generate_series(1, 299) n`;
    await client`insert into agent_wakeup_requests (company_id, agent_id, source, reason, status, run_id, payload)
      select ${companyId}, id, 'automation', 'issue_commented', 'completed', gen_random_uuid(), jsonb_build_object('issueId', gen_random_uuid())
      from agents, generate_series(1, 60) where name like 'peer %'`;
    await client`analyze agent_wakeup_requests`;
    for (const mode of ["auto", "force_generic_plan"]) {
      await client.unsafe("set plan_cache_mode = " + mode);
      await client.unsafe("prepare directed as " + query);
      const call = "execute directed(" + params.map(id => "'" + id + "'").join(",") + ")";
      const [row] = await client.unsafe("explain (analyze, buffers, timing off, format json) " + call);
      const { Plan } = row!["QUERY PLAN"][0];
      expect(Plan["Actual Rows"]).toBe(0);
      expect.soft(Plan["Shared Hit Blocks"] + Plan["Shared Read Blocks"], mode).toBeLessThanOrEqual(20);
      await client.unsafe("deallocate directed");
      expect([403, 404]).toContain((await read()).status);
    }
    await client`insert into agent_wakeup_requests
      (company_id, agent_id, source, reason, status, requested_by_actor_type, requested_by_actor_id, payload)
      values (${companyId}, ${agentId}, 'assignment', 'issue_human_assignment', 'completed',
        'user', 'board-user', ${JSON.stringify(board)}::text::jsonb)`;
    const granted = await read();
    expect(granted.status).toBe(200);
    expect(granted.body.id).toBe(issueId);
  } finally {
    if (previous === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previous;
    await db.$client.end();
    await fixture.cleanup();
  }
}, 90_000);
