import "../services/heartbeat.js";
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, preparedStatementStats, type Db } from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { chatRunSourceMessageIds } from "../services/chat-channels/run-origin.js";
import { classifyCandidateAction, verifyCandidateRecoveryActions } from "../services/execution-blocker-candidates.js";
import { unresolvedExecutionDispositions } from "../services/execution-recovery-resolution.js";
import { restoreHoldReleasedForCurrentOwnerPredicate } from "../services/execution-blocker.js";
import { readNativeResponsePresentationCandidates } from "../services/native-runtime/native-response-presentation-query.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { nativeProgressPageStatement } from "../services/chat-native-progress.js";
import { readGitHubResponseRuns } from "../services/chat-channels/github/response-run-state.js";
import { fixedLimit, rowsOfLists } from "../services/prepared-pins.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: PostgreSQL plans a prepared statement anew at every call as long as the plan it could keep looks dearer to it. A limit or a list that
// is a parameter makes it look dearer than it is. PostgreSQL itself counts here which plans it used (pg_prepared_statements).
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("plans PostgreSQL keeps", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("kept-plans-");
    db = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
    await db.insert(companies).values({ id: companyId, name: "Plans", issuePrefix: "PLN" });
    await db.insert(agents).values({ id: agentId, companyId, name: "A", status: "running", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    // Many finished runs of many tasks, forty that run, and a long record of events for each of those.
    await db.execute(sql`insert into ${heartbeatRuns} (company_id, agent_id, status, runtime_mode, native_issue_id, context_snapshot, created_at)
      select ${companyId}::uuid, ${agentId}::uuid, 'succeeded', 'native', case when n % 50 = 0 then ${issueId}::uuid end,
        jsonb_build_object('issueId', case when n % 50 = 0 then ${issueId}::text else gen_random_uuid()::text end), now() - n * interval '1 minute' from generate_series(1, 20000) as n`);
    await db.execute(sql`insert into ${heartbeatRuns} (company_id, agent_id, status, runtime_mode, native_issue_id)
      select ${companyId}::uuid, ${agentId}::uuid, 'running', 'native', ${issueId}::uuid from generate_series(1, 40)`);
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type) select r.company_id, r.id, r.agent_id, n, 'workspace.ready'
      from heartbeat_runs r cross join generate_series(1, 2000) as n where r.status = 'running'`);
    await db.execute(sql`analyze`);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** Runs it ten times on one connection: PostgreSQL makes a plan for the values five times and then chooses. */
  async function keeps(run: () => Promise<unknown>, part: string) {
    for (let n = 0; n < 10; n++) await run();
    const rows = await db.execute<{ kept: number; own: number }>(sql`select generic_plans::int as kept, custom_plans::int as own from pg_prepared_statements
      where statement like ${`%${part}%`} and statement not like '%pg_prepared_statements%' order by generic_plans + custom_plans desc limit 1`);
    return rows[0];
  }

  it("the page of native progress", async () => {
    const { statement, values } = nativeProgressPageStatement(db, { since: new Date(0), scope: { companyId, issueId }, cursor: null, pageSize: 200 });
    expect(await keeps(() => statement.execute(values), "safe_native_progress_latest_event")).toEqual({ kept: 5, own: 5 });
  }, 60_000);

  it("shares a plan between the next disposition check and the work batch", async () => {
    let n = 0;
    const counts = await keeps(() => unresolvedExecutionDispositions(db, n++ % 2 ? 1 : 25, new Date()),
      "paperclip:prepare-pin:recovery.dispositions");
    expect(counts).toEqual({ kept: 5, own: 5 });
  }, 60_000);

  it("keeps the ordinary tool binding plan but sees a revoked membership on the very next call", async () => {
    const userId = randomUUID(), task = randomUUID(), runId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "User", email: `${userId}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      membershipRole: "owner", status: "active" });
    await db.insert(issues).values({ id: task, companyId, title: "Read", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: task, runtimeMode: "native",
      status: "running", responsibleUserId: userId });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, task));
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: task, runId });
    const read = () => authority.execute({ tool: "list_documents", callId: randomUUID(), arguments: {} });
    await read();
    expect(await keeps(read, "paperclip:prepare-pin:native.tool-binding")).toEqual({ kept: 5, own: 5 });
    await db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    await expect(read()).rejects.toThrow(/paperclip_runner_task_unavailable|no longer available/i);
  }, 60_000);

  it("the latest run of one GitHub request", async () => {
    const request = { companyId, endpointId: randomUUID(), agentId, issueId, deliveryId: randomUUID(), sourceMessageId: null };
    expect(await keeps(() => readGitHubResponseRuns(db, [request as never]), "github_response_request")).toEqual({ kept: 5, own: 5 });
  }, 60_000);

  it("holds the point and short batch plans but leaves longer lists unmarked", async () => {
    const own = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const scope = { companyId, issueId };
      const progress = nativeProgressPageStatement(own, { since: new Date(0), scope, cursor: null, pageSize: 200 });
      await progress.statement.execute(progress.values);
      await readGitHubResponseRuns(own, [{ companyId, endpointId: randomUUID(), agentId, issueId, deliveryId: randomUUID(), sourceMessageId: null } as never]);
      await chatRunSourceMessageIds(own, [{ id: randomUUID(), companyId, agentId, responsibleUserId: "u", activeIdentityContextId: randomUUID(), nativeIssueId: issueId, issueId: null, contextSnapshot: {} } as never],
        { allowLegacyWakeComment: true, provider: "github" } as never);
      const action = { id: randomUUID(), cause: "legacy_execution_requires_reconciliation", evidence: {}, status: "active" } as never;
      await verifyCandidateRecoveryActions(own, companyId, [{ action, meta: classifyCandidateAction(action) }], restoreHoldReleasedForCurrentOwnerPredicate);
      await readNativeResponsePresentationCandidates(own, scope);
      const sweep = assignedWorkSweep(own, { enqueueWakeup: (async () => null) as never });
      // Read the actual SQL from another connection: a long unmarked list won't be in pg_prepared_statements.
      const [backend] = await own.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      const lastQuery = async () => (await db.execute<{ query: string }>(sql`select query from pg_stat_activity where pid = ${backend!.pid}`))[0]!.query;
      await sweep.listSuspects(scope, null, 100);
      expect(await lastQuery()).toMatch(/^select \/\* paperclip:prepare-long \*\//);
      await sweep.listSuspects({ companyId, issueIds: [issueId, randomUUID(), randomUUID(), randomUUID()] }, null, 100);
      const list = await lastQuery();
      expect(list).toContain('from "issues"');
      expect(list).not.toContain("paperclip:prepare-");
      for (const width of [2, 3]) {
        await sweep.listSuspects({ companyId, issueIds: Array.from({ length: width }, () => randomUUID()) }, null, 100);
        expect(await lastQuery()).toContain("paperclip:prepare-pin:recovery.assigned-batch");
      }
      const held = await own.execute<{ mark: string }>(sql`select distinct substring(statement from 'paperclip:prepare-(?:pin:)?([a-z0-9.-]+)') as mark from pg_prepared_statements
        where statement like '%paperclip:prepare-%' and statement not like '%pg_prepared_statements%' order by 1`);
      expect(held.map(({ mark }) => mark)).toEqual(["chat.native-progress-page", "chat.run-origin-walk", "execution-blocker.verify-candidate",
        "github.response-run-state", "long", "native.response-presentation", "recovery.assigned-batch"]);
      expect(preparedStatementStats(own)).toMatchObject({ pinned: 7 });
      expect(warn.mock.calls.filter(([line]) => String(line).includes("Prepared statement mark"))).toEqual([]);
    } finally { warn.mockRestore(); await own.$client.end({ timeout: 1 }); }
  }, 60_000);

  it("the answers of one task read each of its runs once, and find the same as a free join", async () => {
    // One task whose runs all ended waiting for an answer; every third one failed and has its answer still to present. Beside it very many
    // tasks with one run each: by its statistics PostgreSQL expects one run for each task.
    const task = randomUUID(), runs = 600, all = 20_000;
    const taskOf = sql`case when n <= ${runs}::int then ${task}::uuid else md5('other' || n)::uuid end`;
    await db.insert(issues).values({ id: task, companyId, title: "Long", status: "in_progress", assigneeAgentId: agentId });
    const id = (kind: string) => sql`md5(${`${task}${kind}`}::text || n)::uuid`;
    await db.execute(sql`set session_replication_role = replica`);
    await db.execute(sql`insert into heartbeat_runs (id, company_id, agent_id, status, runtime_mode, native_issue_id, completion_contract_id, native_phase, created_at, finished_at, context_snapshot, result_json)
      select ${id("run")}, ${companyId}::uuid, ${agentId}::uuid, case when n % 3 = 0 then 'failed' else 'succeeded' end, 'native', ${taskOf}, ${id("contract")}, 'committed', now(), now(),
        jsonb_build_object('issueId', (${taskOf})::text), '{}'::jsonb from generate_series(1, ${all}::int) as n`);
    await db.execute(sql`insert into native_run_results (id, company_id, issue_id, run_id, turn_id, completion_contract_id, server_fingerprint, schema_status, result_json, canonical_sha256)
      select ${id("result")}, ${companyId}::uuid, ${taskOf}, ${id("run")}, 't', ${id("contract")}, 'f' || n, 'accepted', jsonb_build_object(
        'terminal', jsonb_build_object('runTerminalState', 'succeeded', 'reportedWorkDisposition', 'yielded', 'turnTerminalState', 'completed'), 'acceptedOutcome', null,
        'result', jsonb_build_object('schema', 'paperclip.run_result.v1', 'reportedWorkDisposition', 'yielded', 'summary', 'x', 'attentionRequests', '[]'::jsonb,
          'continuation', jsonb_build_object('kind', 'response_wake', 'idempotencyKey', 'k', 'summary', 'x'))), 'x' from generate_series(1, ${all}::int) as n`);
    await db.execute(sql`insert into native_run_finalizations (run_id, company_id, issue_id, phase, result_id, assessment_id, decision_id)
      select ${id("run")}, ${companyId}::uuid, ${taskOf}, 'committed', ${id("result")}, ${id("assessment")}, ${id("decision")} from generate_series(1, ${all}::int) as n`);
    await db.execute(sql`insert into status_decisions (id, company_id, issue_id, run_id, assessment_id, decision_version, policy_version, from_status, to_status, reason_code, decision_json, decision_digest, application_state)
      select ${id("decision")}, ${companyId}::uuid, ${taskOf}, ${id("run")}, ${id("assessment")}, n, '1', 'in_progress', 'in_progress', 'response_wake_waiting', '{}', 'd' || n, 'applied' from generate_series(1, ${all}::int) as n`);
    await db.execute(sql`set session_replication_role = origin`);
    await db.execute(sql`analyze heartbeat_runs, native_run_results, native_run_finalizations, status_decisions, issues`);

    const own = createDb(temporary.connectionString, { prepare: true, maxConnections: 1 });
    try {
      const sent: Array<{ text: string; values: unknown[] }> = [], unsafe = own.$client.unsafe.bind(own.$client);
      own.$client.unsafe = ((text: string, values: unknown[] = [], ...rest: unknown[]) => { sent.push({ text, values }); return unsafe(text, values as never, ...rest as []); }) as never;
      expect(await readNativeResponsePresentationCandidates(own, { companyId, issueId: task })).toHaveLength(100);
      const { text, values } = sent.find((statement) => statement.text.includes("ordered_candidate"))!;
      const free = text.replace(/inner join lateral \(select \* from "(\w+)" where [^()]+ offset 0\) "(\w+)" on/g, (_all, table, name) => `inner join "${table}"${name === table ? "" : ` "${name}"`} on`);
      expect(free).not.toContain("offset 0");
      const written = `(${values.map((value) => `'${value}'`).join(", ")})`;
      const seen: Record<string, { rows: string[]; read: number }> = {};
      for (const [name, statement] of [["key", text], ["join", free]] as const) {
        await unsafe(`prepare ${name}_form as ${statement}`);
        await unsafe("set plan_cache_mode = force_generic_plan");
        const [explained] = await unsafe(`explain (analyze, format json) execute ${name}_form${written}`) as unknown as [{ "QUERY PLAN": [{ Plan: Record<string, unknown> }] }];
        let read = 0;
        const walk = (node: Record<string, unknown>) => {
          if (node["Relation Name"]) read += (Number(node["Actual Rows"]) + Number(node["Rows Removed by Filter"] ?? 0)) * Number(node["Actual Loops"]);
          for (const child of (node.Plans as Record<string, unknown>[] | undefined) ?? []) walk(child);
        };
        walk(explained["QUERY PLAN"][0].Plan);
        await unsafe("set plan_cache_mode = auto");
        seen[name] = { rows: (await unsafe(`execute ${name}_form${written}`) as unknown as object[]).map((row) => JSON.stringify(row)), read };
      }
      expect(seen.key!.rows).toHaveLength(100);
      expect(seen.key!.rows).toEqual(seen.join!.rows);
      expect(seen.key!.read, `rows read; with a free join ${seen.join!.read}`).toBeLessThan(10 * runs);
    } finally { await own.$client.end({ timeout: 1 }); }
  }, 60_000);

  it("a list of one entry gives the same rows as the list written with more, and a limit that is no whole number is refused", async () => {
    const read = (ids: string[], names: (string | null)[]) => db.execute(sql`select r.id, r.name, r.ordinal::int as ordinal from ${rowsOfLists("r", [
      { name: "id", type: "uuid", values: ids }, { name: "name", type: "text", values: names }])} order by r.ordinal limit ${fixedLimit(5)}`);
    const [a, b] = [randomUUID(), randomUUID()];
    expect([...await read([a], [null])]).toEqual([{ id: a, name: null, ordinal: 1 }]);
    expect([...await read([a, b], ["it's", null])]).toEqual([{ id: a, name: "it's", ordinal: 1 }, { id: b, name: null, ordinal: 2 }]);
    expect([...await read([], [])]).toEqual([]);
    for (const limit of [-1, 1.5, Number.NaN, Infinity]) expect(() => fixedLimit(limit)).toThrow("invalid fixed limit");
  });
});
