import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { promisify } from "node:util";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, companies, createDb, executionWorkspaces, heartbeatRuns, issues,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";

it("finds the live workspaces on a terminal sweep page without repeatedly reading unrelated links", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("terminal-page-");
  const db = createDb(postgres.connectionString);
  try {
    const companyId = randomUUID(), other = randomUUID(), agentId = randomUUID(), peer = randomUUID();
    await db.insert(companies).values([
      { id: companyId, name: "Page", issuePrefix: "PAGE" },
      { id: other, name: "Other", issuePrefix: "OTHER" },
    ]);
    await db.insert(agents).values([
      { companyId, id: agentId, name: "Worker" },
      { companyId: other, id: peer, name: "Peer" },
    ]);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status)
      select ${companyId}, ${agentId}, case when n <= 200 then 'queued' else 'succeeded' end
      from generate_series(1, 100000) n`);
    await db.execute(sql`insert into issues (company_id, title, status)
      select ${companyId}, 'History ' || n, 'done' from generate_series(1, 19000) n`);
    await db.execute(sql`analyze issues`);
    await db.execute(sql`insert into execution_workspaces (company_id, mode, strategy_type, name, status)
      select ${companyId}, 'shared_workspace', 'project_primary', 'Old ' || n, 'archived'
      from generate_series(1, 1000) n`);
    await db.execute(sql`insert into issues (company_id, title, execution_workspace_id, status)
      select company_id, name, id, 'done' from execution_workspaces`);

    await db.execute(sql`insert into issues (company_id, title, execution_run_id, status)
      select company_id, 'Active', id, 'in_progress' from heartbeat_runs where status = 'queued'`);

    const running = randomUUID(), queued = randomUUID(), finished = randomUUID(), foreign = randomUUID();
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, id: running, status: "running" },
      { companyId, agentId, id: queued, status: "queued" },
      { companyId, agentId, id: finished, status: "succeeded" },
      { companyId: other, agentId: peer, id: foreign, status: "running" },
    ]);
    const old = new Date(Date.now() - 10 * 86_400_000);
    const page = Array.from({ length: 50 }, () => ({ id: randomUUID(), companyId, sourceIssueId: randomUUID() }));
    const [source, direct, both, stale, wrongRun, wrongIssue] = page;
    await db.insert(issues).values(page.map((w, i) => ({
      companyId, id: w.sourceIssueId, title: "Source", updatedAt: old,
      status: i < 3 ? "done" : "todo", completedAt: i < 3 ? old : null,
      checkoutRunId: w === source ? running : w === stale ? finished : null,
      executionRunId: w === both ? queued : w === wrongRun ? foreign : null,
    })));
    const noSource = { id: randomUUID(), companyId, sourceIssueId: null };
    await db.insert(executionWorkspaces).values([...page, noSource].map(w => ({
      ...w, mode: "shared_workspace", strategyType: "project_primary", name: w.id, updatedAt: old,
    })));
    // Each shared workspace also has a history of completed work with no run pointers.
    await db.execute(sql`insert into issues (company_id, title, status, execution_workspace_id)
      select company_id, 'Shared ' || n, 'done', id from execution_workspaces
      cross join generate_series(1, 40) n where status = 'active'`);
    await db.insert(issues).values([
      { companyId, title: "Direct", checkoutRunId: finished, executionWorkspaceId: direct!.id, executionRunId: queued },
      { companyId, title: "Both", executionWorkspaceId: both!.id, checkoutRunId: running },
      { companyId, title: "No source", executionWorkspaceId: noSource.id, checkoutRunId: queued },
      { companyId: other, title: "Foreign", executionWorkspaceId: wrongIssue!.id, checkoutRunId: foreign },
    ]);
    await db.execute(sql`analyze issues`);
    await db.execute(sql`analyze heartbeat_runs`);

    const { stdout } = await promisify(execFile)(process.execPath, [
      "--import", "tsx", join(import.meta.dirname, "fixtures/terminal-workspace-sweep.fork.ts"),
    ], { cwd: import.meta.dirname, env: { ...process.env, SWEEP_TEST_DATABASE_URL: postgres.connectionString } });
    const { result, pages } = JSON.parse(stdout.trim().split("\n").at(-1)!) as {
      result: unknown; pages: { query: string; params: string[] }[];
    };
    expect(result).toMatchObject({ checked: 50, skippedActiveRun: 3, skippedNonTerminalTree: 47 });
    expect(pages).toHaveLength(1);
    const { query, params } = pages[0]!;
    const ids = async (args: string[]) => (await db.$client.unsafe(query, args)).map(row => row.id).sort();
    const expected = [source!.id, direct!.id, both!.id];
    expect(await ids(params)).toEqual(expected.sort());
    // The sweep filters out null sources. Exercise that input with the exact statement it sent.
    expect(await ids([JSON.stringify([...page, noSource])])).toEqual([...expected, noSource.id].sort());

    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query}`, params);
    const [{ Plan: plan }] = explain!["QUERY PLAN"] as [{ Plan: Record<string, number> }];
    // Count warm hits too. A separate pair of index probes per live run exceeds this budget.
    expect(plan["Shared Hit Blocks"]! + plan["Shared Read Blocks"]!).toBeLessThan(350);
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
