import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions,
  agents,
  approvals,
  companies,
  createDb,
  heartbeatRuns,
  issueApprovals,
  issueRelations,
  issues,
  issueThreadInteractions,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;

// The seven variable-IN reads in the assigned-work sweep loader's batch. Each
// must send one SQL text whatever the number of requested task ids is, so the
// server prepares one statement per read instead of one per arity.
const READS = [
  {
    name: "issue flags",
    matches: (sql: string) => sql.includes("from chat_actions chat_unadmitted") && sql.includes('from "issues"'),
  },
  {
    name: "native recovery finalizations",
    matches: (sql: string) =>
      sql.includes('from "native_run_finalizations"') && sql.includes('"native_run_finalizations"."recovery_state"'),
  },
  {
    name: "session goals",
    matches: (sql: string) => sql.includes('from "agent_task_sessions"'),
  },
  {
    name: "pending thread interactions",
    matches: (sql: string) =>
      sql.includes('select "issue_id", count(*)::int from "issue_thread_interactions"'),
  },
  {
    name: "pending approvals",
    matches: (sql: string) =>
      sql.includes('select "issue_approvals"."issue_id", count(*)::int from "issue_approvals" inner join "approvals"'),
  },
  {
    name: "open blockers",
    matches: (sql: string) =>
      sql.includes('"issue_relations"."related_issue_id", count(*) filter'),
  },
  {
    name: "open children",
    matches: (sql: string) => sql.includes('select "parent_id", count(*)::int from "issues"'),
  },
] as const;

describePostgres("assigned-work sweep array parameters", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("assigned-work-sweep-array-params-");
    db = createDb(temporary.connectionString);
  }, 240_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  it("sends one SQL text per loader read for 1, 2 and 5 task ids and returns the same rows", async () => {
    const at = new Date("2026-12-20T12:00:00.000Z");
    const companyId = randomUUID();
    const agentId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Array params ${companyId.slice(0, 8)}`,
      issuePrefix: `A${companyId.slice(0, 7)}`,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Array Params Builder",
      adapterType: "paperclip_runner",
      status: "idle",
    });

    const ids = Array.from({ length: 5 }, () => randomUUID());
    await db.insert(issues).values({
      id: ids[0]!,
      companyId,
      title: "Task 0",
      status: "in_progress",
      assigneeAgentId: agentId,
      issueNumber: 1,
      identifier: `A-1`,
      updatedAt: new Date(at.getTime() - 60 * 60_000),
    });
    await db.insert(issues).values(ids.slice(1).map((id, index) => ({
      id,
      companyId,
      title: `Task ${index + 1}`,
      status: "in_progress",
      assigneeAgentId: agentId,
      issueNumber: index + 2,
      identifier: `A-${index + 2}`,
      parentId: index === 3 ? ids[0]! : null,
      updatedAt: new Date(at.getTime() - 60 * 60_000),
    })));

    // Rows for every batch read, on task 0 except the goal rows, which cover
    // all five tasks. The same task 0 facts must come back for 1, 2 and 5 ids.
    const nativeRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: nativeRunId,
      companyId,
      agentId,
      status: "failed",
      runtimeMode: "native",
      nativeIssueId: ids[0]!,
      contextSnapshot: { issueId: ids[0]! },
      startedAt: new Date(at.getTime() - 30 * 60_000),
      finishedAt: new Date(at.getTime() - 20 * 60_000),
      createdAt: new Date(at.getTime() - 30 * 60_000),
    });
    await db.insert(nativeRunFinalizations).values({
      runId: nativeRunId,
      companyId,
      issueId: ids[0]!,
      phase: "observed",
      recoveryState: "awaiting_evidence",
      leaseExpiresAt: new Date(at.getTime() + 10 * 60_000),
      updatedAt: new Date(at.getTime() - 60_000),
    });
    await db.insert(agentTaskSessions).values(ids.map(id => ({
      companyId,
      agentId,
      adapterType: "paperclip_runner",
      taskKey: id,
      goalStatus: "paused",
      goalDesiredState: "paused",
    })));
    await db.insert(issueThreadInteractions).values({
      companyId,
      issueId: ids[0]!,
      kind: "ask_user_questions",
      status: "pending",
      title: "Proceed?",
      payload: {
        version: 1,
        questions: [{
          id: "q1",
          prompt: "Approve the next step",
          selectionMode: "single",
          required: true,
          options: [{ id: "yes", label: "Yes" }],
        }],
      },
    });
    const approvalId = randomUUID();
    await db.insert(approvals).values({
      id: approvalId,
      companyId,
      type: "approve",
      status: "pending",
      payload: { title: "Approve the next step" },
    });
    await db.insert(issueApprovals).values({ companyId, issueId: ids[0]!, approvalId });
    await db.insert(issueRelations).values({
      companyId,
      issueId: ids[3]!,
      relatedIssueId: ids[0]!,
      type: "blocks",
    });

    const allIssues = await db.select().from(issues).where(eq(issues.companyId, companyId));
    const byId = new Map(allIssues.map(row => [row.id, row]));
    const issueRows = ids.map(id => byId.get(id)!);
    const sweep = assignedWorkSweep(db, { enqueueWakeup: async () => null, now: () => at });

    const captured = new Map<number, Map<string, string[]>>();
    const facts = new Map<number, Awaited<ReturnType<typeof sweep.loadFacts>>>();
    for (const count of [1, 2, 5]) {
      const statements = new Map<string, string[]>();
      const previousDebug = db.$client.options.debug;
      db.$client.options.debug = (_connection, sql) => {
        const read = READS.find(candidate => candidate.matches(sql));
        if (!read) return;
        const existing = statements.get(read.name) ?? [];
        existing.push(sql);
        statements.set(read.name, existing);
      };
      try {
        facts.set(count, await sweep.loadFacts(companyId, issueRows.slice(0, count)));
      } finally {
        db.$client.options.debug = previousDebug;
      }
      captured.set(count, statements);
      for (const read of READS) {
        expect.soft(statements.get(read.name), `${read.name} for ${count} ids`).toHaveLength(1);
      }
    }

    for (const read of READS) {
      const distinct = new Set([1, 2, 5].flatMap(count => captured.get(count)!.get(read.name) ?? []));
      expect.soft(distinct.size, `${read.name}: distinct SQL texts across 1, 2 and 5 ids (${distinct.size})`).toBe(1);
    }

    for (const count of [1, 2, 5]) {
      const rows = facts.get(count)!;
      expect(rows.size, `facts returned for ${count} ids`).toBe(count);
      expect(rows.get(ids[0]!), `task 0 facts for ${count} ids`).toMatchObject({
        sessionGoal: "paused",
        nativeRecoveryPending: true,
        pendingInteractions: 1,
        pendingApprovals: 1,
        openBlockers: 1,
        openChildren: 1,
      });
    }
    expect(facts.get(2)!.get(ids[0]!)).toEqual(facts.get(1)!.get(ids[0]!));
    expect(facts.get(5)!.get(ids[0]!)).toEqual(facts.get(1)!.get(ids[0]!));
    expect(facts.get(5)!.get(ids[1]!)).toEqual(facts.get(2)!.get(ids[1]!));
  }, 120_000);
});
