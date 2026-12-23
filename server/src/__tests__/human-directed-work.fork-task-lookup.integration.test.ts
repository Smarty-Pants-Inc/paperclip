import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  companies,
  createDb,
  heartbeatRuns,
  issues,
  type Db,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
  type EmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { withHumanDirectedWork } from "../services/human-directed-work.js";
import type { TrustPresetResolution } from "../services/trust-preset-resolver.js";

// Fork-only: the task lookup in withHumanDirectedWork reads each run's task id
// once and reaches tasks and retry parents by primary key. This file checks it
// returns exactly what the earlier text comparison returned, for every case,
// with both one-shot and cached generic plans, and bounds the pages the cached
// generic plan reads for a run with a large snapshot and an agent with many tasks.

const embeddedSupport = await getEmbeddedPostgresTestSupport();
const describeEmbedded = embeddedSupport.supported ? describe : describe.skip;

type Input = { companyId: string; agentId: string; runId: string };

/** The earlier statement, kept verbatim as the reference for identical results. */
async function referenceIssueId(db: Db, input: Input): Promise<string | null> {
  const rows = await db.execute<{ id: string }>(sql`
    WITH RECURSIVE current_task AS (
      SELECT i.id, i.conversation_agent_id, i.conversation_user_id, r.id AS run_id
      FROM heartbeat_runs r
      JOIN issues i ON i.id::text = coalesce(r.context_snapshot->>'issueId', r.context_snapshot->>'taskId')
        AND i.company_id = r.company_id AND i.assignee_agent_id = r.agent_id
      WHERE r.id = ${input.runId}::uuid AND r.company_id = ${input.companyId}::uuid
        AND r.agent_id = ${input.agentId}::uuid AND r.status = 'running'
    ), task_runs AS (
      SELECT r.id, r.retry_of_run_id
      FROM heartbeat_runs r JOIN current_task t ON t.run_id = r.id
      UNION
      SELECT parent.id, parent.retry_of_run_id
      FROM heartbeat_runs parent JOIN task_runs child ON parent.id = child.retry_of_run_id
      JOIN current_task t ON t.id::text = coalesce(parent.context_snapshot->>'issueId', parent.context_snapshot->>'taskId')
      WHERE parent.company_id = ${input.companyId}::uuid AND parent.agent_id = ${input.agentId}::uuid
        AND parent.status <> 'cancelled'
    )
    SELECT t.id FROM current_task t
    WHERE (t.conversation_agent_id = ${input.agentId}::uuid AND t.conversation_user_id IS NOT NULL)
      OR EXISTS (
        SELECT 1 FROM agent_wakeup_requests w
        WHERE (w.run_id IN (SELECT id FROM task_runs) OR
            (w.run_id IS NULL AND w.reason = 'issue_human_assignment' AND w.status = 'completed'))
        AND w.company_id = ${input.companyId}::uuid AND w.agent_id = ${input.agentId}::uuid
          AND w.requested_by_actor_type = 'user' AND nullif(trim(w.requested_by_actor_id), '') IS NOT NULL
          AND w.status NOT IN ('skipped', 'cancelled')
          AND (w.payload->'_paperclipWakeContext'->>'source' LIKE 'issue.%'
            OR (NOT (w.payload ? '_paperclipWakeContext')
              AND w.source = 'assignment' AND w.reason = 'issue_assigned'))
          AND coalesce(w.payload->>'issueId', w.payload->>'taskId',
            w.payload->'_paperclipWakeContext'->>'issueId', w.payload->'_paperclipWakeContext'->>'taskId') = t.id::text
          AND (w.idempotency_key IS NULL OR w.idempotency_key NOT LIKE 'chat-inbound:%')
      )
  `);
  return (rows as unknown as Array<{ id: string }>)[0]?.id ?? null;
}

describeEmbedded("withHumanDirectedWork task lookup (fork)", () => {
  let embedded: EmbeddedPostgresTestDatabase;
  let db: Db;
  let preparedDb: Db;
  let companyId: string;
  let agentId: string;
  let otherAgentId: string;
  let issueNumber = 0;

  beforeAll(async () => {
    embedded = await startEmbeddedPostgresTestDatabase("paperclip-hdw-task-lookup-");
    db = createDb(embedded.connectionString);
    preparedDb = createDb(embedded.connectionString, { prepare: true });
    companyId = randomUUID();
    agentId = randomUUID();
    otherAgentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Task Lookup Co", issuePrefix: "TLC", issueCounter: 100 });
    await db.insert(agents).values([
      { id: agentId, companyId, name: "Reviewer", role: "engineer", adapterType: "process" },
      { id: otherAgentId, companyId, name: "Other", role: "engineer", adapterType: "process" },
    ]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await embedded?.cleanup();
  });

  function resolution(issueId: string): TrustPresetResolution {
    return {
      kind: "low_trust_review",
      preset: LOW_TRUST_REVIEW_PRESET,
      boundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId, issueIds: [issueId] },
      sourcePresets: { issue: LOW_TRUST_REVIEW_PRESET },
    };
  }

  async function task(overrides: Partial<typeof issues.$inferInsert> = {}) {
    const id = randomUUID();
    issueNumber += 1;
    await db.insert(issues).values({
      id, companyId, title: `Task ${issueNumber}`, status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, issueNumber, identifier: `TLC-${issueNumber}`, ...overrides,
    });
    return id;
  }

  async function run(contextSnapshot: Record<string, unknown> | null, overrides: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({
      id, companyId, agentId, invocationSource: "assignment", status: "running",
      contextSnapshot: contextSnapshot ?? undefined, ...overrides,
    });
    return id;
  }

  async function userWake(issueId: string, overrides: Partial<typeof agentWakeupRequests.$inferInsert> = {}) {
    await db.insert(agentWakeupRequests).values({
      companyId, agentId, source: "assignment", reason: "issue_assigned", status: "completed",
      requestedByActorType: "user", requestedByActorId: "user-1",
      payload: { issueId, _paperclipWakeContext: { source: "issue.assigned" } }, ...overrides,
    });
  }

  async function expectSameAsReference(runId: string, issueId: string, expected: string | null) {
    const input = { companyId, agentId, runId };
    const reference = await referenceIssueId(db, input);
    expect(reference).toBe(expected);
    const oneShot = await withHumanDirectedWork(db, resolution(issueId), input);
    expect(oneShot.kind === "low_trust_review" ? oneShot.humanDirectedIssueId ?? null : null).toBe(reference);
    // Cached generic plans are what a pooled server with prepared statements runs.
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const generic = await preparedDb.transaction(async (tx) => {
        await tx.execute(sql`set local plan_cache_mode = force_generic_plan`);
        return withHumanDirectedWork(tx as unknown as Db, resolution(issueId), input);
      });
      expect(generic.kind === "low_trust_review" ? generic.humanDirectedIssueId ?? null : null).toBe(reference);
    }
  }

  it("matches the earlier text comparison for task ids in the run snapshot", async () => {
    const byIssueId = await task();
    const r1 = await run({ issueId: byIssueId });
    await userWake(byIssueId, { runId: r1 });
    await expectSameAsReference(r1, byIssueId, byIssueId);

    const byTaskId = await task();
    const r2 = await run({ taskId: byTaskId });
    await userWake(byTaskId, { runId: r2, payload: { taskId: byTaskId, _paperclipWakeContext: { source: "issue.assigned" } } });
    await expectSameAsReference(r2, byTaskId, byTaskId);

    const upper = await task();
    const r3 = await run({ issueId: upper.toUpperCase() });
    await userWake(upper, { runId: r3 });
    await expectSameAsReference(r3, upper, null);

    const malformed = await task();
    const r4 = await run({ issueId: "not-a-uuid", taskId: malformed });
    await userWake(malformed, { runId: r4 });
    await expectSameAsReference(r4, malformed, null);

    const braces = await task();
    const r5 = await run({ issueId: `{${braces}}` });
    await userWake(braces, { runId: r5 });
    await expectSameAsReference(r5, braces, null);

    const empty = await task();
    const r6 = await run({});
    await userWake(empty, { runId: r6 });
    await expectSameAsReference(r6, empty, null);

    const nullSnapshot = await task();
    const r7 = await run(null);
    await userWake(nullSnapshot, { runId: r7 });
    await expectSameAsReference(r7, nullSnapshot, null);

    const numeric = await task();
    const r8 = await run({ issueId: 42, taskId: numeric });
    await userWake(numeric, { runId: r8 });
    await expectSameAsReference(r8, numeric, null);
  });

  it("matches for run, task and assignee state", async () => {
    const otherAssignee = await task({ assigneeAgentId: otherAgentId });
    const r1 = await run({ issueId: otherAssignee });
    await userWake(otherAssignee, { runId: r1 });
    await expectSameAsReference(r1, otherAssignee, null);

    const finished = await task();
    const r2 = await run({ issueId: finished }, { status: "succeeded" });
    await userWake(finished, { runId: r2 });
    await expectSameAsReference(r2, finished, null);

    const conversation = await task({ conversationAgentId: agentId, conversationUserId: "user-1", conversationState: "active" });
    const r3 = await run({ issueId: conversation });
    await expectSameAsReference(r3, conversation, conversation);

    const noWake = await task();
    const r4 = await run({ issueId: noWake });
    await expectSameAsReference(r4, noWake, null);
  });

  it("matches across retry chains", async () => {
    const chained = await task();
    const grandparent = await run({ issueId: chained }, { status: "failed" });
    const parent = await run({ taskId: chained }, { status: "failed", retryOfRunId: grandparent });
    const child = await run({ issueId: chained }, { retryOfRunId: parent });
    await userWake(chained, { runId: grandparent });
    await expectSameAsReference(child, chained, chained);

    const cancelledLink = await task();
    const cancelledParent = await run({ issueId: cancelledLink }, { status: "cancelled" });
    const afterCancelled = await run({ issueId: cancelledLink }, { retryOfRunId: cancelledParent });
    await userWake(cancelledLink, { runId: cancelledParent });
    await expectSameAsReference(afterCancelled, cancelledLink, null);

    const otherTask = await task();
    const switched = await task();
    const otherTaskParent = await run({ issueId: otherTask }, { status: "failed" });
    const switchedChild = await run({ issueId: switched }, { retryOfRunId: otherTaskParent });
    await userWake(switched, { runId: otherTaskParent });
    await expectSameAsReference(switchedChild, switched, null);

    const upperParentTask = await task();
    const upperParent = await run({ issueId: upperParentTask.toUpperCase() }, { status: "failed" });
    const upperChild = await run({ issueId: upperParentTask }, { retryOfRunId: upperParent });
    await userWake(upperParentTask, { runId: upperParent });
    await expectSameAsReference(upperChild, upperParentTask, null);

    const cycleTask = await task();
    const cycleA = await run({ issueId: cycleTask }, { status: "failed" });
    const cycleB = await run({ issueId: cycleTask }, { status: "failed", retryOfRunId: cycleA });
    await db.update(heartbeatRuns).set({ retryOfRunId: cycleB }).where(eq(heartbeatRuns.id, cycleA));
    const cycleChild = await run({ issueId: cycleTask }, { retryOfRunId: cycleA });
    await userWake(cycleTask, { runId: cycleB });
    await expectSameAsReference(cycleChild, cycleTask, cycleTask);
  });

  it("matches for wake records without a run", async () => {
    const backlog = await task();
    const r1 = await run({ issueId: backlog });
    await userWake(backlog, {
      reason: "issue_human_assignment", status: "completed",
      payload: { issueId: backlog, _paperclipWakeContext: { source: "issue.backlog_assignment" } },
    });
    await expectSameAsReference(r1, backlog, backlog);

    const inbound = await task();
    const r2 = await run({ issueId: inbound });
    await userWake(inbound, { runId: r2, idempotencyKey: `chat-inbound:${randomUUID()}` });
    await expectSameAsReference(r2, inbound, null);

    const legacy = await task();
    const r3 = await run({ issueId: legacy });
    await userWake(legacy, { runId: r3, payload: { issueId: legacy } });
    await expectSameAsReference(r3, legacy, legacy);
  });

  it("matches for a person's task, a person's chat, an agent's own task, a run without a task and a deleted run", async () => {
    const personTask = await task();
    const personRun = await run({ issueId: personTask });
    await userWake(personTask, { runId: personRun });
    await expectSameAsReference(personRun, personTask, personTask);

    // A task a person opened as a chat with the agent carries the person on the task itself.
    const chat = await task({ conversationAgentId: agentId, conversationUserId: "user-2", conversationState: "active" });
    const chatRun = await run({ issueId: chat });
    await userWake(chat, { runId: chatRun, reason: "issue_commented", payload: { issueId: chat, _paperclipWakeContext: { source: "issue.comment" } } });
    await expectSameAsReference(chatRun, chat, chat);

    const own = await task();
    const ownRun = await run({ issueId: own });
    await userWake(own, { runId: ownRun, requestedByActorType: "agent", requestedByActorId: agentId });
    await expectSameAsReference(ownRun, own, null);

    const withoutTask = await run({ source: "schedule" });
    await expectSameAsReference(withoutTask, own, null);

    const deleted = await run({ issueId: personTask });
    await userWake(personTask, { runId: deleted });
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, deleted));
    await expectSameAsReference(deleted, personTask, null);
  });

  it("reads a large run snapshot once, not once per task the agent holds, under a generic plan", async () => {
    const heldTasks = 600;
    // The snapshot takes some 30 pages. Reading it once per held task takes tens of thousands.
    const pageBound = 1_000;
    const busyAgentId = randomUUID();
    await db.insert(agents).values({ id: busyAgentId, companyId, name: "Busy", role: "engineer", adapterType: "process" });
    // Many companies and agents with a few tasks each: a generic plan then expects about one task per agent, and
    // reaches the run's task through the agent's task list instead of the primary key.
    await db.$client.unsafe(`
      with c as (
        insert into companies (name, issue_prefix) select 'Filler ' || g, 'F' || g from generate_series(1, 25) g returning id
      ), a as (
        insert into agents (company_id, name, role, adapter_type)
        select c.id, 'Filler ' || g, 'engineer', 'process' from c, generate_series(1, 12) g returning id, company_id
      )
      insert into issues (company_id, title, status, assignee_agent_id)
      select a.company_id, 'Filler', 'in_progress', a.id from a, generate_series(1, 5)`);
    await db.$client.unsafe(
      `insert into issues (company_id, title, status, assignee_agent_id)
       select $1::uuid, 'Held ' || g, 'in_progress', $2::uuid from generate_series(1, ${heldTasks}) g`,
      [companyId, busyAgentId],
    );
    const issueId = await task({ assigneeAgentId: busyAgentId });
    const snapshot = Array.from({ length: 6_000 }, () => randomUUID()).join("");
    const runId = await run({ issueId, snapshot }, { agentId: busyAgentId });
    await userWake(issueId, { runId, agentId: busyAgentId });
    await db.$client.unsafe("analyze companies, agents, issues, heartbeat_runs, agent_wakeup_requests");

    const input = { companyId, agentId: busyAgentId, runId };
    let statement: { text: string; params: unknown[] } | undefined;
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection, text, params) => {
      if (text.includes("current_task")) statement = { text, params: [...params] };
    };
    try {
      const result = await withHumanDirectedWork(db, resolution(issueId), input);
      expect(result).toMatchObject({ humanDirectedIssueId: issueId });
    } finally {
      db.$client.options.debug = previousDebug;
    }
    expect(statement).toBeDefined();

    const args = statement!.params.map((value) => `'${String(value).replace(/'/g, "''")}'`).join(", ");
    const [row] = await db.$client.begin(async (tx) => {
      await tx.unsafe("set local plan_cache_mode = force_generic_plan");
      await tx.unsafe(`prepare human_directed_work as ${statement!.text}`);
      const plan = await tx.unsafe(`explain (analyze, buffers, format json) execute human_directed_work(${args})`);
      await tx.unsafe("deallocate human_directed_work");
      return plan;
    });
    const top = (row!["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>)[0]!.Plan;
    expect(top["Actual Rows"]).toBe(1);
    expect(Number(top["Shared Hit Blocks"]) + Number(top["Shared Read Blocks"])).toBeLessThan(pageBound);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
