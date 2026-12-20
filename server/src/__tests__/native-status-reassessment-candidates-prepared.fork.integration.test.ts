import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults,
  statusDecisionEffects, statusDecisions, workAssessments } from "@paperclipai/db";
import { nativeStatusReassessmentWork } from "../services/native-runtime/native-status-reassessment-work.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The reassessment sweep's candidate read runs for every scope the delivery queue wakes. With prepared statements on,
// the client prepares only texts up to 8,192 characters (packages/db/src/prepared-queries.ts), so a longer text is
// parsed and planned on every call. Its pending-effect filter also inlined one parameter per pending decision, so each
// count of pending decisions was a new text. This reads, on the one connection of a prepared client, which candidate
// texts the server holds prepared after each shape of the read: none pending, a few, many, and over the inline limit.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the reassessment candidate read with prepared statements on", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let prepared: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-reassessment-prepared-");
    db = createDb(temporary.connectionString);
    prepared = createDb(temporary.connectionString, { prepare: true, maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.insert(companies).values({ id: companyId, name: "Reassessment", issuePrefix: "RSA" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
  }, 60_000);
  afterAll(async () => {
    await prepared?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** Pending effects for `count` distinct decisions. Only the rows' shape matters here, so their parent rows are not made. */
  const pending = (count: number) => db.transaction(async tx => {
    await tx.execute(sql`set local session_replication_role = replica`);
    await tx.execute(sql`delete from status_decision_effects where company_id = ${companyId}`);
    if (count) await tx.execute(sql`insert into status_decision_effects
      (company_id, issue_id, decision_id, ordinal, effect_kind, target_type, idempotency_key, payload, delivery_state)
      select ${companyId}::uuid, ${issueId}::uuid, gen_random_uuid(), 0, 'comment', 'issue', 'reassessment-prepared-' || g, '{}'::jsonb, 'pending'
      from generate_series(1, ${count}::int) g`);
  });
  const candidateTexts = async () => (await prepared.execute<{ statement: string; generic: string; custom: string }>(sql`
    select statement, generic_plans::text as generic, custom_plans::text as custom from pg_prepared_statements
    where statement like '%"native_run_finalizations"%' and statement like '%conversation_turn_finished%'`))
    .map(row => ({ chars: row.statement.length, generic: Number(row.generic), custom: Number(row.custom), text: row.statement }));

  it("holds one prepared text per shape: no pending effects, any count up to the inline limit, and over it", async () => {
    const work = nativeStatusReassessmentWork(prepared);
    const scope = { companyId };
    const shapes: Record<string, number> = {};
    const executions: Record<string, number> = {};
    for (const [name, count] of [["none", 0], ["one", 1], ["three hundred", 300], ["over the limit", 501]] as const) {
      await pending(count);
      for (let call = 0; call < 3; call += 1) expect(await work.load(scope)).toEqual([]);
      const held = await candidateTexts();
      shapes[name] = held.length;
      executions[name] = held.reduce((sum, text) => sum + text.generic + text.custom, 0);
    }
    // One run's own check reads with the fallback filter.
    expect(await work.check({ id: randomUUID(), companyId, issueId, agentId, dueAt: 0 })).toBeNull();
    const texts = await candidateTexts();
    // The client does prepare: the pending-effect pre-read before each candidate read is held prepared.
    const [held] = await prepared.execute<{ statements: number }>(sql`select count(*)::int as statements from pg_prepared_statements
      where statement like '%status_decision_effects%' and statement not like '%native_run_finalizations%'`);
    console.log(`[reassessment-prepared] ${JSON.stringify({ shapes, otherPrepared: held!.statements,
      texts: texts.map(({ chars, generic, custom }) => ({ chars, generic, custom })) })}`);
    expect(held!.statements).toBeGreaterThan(0);
    // Every shape was prepared, and one and three hundred pending decisions share one text: the three-hundred
    // reads ran on the text the one-decision reads prepared (its executions went from 3 to 6), whatever plan they used.
    expect(shapes).toEqual({ none: 1, one: 2, "three hundred": 2, "over the limit": 3 });
    expect(executions).toEqual({ none: 3, one: 6, "three hundred": 9, "over the limit": 12 });
    expect(texts).toHaveLength(4);
    expect(texts.every(text => text.chars <= 8_192)).toBe(true);
  });

  /** A task whose status changed after `runs` finished native runs, each with its result, assessment and finalization, so that
   * each run is a candidate. `decision` gives each run a status decision whose effect is delivered or pending, or none. */
  async function changedTask(company: string, agent: string, runs: number, decision: "delivered" | "pending" | "none") {
    const issue = randomUUID();
    await db.insert(issues).values({ id: issue, companyId: company, title: "Changed", status: "blocked", statusVersion: runs + 10,
      assigneeAgentId: agent });
    const [contract] = await db.insert(completionContracts).values({ companyId: company, issueId: issue, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", objective: "Work", criteria: [] },
      canonicalSha256: randomUUID().replaceAll("-", ""), createdByActorType: "system", createdByActorId: "test" })
      .returning({ id: completionContracts.id });
    const rows = Array.from({ length: runs }, (_, index) => ({ index, run: randomUUID(), result: randomUUID(), assessment: randomUUID(),
      decision: decision === "none" ? null : randomUUID(), at: new Date(Date.now() - (runs - index) * 60_000) }));
    await db.insert(heartbeatRuns).values(rows.map(row => ({ id: row.run, companyId: company, agentId: agent, invocationSource: "assignment",
      status: "succeeded", runtimeMode: "native", nativeIssueId: issue, completionContractId: contract!.id, contextSnapshot: { issueId: issue },
      createdAt: row.at, startedAt: row.at, finishedAt: new Date(row.at.getTime() + 5_000) })));
    await db.insert(nativeRunResults).values(rows.map(row => ({ id: row.result, companyId: company, issueId: issue, runId: row.run,
      completionContractId: contract!.id, turnId: `turn-${row.index}`, serverFingerprint: `fp-${row.result}`, canonicalSha256: `sha-${row.result}`,
      schemaStatus: "accepted", resultJson: { result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "ok" },
        terminal: { state: "succeeded", reportedWorkDisposition: "yielded" } }, createdAt: row.at })));
    await db.insert(workAssessments).values(rows.map(row => ({ id: row.assessment, companyId: company, issueId: issue, runId: row.run,
      contractId: contract!.id, resultId: row.result, triggerKind: "run_result", triggerActorCompanyId: company, policyVersion: "v1",
      priorIssueStatus: "in_progress", priorStatusVersion: row.index, assessmentJson: { attentionRequests: [] },
      inputDigest: `input-${row.assessment}`, createdAt: row.at })));
    const decided = rows.filter(row => row.decision !== null);
    if (decided.length) {
      await db.insert(statusDecisions).values(decided.map(row => ({ id: row.decision!, companyId: company, issueId: issue, runId: row.run,
        assessmentId: row.assessment, decisionVersion: row.index + 1, policyVersion: "v1", fromStatus: "in_progress", toStatus: "in_progress",
        reasonCode: "live_continuation_registered", decisionJson: { statusAction: "transition", projectedStatusVersion: row.index + 1 },
        decisionDigest: `digest-${row.decision}`, applicationState: "applied", appliedAt: row.at, createdAt: row.at })));
      await db.insert(statusDecisionEffects).values(decided.map(row => ({ companyId: company, issueId: issue, decisionId: row.decision!,
        ordinal: 0, effectKind: "enqueue_continuation", targetType: "agent_wakeup_request", idempotencyKey: `effect-${row.decision}`, payload: {},
        deliveryState: decision === "pending" ? "pending" : "delivered", deliveredAt: decision === "pending" ? null : row.at })));
    }
    await db.insert(nativeRunFinalizations).values(rows.map(row => ({ runId: row.run, companyId: company, issueId: issue, phase: "committed",
      resultId: row.result, assessmentId: row.assessment, decisionId: row.decision, createdAt: row.at, updatedAt: row.at })));
    return { issue, runs: rows.map(row => row.run) };
  }

  it("reads the same candidates on its prepared texts under custom and generic plans, past a page, and skips a pending decision", async () => {
    const company = randomUUID(), agent = randomUUID();
    await db.insert(companies).values({ id: company, name: "Reassessment candidates", issuePrefix: "RSB" });
    await db.insert(agents).values({ id: agent, companyId: company, name: "Agent" });
    // More than one page of candidates (a page is 100), a run whose decision's effect is still pending, one whose effect
    // was delivered, and one without a decision.
    const paged = await changedTask(company, agent, 105, "delivered");
    const eligible = await changedTask(company, agent, 1, "delivered");
    const pendingTask = await changedTask(company, agent, 1, "pending");
    const undecided = await changedTask(company, agent, 1, "none");
    await db.execute(sql`analyze`);
    const expected = [...paged.runs, ...eligible.runs, ...undecided.runs].sort();
    const ids = (entries: Array<{ id: string }>) => entries.map(entry => entry.id);
    const reads = async (target: ReturnType<typeof createDb>) => {
      const work = nativeStatusReassessmentWork(target);
      return {
        company: ids(await work.load({ companyId: company })),
        pending: ids(await work.load({ companyId: company, issueId: pendingTask.issue })),
        eligible: ids(await work.load({ companyId: company, issueId: eligible.issue })),
        undecided: ids(await work.load({ companyId: company, issueId: undecided.issue })),
        check: await work.check({ id: pendingTask.runs[0]!, companyId: company, issueId: pendingTask.issue, agentId: agent, dueAt: 0 }),
      };
    };
    const want = { company: expected, pending: [], eligible: eligible.runs, undecided: undecided.runs, check: null };
    // The default client (no prepared-statement limits of its own), as a reference.
    expect(await reads(db)).toEqual(want);
    const pagedTexts = async () => (await candidateTexts()).filter(text => text.text.includes('"native_run_finalizations"."run_id" > $'));
    expect(await pagedTexts()).toEqual([]);
    try {
      for (const mode of ["force_custom_plan", "force_generic_plan", "force_generic_plan"]) {
        await prepared.execute(sql.raw(`set plan_cache_mode = ${mode}`));
        expect({ mode, ...await reads(prepared) }).toEqual({ mode, ...want });
      }
    } finally {
      await prepared.execute(sql`reset plan_cache_mode`);
    }
    // The page after the first is held prepared and ran on its generic plan twice on this connection, the second time reusing it.
    const after = await pagedTexts();
    expect(after).toHaveLength(1);
    expect(after[0]!.chars).toBeLessThanOrEqual(8_192);
    expect({ generic: after[0]!.generic, custom: after[0]!.custom }).toEqual({ generic: 2, custom: 1 });
  }, 120_000);
});
