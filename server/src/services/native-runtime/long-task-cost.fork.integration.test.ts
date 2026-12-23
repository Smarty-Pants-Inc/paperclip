import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { leftOutMessagesNote } from "./native-continuation.js";

// Fork suite. A turn's opening asks which answer of the agent was the last one. A task that ran for months has hundreds of runs,
// each with 250 KB of saved context: the question may not open them all. Two callers ask it while they hold the task's row.
describe("the opening of a task with hundreds of runs (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("long-task-cost-");
    db = createDb(temporary.connectionString);
  }, 240_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A task whose agent answered once in each run. Each run's saved context holds `bytes` of text. */
  async function task(count: number, bytes: number, others = 0) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID(), sessionId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Avery", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Ledger", issuePrefix: `L${companyId.slice(0, 6)}`, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner", adapterConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the ledger", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    // Text that does not compress away, as a saved history doesn't.
    await db.execute(sql`with pad as materialized (select string_agg(md5(n::text), '') as text from generate_series(1, ${Math.ceil(bytes / 32)}::int) n)
      insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, native_session_id, runtime_mode, status, invocation_source, created_at, started_at, finished_at, context_snapshot, runner_profile_json)
      select gen_random_uuid(), ${companyId}::uuid, ${agentId}::uuid, ${issueId}::uuid, ${issueId}::uuid, ${sessionId}::uuid, 'legacy', 'succeeded', 'automation',
        now() - make_interval(mins => ${count}::int - n), now() - make_interval(mins => ${count}::int - n), now() - make_interval(mins => ${count}::int - n),
        jsonb_build_object('issueId', ${issueId}::text, 'saved', pad.text, 'executionContinuation', jsonb_build_object('messages', '[]'::jsonb)), '{}'::jsonb
      from generate_series(1, ${count}::int) n, pad`);
    const runs = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.nativeIssueId, issueId)).orderBy(heartbeatRuns.createdAt);
    const answers = await db.insert(issueComments).values(runs.map((run, index) => ({ companyId, issueId, authorType: "agent" as const, authorAgentId: agentId,
      createdByRunId: run.id, body: `Answer ${index + 1}`, createdAt: run.createdAt, updatedAt: run.createdAt }))).returning({ id: issueComments.id, updatedAt: issueComments.updatedAt });
    // Each run resumed the one conversation, was accepted and completed.
    for (const [seq, type] of ["session.resumed", "turn.accepted", "turn.completed"].entries()) {
      await db.execute(sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, stream, message, payload)
        select company_id, agent_id, id, ${seq + 1}::int, ${type}, 'system', 'x', jsonb_build_object('prpEvent', jsonb_build_object('payload', jsonb_build_object('providerSessionId', 'thread')))
        from heartbeat_runs where native_issue_id = ${issueId}::uuid`);
    }
    // What the newest run's opening was made from: every message but its own answer.
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ executionContinuation: {
      messages: answers.slice(0, -1).map(({ id, updatedAt }, index) => ({ id, body: `Answer ${index + 1}`, updatedAt: updatedAt.toISOString(), deleted: false,
        authorType: "agent", authorId: agentId, createdByRunId: runs[index]!.id, sourceTrust: null })) } })}::jsonb` }).where(eq(heartbeatRuns.id, runs.at(-1)!.id));
    // The agent's other tasks: the database then finds this task's runs by the task, as it does in a company that works.
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, created_at, context_snapshot)
      select ${companyId}::uuid, ${agentId}::uuid, 'succeeded', 'automation', now() - make_interval(mins => n), jsonb_build_object('issueId', md5((n % 20)::text))
      from generate_series(1, ${others}::int) n`);
    await db.execute(sql`analyze heartbeat_runs`);
    await db.execute(sql`analyze heartbeat_run_events`);
    const build = (context: Record<string, unknown> = {}, input: Partial<Parameters<typeof buildExecutionContinuation>[0]> = {}) =>
      buildExecutionContinuation({ db, companyId, issueId, agentId, context, summary: null, exposeLowTrustRaw: false, ...input });
    return { companyId, agentId, issueId, userId, sessionId, build, runs: runs.map(run => run.id), answers: answers.map(answer => answer.id) };
  }

  /** How much of the runs' saved contexts these reads opened, in blocks. They run in one transaction, as for a caller that holds the task's row. */
  async function opened(read: (tx: typeof db) => Promise<unknown>) {
    const blocks = async () => Number((await db.execute<{ blocks: string }>(sql`select toast_blks_hit + toast_blks_read as blocks from pg_statio_all_tables where relname = 'heartbeat_runs'`))[0]!.blocks);
    const flushed = (work: (tx: typeof db) => Promise<unknown>) => db.transaction(async tx => { await work(tx as unknown as typeof db); await tx.execute(sql`select pg_stat_force_next_flush()`); });
    await flushed(async () => undefined);
    const before = await blocks();
    await flushed(read);
    return await blocks() - before;
  }

  it("does not open every run's saved context, at a wake or for a caller that holds the task's row", async () => {
    const t = await task(600, 250_000, 3_000), newest = t.runs.at(-1)!;
    const all = await opened(tx => tx.execute(sql`select count(context_snapshot->>'none') from heartbeat_runs where native_issue_id = ${t.issueId}::uuid`));
    expect(all, "the measure sees each of them").toBeGreaterThan(600 * 10);
    const shapes = {
      "a wake in a new conversation": {},
      "a wake in the kept conversation": { previousContextRunId: newest, nativeSessionId: t.sessionId, nativeProviderSessionId: "thread", onNativeReadState: () => undefined },
      "a message after a failed run, and a decision about one": { context: { previousRunId: newest } },
    };
    for (const [name, input] of Object.entries(shapes)) {
      const took: number[] = [];
      for (let n = 0; n < 5; n++) {
        const start = performance.now(), built = await t.build({}, input);
        took.push(performance.now() - start);
        expect(built.answeredBy?.lastAnswerId).toBe(t.answers.at(-1));
      }
      const share = await opened(tx => t.build({}, { ...input, db: tx })) / all;
      process.stderr.write(`[600 runs of 250 KB] ${name}: ${took.map(ms => ms.toFixed(0)).join(", ")} ms; opened as much as ${(share * 600).toFixed(0)} saved contexts\n`);
      expect.soft(share, name).toBeLessThan(1 / 20);
      // The quickest of five: other work on the machine makes one slower, never quicker.
      expect.soft(Math.min(...took), name).toBeLessThan(200);
    }
  }, 300_000);

  it("finds the newest answer whose turn ended well behind turns that were cut, and says that it knows none after 50", async () => {
    const t = await task(60, 100);
    const completed = (runs: string[]) => and(inArray(heartbeatRunEvents.runId, runs), eq(heartbeatRunEvents.eventType, "turn.completed"));
    const cut = async (from: number, to: number) => {
      await db.update(heartbeatRuns).set({ status: "failed" }).where(inArray(heartbeatRuns.id, t.runs.slice(from, to)));
      await db.delete(heartbeatRunEvents).where(completed(t.runs.slice(from, to)));
    };
    await cut(36, 60);
    expect((await t.build()).answeredBy).toEqual({ agentId: t.agentId, lastAnswerId: t.answers[35] });
    // A failed run whose turn the provider completed answered all the same.
    await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: t.runs[40]!, seq: 3, eventType: "turn.completed", stream: "system", message: "done" });
    expect((await t.build()).answeredBy).toEqual({ agentId: t.agentId, lastAnswerId: t.answers[40] });
    await db.delete(heartbeatRunEvents).where(completed([t.runs[40]!]));
    await cut(10, 36);
    expect((await t.build()).answeredBy, "the 51st from the newest").toBeUndefined();
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, t.runs[10]!));
    expect((await t.build()).answeredBy, "the 50th").toEqual({ agentId: t.agentId, lastAnswerId: t.answers[10] });
  }, 120_000);

  it("says of requests that they may not have been answered when the look for an answer ended at its bound", async () => {
    const t = await task(60, 100), before = new Date(Date.now() - 24 * 60 * 60_000);
    // More than later turns bring whole: the note names the call that reads the rest.
    await db.insert(issueComments).values(Array.from({ length: 80 }, (_, index) => ({ companyId: t.companyId, issueId: t.issueId, authorType: "user" as const,
      authorUserId: t.userId, body: `Request ${index}: ${"r".repeat(3_000)}`, createdAt: before, updatedAt: before })));
    // The tenth run from the first answered them all. Then 50 turns were cut, and each of their runs wrote a comment.
    await db.update(heartbeatRuns).set({ status: "failed" }).where(inArray(heartbeatRuns.id, t.runs.slice(10)));
    await db.delete(heartbeatRunEvents).where(and(inArray(heartbeatRunEvents.runId, t.runs.slice(10)), eq(heartbeatRunEvents.eventType, "turn.completed")));
    const note = async () => leftOutMessagesNote(await t.build(), []);
    expect.soft(await note()).toMatch(/^\d+ of the older messages omitted here are from a person or another agent, and may not have been answered\. No later turn brings them\..* \d+ more that may not have been answered follow whole in your next turns\.$/);
    // Without the older runs the look saw every one: none answered.
    await db.delete(issueComments).where(inArray(issueComments.createdByRunId, t.runs.slice(0, 10)));
    expect(await note()).toMatch(/^\d+ of the older messages omitted here are from a person or another agent, and you have not answered them\..* \d+ more that you have not answered follow whole/);
  }, 120_000);

  it("takes no answer from another task's run or from a run without the task's opening, and takes one from a run of before the task had its own column", async () => {
    const t = await task(1, 100);
    const [other] = await db.insert(issues).values({ companyId: t.companyId, title: "Another task", status: "todo", assigneeAgentId: t.agentId }).returning();
    /** A newer answer, by a run of this kind. */
    const answer = async (run: Partial<typeof heartbeatRuns.$inferInsert>) => {
      const [by] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "succeeded", invocationSource: "automation", ...run }).returning();
      const [comment] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, createdByRunId: by!.id, body: "Answer" }).returning();
      return comment!.id;
    };
    const known = async () => (await t.build()).answeredBy?.lastAnswerId;
    await answer({ contextSnapshot: { issueId: other!.id } });
    await answer({ issueId: other!.id, contextSnapshot: { issueId: other!.id } });
    await answer({ issueId: t.issueId, contextSnapshot: { issueId: t.issueId, resumeSessionGoalHeartbeat: true } });
    expect(await known()).toBe(t.answers[0]);
    const old = await answer({ contextSnapshot: { issueId: t.issueId } });
    expect(await known()).toBe(old);
  }, 120_000);
});
