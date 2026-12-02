import { randomBytes, randomUUID } from "node:crypto";
import { eq, getTableName, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companySkills, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { buildSkillMentionHref } from "@paperclipai/shared";
import { resolveRunScopedMentionedSkillKeys } from "./heartbeat/run-preparation.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { undeliveredLegacyUserCommentIds } from "./explicit-native-continuation.js";
import { PaperclipRunnerToolAuthority } from "./native-runtime/paperclip-runner-tool-authority.js";
import { deliveredQueuedCommentIds, readByEarlierTurnCommentIds, taskHistoryReadsForRun } from "./queued-comment-delivery.js";
import { PaperclipRunnerSemanticAuthority } from "./native-runtime/runner-semantic-authority.js";

const support = await getEmbeddedPostgresTestSupport();
const USER = "history-read-user";

describe.skipIf(!support.supported)("task history reads", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-history-read-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function seed() {
    const [company] = await db.insert(companies).values({ name: "History read", issuePrefix: `H${randomUUID().slice(0, 4)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Codie", adapterType: "paperclip_runner" }).returning();
    const issueId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, status: "running",
      runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId,
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId } }).returning();
    await db.insert(issues).values({ id: issueId, companyId: company!.id, title: "Fix the reports", status: "in_progress",
      assigneeAgentId: agent!.id, executionRunId: run!.id });
    return { companyId: company!.id, agentId: agent!.id, issueId, runId: run!.id };
  }

  const comment = async (f: Awaited<ReturnType<typeof seed>>, body: string) => (await db.insert(issueComments).values({
    companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: USER, body }).returning())[0]!;

  async function readHistory(f: Awaited<ReturnType<typeof seed>>) {
    const reader = new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId });
    try { await reader.execute({ tool: "get_task_history", callId: randomUUID(), arguments: {} }); } finally { reader.close(); }
  }

  it("marks opening and delivered steer requests, not queued arrivals, until saved replies cover them", async () => {
    const f = await seed(), opening = await comment(f, "Check the report."), steer = await comment(f, "Explain the totals."), queued = await comment(f, "Sort the ledger.");
    const tool = new PaperclipRunnerToolAuthority(db, f), semantic = new PaperclipRunnerSemanticAuthority(db, f);
    const check = async (ids?: string[]) => {
      const actual = await tool.execute({ tool: "get_task_history", callId: randomUUID(), arguments: {} });
      const result = await semantic.dispatch({ callId: randomUUID(), operationId: "get_task_history", input: {},
        correlation: { runId: f.runId, normalizedSessionId: randomUUID(), turnId: "history", itemId: "history" } });
      for (const history of [actual, result.ok && result.value]) {
        expect((history as Record<string, unknown>).beingAnsweredByYouInThisTurn).toEqual(ids?.map(id => `comment:${id}`));
        expect(history).toMatchObject({ arrivedDuringThisTurn: expect.arrayContaining([`comment:${queued.id}`]) });
      }
    };
    try {
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, wakeCommentIds: [opening.id], wakeCommentId: opening.id } }).where(eq(heartbeatRuns.id, f.runId));
      await check([opening.id]);
      const acknowledgements = { [steer.id]: { status: "acknowledged" }, [queued.id]: { status: "pending" } };
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: acknowledgements } }).where(eq(heartbeatRuns.id, f.runId));
      await check([opening.id, steer.id]);
      const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, body: "The totals match." }).returning();
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: acknowledgements,
        continuousReplies: { final: { questionCommentIds: [opening.id, steer.id], commentId: reply!.id } } } }).where(eq(heartbeatRuns.id, f.runId));
      await check();
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: acknowledgements,
        personStop: { returned: [opening.id, steer.id] } } }).where(eq(heartbeatRuns.id, f.runId));
      await check();
    } finally { tool.close(); }
  });

  const finish = (f: { runId: string }, status: "succeeded" | "failed") => db.update(heartbeatRuns)
    .set({ status, finishedAt: new Date(Date.now() + 1_000) }).where(eq(heartbeatRuns.id, f.runId));

  function observeQueries() {
    const queries: Array<{ sql: string; params: unknown[] }> = [];
    const observed = new Proxy(db, { get(target, key) {
      if (key !== "select") return Reflect.get(target, key);
      return (...fields: Parameters<typeof db.select>) => {
        const builder = target.select(...fields), from = builder.from.bind(builder);
        builder.from = ((table: Parameters<typeof from>[0]) => {
          const selection = from(table), execute = selection.execute.bind(selection);
          selection.execute = async () => {
            if (getTableName(table as typeof issueComments) === "issue_comments") queries.push(selection.toSQL());
            return execute();
          };
          return selection;
        }) as typeof builder.from;
        return builder;
      };
    }});
    return { observed, queries };
  }

  it("reuses unchanged comment skill mentions but refreshes edits, deletions, title and access after a failed run", async () => {
    const f = await seed();
    const [a, b, c] = await db.insert(companySkills).values(["a", "b", "c"].map(key => ({ companyId: f.companyId,
      key, slug: key, name: key, markdown: "Fixture skill" }))).returning();
    const mention = (id: string) => `[skill](${buildSkillMentionHref(id)})`;
    expect(await resolveRunScopedMentionedSkillKeys({ db, companyId: f.companyId, issueId: f.issueId })).toEqual([]);
    const first = await comment(f, mention(a!.id));
    const { observed, queries } = observeQueries();
    const resolve = () => resolveRunScopedMentionedSkillKeys({ db: observed, companyId: f.companyId, issueId: f.issueId });
    expect(await resolve()).toEqual([a!.key]);
    queries.length = 0;
    await finish(f, "failed");
    expect(await resolve()).toEqual([a!.key]);
    expect(queries.filter(query => /select.*"body"/s.test(query.sql))).toHaveLength(0);
    const second = await comment(f, mention(b!.id));
    queries.length = 0;
    expect(await resolve()).toEqual([a!.key, b!.key]);
    const bodyReads = queries.filter(query => /select.*"body"/s.test(query.sql));
    expect(bodyReads).toHaveLength(1);
    expect(bodyReads[0]!.params).toContain(second.id);
    expect(bodyReads[0]!.params).not.toContain(first.id);
    // Preserve sub-millisecond revision identity, not just JS Date precision.
    await db.update(issueComments).set({ body: mention(c!.id), updatedAt: sql`${issueComments.updatedAt} + interval '1 microsecond'` })
      .where(eq(issueComments.id, first.id));
    expect(new Set(await resolve())).toEqual(new Set([c!.key, b!.key]));
    // Two edits may share their application timestamp; the row version must change.
    await db.update(issueComments).set({ body: mention(a!.id) }).where(eq(issueComments.id, first.id));
    expect(new Set(await resolve())).toEqual(new Set([a!.key, b!.key]));
    await db.transaction(async tx => {
      const resolveTx = () => resolveRunScopedMentionedSkillKeys({ db: tx as unknown as typeof db, companyId: f.companyId, issueId: f.issueId });
      await tx.update(issueComments).set({ body: mention(c!.id) }).where(eq(issueComments.id, first.id));
      expect(new Set(await resolveTx())).toEqual(new Set([c!.key, b!.key]));
      await tx.update(issueComments).set({ body: mention(a!.id) }).where(eq(issueComments.id, first.id));
      expect(new Set(await resolveTx())).toEqual(new Set([a!.key, b!.key]));
    });
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, first.id));
    expect(await resolve()).toEqual([b!.key]);
    await db.update(issues).set({ title: mention(c!.id) }).where(eq(issues.id, f.issueId));
    expect(await resolve()).toEqual([c!.key, b!.key]);
    await db.update(issues).set({ description: mention(a!.id) }).where(eq(issues.id, f.issueId));
    expect(await resolve()).toEqual([c!.key, a!.key, b!.key]);
    await db.update(issues).set({ description: null }).where(eq(issues.id, f.issueId));
    await expect(resolveRunScopedMentionedSkillKeys({ db: observed, companyId: f.companyId, issueId: f.issueId,
      actor: { type: "none" } })).rejects.toThrow("referenced skill is unavailable");
    expect(await resolveRunScopedMentionedSkillKeys({ db: observed, companyId: randomUUID(), issueId: f.issueId })).toEqual([]);
    // A new DB handle (as after a process restart) must reconstruct the set.
    const restarted = createDb(database.connectionString);
    try { expect(await resolveRunScopedMentionedSkillKeys({ db: restarted, companyId: f.companyId, issueId: f.issueId })).toEqual([c!.key, b!.key]); }
    finally { await restarted.$client.end(); }
    await db.delete(issueComments).where(eq(issueComments.id, second.id));
    expect(await resolve()).toEqual([c!.key]);
  });

  it("does not detoast old run contexts or probe their events for a new comment revision", async () => {
    const f = await seed();
    const old = new Date(Date.now() - 120_000);
    const padding = randomBytes(32 * 1024).toString("base64");
    const runs = await db.insert(heartbeatRuns).values(Array.from({ length: 300 }, () => ({ companyId: f.companyId,
      agentId: f.agentId, nativeIssueId: f.issueId, status: "succeeded", startedAt: old, finishedAt: old,
      contextSnapshot: { issueId: f.issueId, padding } }))).returning({ id: heartbeatRuns.id });
    await db.insert(heartbeatRunEvents).values(runs.flatMap(run => Array.from({ length: 10 }, (_, seq) => ({
      companyId: f.companyId, agentId: f.agentId, runId: run.id, seq, eventType: "task_history.read",
      payload: { comments: { [randomUUID()]: old.toISOString() } }, createdAt: old }))));
    const fresh = await comment(f, "A new request");
    await db.execute(sql`ANALYZE heartbeat_runs`);
    await db.execute(sql`ANALYZE heartbeat_run_events`);
    const { observed, queries } = observeQueries();
    expect(await readByEarlierTurnCommentIds(observed, { ...f, currentRunId: f.runId, commentIds: [fresh.id] })).toEqual(new Set());
    const query = queries.at(-1)!;
    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query.sql}`, query.params as never[]);
    const plan = explain["QUERY PLAN"][0].Plan;
    console.log("new-comment read plan", JSON.stringify(explain["QUERY PLAN"]));
    expect(Number(plan["Shared Hit Blocks"]) + Number(plan["Shared Read Blocks"])).toBeLessThan(1000);
    const nodes = (node: Record<string, any>): Record<string, any>[] => [node, ...(node.Plans ?? []).flatMap(nodes)];
    const eventScans = nodes(plan).filter(node => node["Relation Name"] === "heartbeat_run_events");
    expect(eventScans.length).toBeGreaterThan(0);
    expect(eventScans.every(node => Number(node["Actual Loops"]) === 0)).toBe(true);
  });

  it.each([
    { status: "running", finished: false, accepted: true, edited: false, consumed: true },
    { status: "failed", finished: true, accepted: true, edited: false, consumed: true },
    { status: "failed", finished: false, accepted: true, edited: false, consumed: true },
    { status: "failed", finished: true, accepted: false, edited: false, consumed: false },
    { status: "succeeded", finished: true, accepted: true, edited: true, consumed: false },
  ])("preserves first-turn receipt rules ($status, accepted $accepted, edited $edited)", async ({ status, finished, accepted, edited, consumed }) => {
    const f = await seed();
    const row = await comment(f, "An input sealed after the run started");
    const claimedAt = new Date(row.updatedAt.getTime() + 10);
    const nativeSessionId = randomUUID(), providerSessionId = "fixture-provider";
    await db.update(heartbeatRuns).set({ status, nativeSessionId, finishedAt: finished ? new Date(claimedAt.getTime() + 10) : null,
      contextSnapshot: { issueId: f.issueId, firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1",
        runId: f.runId, commentIds: [row.id], claimedAt: claimedAt.toISOString() } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.runId, seq: 1,
      eventType: "session.started", payload: { prpEvent: { payload: { providerSessionId } } } });
    if (accepted) await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId,
      runId: f.runId, seq: 2, eventType: "turn.accepted" });
    if (edited) await db.update(issueComments).set({ body: "A newer edit", updatedAt: new Date(claimedAt.getTime() + 20) })
      .where(eq(issueComments.id, row.id));
    const input = { ...f, commentIds: [row.id] };
    const expected = new Set(consumed ? [row.id] : []);
    expect(await deliveredQueuedCommentIds(db, input)).toEqual(expected);
    expect(await readByEarlierTurnCommentIds(db, input)).toEqual(expected);
    expect(await readByEarlierTurnCommentIds(db, { ...input, currentRunId: f.runId })).toEqual(new Set());
    expect(await readByEarlierTurnCommentIds(db, { ...input, retainedGeneration: { nativeSessionId, providerSessionId } })).toEqual(expected);
    expect(await readByEarlierTurnCommentIds(db, { ...input, retainedGeneration: { nativeSessionId, providerSessionId: "replacement" } })).toEqual(new Set());
    expect(await readByEarlierTurnCommentIds(db, { ...input, retainedGeneration: { nativeSessionId: null, providerSessionId } })).toEqual(new Set());
    expect(await readByEarlierTurnCommentIds(db, { ...input, companyId: randomUUID() })).toEqual(new Set());
    expect(await readByEarlierTurnCommentIds(db, { ...input, agentId: randomUUID() })).toEqual(new Set());
  });

  it("keeps an older accepted receipt after a later failed run, while a post-finish edit remains unread", async () => {
    const f = await seed(), row = await comment(f, "An earlier request");
    const seal = new Date(row.updatedAt.getTime() + 10);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(seal.getTime() + 10), contextSnapshot: {
      issueId: f.issueId, firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId: f.runId,
        commentIds: [row.id], claimedAt: seal.toISOString() } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.runId,
      seq: 1, eventType: "turn.started" });
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
      status: "failed", startedAt: new Date(seal.getTime() + 20), finishedAt: new Date(seal.getTime() + 30), contextSnapshot: { issueId: f.issueId } });
    const input = { ...f, commentIds: [row.id] };
    expect(await readByEarlierTurnCommentIds(db, input)).toEqual(new Set([row.id]));
    await db.update(issueComments).set({ body: "Edited after both runs", updatedAt: new Date(seal.getTime() + 40) })
      .where(eq(issueComments.id, row.id));
    expect(await readByEarlierTurnCommentIds(db, input)).toEqual(new Set());
  });

  it("lists the comments a failed run read, with the read time and the revision it saw", async () => {
    const f = await seed();
    const first = await comment(f, "Also include the FOLLOWUP line.");
    const second = await comment(f, "And keep the ledger sorted.");
    const before = new Date();
    await readHistory(f);
    await finish(f, "failed");
    const reads = await taskHistoryReadsForRun(db, { companyId: f.companyId, runId: f.runId });
    expect(reads.map(read => read.commentId).sort()).toEqual([first.id, second.id].sort());
    for (const read of reads) {
      const seen = read.commentId === first.id ? first : second;
      expect(read.revision.toISOString()).toBe(seen.updatedAt.toISOString());
      expect(read.readAt.getTime()).toBeGreaterThanOrEqual(before.getTime() - 1_000);
    }
    expect(await taskHistoryReadsForRun(db, { companyId: randomUUID(), runId: f.runId })).toEqual([]);
  });

  const citeAsHandled = (f: Awaited<ReturnType<typeof seed>>, commentId: string) => db.insert(heartbeatRunEvents).values({
    companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 100_000, eventType: "run.result.accepted", stream: "system", level: "info",
    payload: { prpEvent: { payload: { result: { schema: "paperclip.run_result.v1", evidence: [],
      completionClaim: { criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [`comment:${commentId}`] }] } } } } } });

  it.each([
    { status: "succeeded" as const, cited: true, owed: false },
    { status: "succeeded" as const, cited: false, owed: true },
    { status: "failed" as const, cited: true, owed: true },
  ])("treats a remote-stop follow-up that a $status run read mid-turn (cited: $cited) as owed: $owed", async ({ status, cited, owed }) => {
    const f = await seed();
    const followUp = await comment(f, "Additional requirement: include the FOLLOWUP line.");
    await readHistory(f);
    if (cited) await citeAsHandled(f, followUp.id);
    await finish(f, status);
    expect(await undeliveredLegacyUserCommentIds(db, f.companyId, f.issueId, f.agentId, [followUp.id]))
      .toEqual(owed ? [followUp.id] : []);
  });
});
