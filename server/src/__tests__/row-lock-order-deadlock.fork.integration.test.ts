import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, toolCallEvents } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { seedBoundChatAuthorization } from "./helpers/bound-chat-authorization.js";
import { createPostgresWatchdogAdapter } from "../modules/active-run-watchdog/adapters/postgres.js";
import { listAuthorizedChatAttachments } from "../services/native-runtime/chat-attachment-reuse.js";
import { postgresErrorCode } from "../services/transient-lock-contention.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

function errorSqlState(error: unknown): string | undefined {
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth += 1) {
    if ("code" in current && typeof (current as { code?: unknown }).code === "string") {
      return (current as { code: string }).code;
    }
    current = "cause" in current ? (current as { cause?: unknown }).cause : undefined;
  }
  return undefined;
}

function describeError(error: unknown): string {
  return `${errorSqlState(error) ?? postgresErrorCode(error) ?? "no SQLSTATE"}: ${String(error)}`;
}

describeEmbeddedPostgres("row-lock order deadlock (issues before heartbeat_runs)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("row-lock-order-deadlock-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
  }, 90_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  async function seed(evaluationStatus?: string) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({
      id: companyId,
      name: "Row Lock Order Co",
      issuePrefix: `L${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      role: "engineer",
      status: "active",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      invocationSource: "assignment",
      startedAt,
      contextSnapshot: { issueId },
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Source-resolved task",
      status: "done",
      priority: "medium",
      assigneeAgentId: agentId,
      executionRunId: runId,
      executionAgentNameKey: "worker",
      executionLockedAt: startedAt,
    });
    let evaluationIssueId: string | null = null;
    if (evaluationStatus) {
      evaluationIssueId = randomUUID();
      await db.insert(issues).values({
        id: evaluationIssueId,
        companyId,
        title: "Stale run evaluation",
        status: evaluationStatus,
        priority: "medium",
        assigneeAgentId: agentId,
        originKind: "stale_active_run_evaluation",
        originId: runId,
      });
    }
    return { companyId, agentId, issueId, runId, startedAt, evaluationIssueId };
  }

  /** Poll the database lock-wait signal with one deadline; no fixed sleep. */
  async function waitForFoldBlockedBy(foldOutcome: Promise<unknown>, blockerPid: number) {
    let settled = false;
    const tracked = foldOutcome.then(
      (value) => {
        settled = true;
        return value;
      },
      (error) => {
        settled = true;
        throw error;
      },
    );
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      if (settled) throw new Error("the fold transaction finished without waiting on a row lock");
      const [row] = await db.execute<{ waiter_pid: number }>(sql`
        select pid as waiter_pid from pg_stat_activity
        where wait_event_type = 'Lock'
          and query not like '%pg_stat_activity%'
          and pid <> pg_backend_pid()
          and ${blockerPid}::int = any(pg_blocking_pids(pid))
        limit 1`);
      if (row) return;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error(`the fold transaction was never blocked by backend pid ${blockerPid}`);
  }

  /** Poll the database lock-wait signal with one deadline; no fixed sleep. */
  async function waitForLockWaiter(
    outcome: Promise<unknown>,
    queryPattern: RegExp,
    blockerPids: number[],
  ) {
    let settled = false;
    outcome.then(() => { settled = true; }, () => { settled = true; });
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      if (settled) throw new Error("the transaction finished without waiting on the expected row lock");
      const rows = await db.execute<{ pid: number; query: string; blockers: number[] }>(sql`
        select pid, query, pg_blocking_pids(pid) as blockers from pg_stat_activity
        where wait_event_type = 'Lock' and pid <> pg_backend_pid()`);
      for (const row of rows) {
        if (!queryPattern.exec(row.query)) continue;
        const blockers = (row.blockers ?? []).map(Number);
        if (!blockers.some((pid) => blockerPids.includes(pid))) continue;
        return { pid: Number(row.pid), query: row.query, blockers };
      }
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error(`no lock waiter matching ${queryPattern} had blocker in ${blockerPids.join(",")}`);
  }

  async function startIssuesThenRunCompetitor(
    firstRow: { issueId: string },
    secondRow: { runId: string },
    lockedResolve: (pid: number) => void,
    release: Promise<void>,
  ) {
    const competitor = db.transaction(async (tx) => {
      await tx.execute(sql`set local deadlock_timeout = '200ms'`);
      await tx.execute(sql`set local statement_timeout = '12s'`);
      const [pidRow] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      await tx.select({ id: issues.id }).from(issues)
        .where(eq(issues.id, firstRow.issueId)).for("update");
      lockedResolve(Number(pidRow?.pid ?? 0));
      await release;
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, secondRow.runId)).for("update");
    });
    return competitor.then(
      () => ({ ok: true as const }),
      (error: unknown) => ({ ok: false as const, error }),
    );
  }

  it("does not deadlock against an issues-then-heartbeat_runs writer (40P01 on the old run-then-issue fold)", async () => {
    const { companyId, issueId, runId, startedAt } = await seed();
    const adapter = createPostgresWatchdogAdapter(db);
    const run = await adapter.findRunForCompany(companyId, runId);
    const sourceIssue = await adapter.findSourceIssue(companyId, issueId);
    expect(run).not.toBeNull();
    expect(sourceIssue).not.toBeNull();

    let issueLockedResolve!: (pid: number) => void;
    const issueLocked = new Promise<number>((resolve) => {
      issueLockedResolve = resolve;
    });
    let releaseCompetitorResolve!: () => void;
    const releaseCompetitor = new Promise<void>((resolve) => {
      releaseCompetitorResolve = resolve;
    });
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      releaseCompetitorResolve();
    };

    // Issues-first writer: holds the issue row, then wants the run row.
    const competitorOutcome = startIssuesThenRunCompetitor(
      { issueId },
      { runId },
      (pid) => issueLockedResolve(pid),
      releaseCompetitor,
    );

    let foldOutcome: Promise<
      { ok: true; value: Awaited<ReturnType<typeof adapter.foldSourceResolvedRun>> } |
      { ok: false; error: unknown }
    >;
    try {
      // Wait until the competitor holds the issue row before starting the fold,
      // then assert the fold's own backend waits on that exact backend pid.
      const competitorPid = await issueLocked;
      const now = new Date();
      const fold = adapter.foldSourceResolvedRun(companyId, {
        run: run!,
        sourceIssue: sourceIssue!,
        evidence: {
          kind: "activity",
          id: randomUUID(),
          createdAt: startedAt,
          action: "issue.updated",
        },
        existingEvaluation: null,
        silenceStartedAt: startedAt,
        silenceAgeMs: 60_000,
        cleanup: { attempted: false, outcome: "no_process_metadata", adapterType: "process" },
        now,
      });
      foldOutcome = fold.then(
        (value) => ({ ok: true as const, value }),
        (error) => ({ ok: false as const, error }),
      );
      await waitForFoldBlockedBy(foldOutcome, competitorPid);
    } finally {
      release();
    }

    const [competitorResult, foldResult] = await Promise.all([competitorOutcome, foldOutcome!]);
    expect(
      competitorResult.ok,
      `issues-first writer failed: ${competitorResult.ok ? "ok" : describeError(competitorResult.error)}`,
    ).toBe(true);
    expect(
      foldResult.ok,
      `run-then-issue fold failed: ${foldResult.ok ? "ok" : describeError(foldResult.error)}`,
    ).toBe(true);
    if (!foldResult.ok) throw foldResult.error;
    expect(foldResult.value).toMatchObject({ kind: "folded" });

    const [storedRun] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId));
    const [storedIssue] = await db.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(eq(issues.id, issueId));
    expect(storedRun?.status).toBe("succeeded");
    expect(storedIssue?.executionRunId).toBeNull();
  }, 30_000);

  it("locks the evaluation issue before a run so its evaluation updates cannot invert the order", async () => {
    const { companyId, agentId, issueId, runId, startedAt, evaluationIssueId } = await seed("in_progress");
    const adapter = createPostgresWatchdogAdapter(db);
    const run = await adapter.findRunForCompany(companyId, runId);
    const sourceIssue = await adapter.findSourceIssue(companyId, issueId);
    expect(run).not.toBeNull();
    expect(sourceIssue).not.toBeNull();

    let evaluationLockedResolve!: (pid: number) => void;
    const evaluationLocked = new Promise<number>((resolve) => {
      evaluationLockedResolve = resolve;
    });
    let releaseCompetitorResolve!: () => void;
    const releaseCompetitor = new Promise<void>((resolve) => {
      releaseCompetitorResolve = resolve;
    });
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      releaseCompetitorResolve();
    };

    // A writer that holds the evaluation issue row and then wants the run row.
    const competitorOutcome = startIssuesThenRunCompetitor(
      { issueId: evaluationIssueId! },
      { runId },
      (pid) => evaluationLockedResolve(pid),
      releaseCompetitor,
    );

    let foldOutcome: Promise<
      { ok: true; value: Awaited<ReturnType<typeof adapter.foldSourceResolvedRun>> } |
      { ok: false; error: unknown }
    >;
    try {
      const competitorPid = await evaluationLocked;
      const now = new Date();
      const fold = adapter.foldSourceResolvedRun(companyId, {
        run: run!,
        sourceIssue: sourceIssue!,
        evidence: {
          kind: "activity",
          id: randomUUID(),
          createdAt: startedAt,
          action: "issue.updated",
        },
        existingEvaluation: {
          id: evaluationIssueId!,
          identifier: null,
          status: "in_progress",
          assigneeAgentId: agentId,
          companyId,
          originKind: "stale_active_run_evaluation",
          originId: runId,
          hiddenAt: null,
        },
        silenceStartedAt: startedAt,
        silenceAgeMs: 60_000,
        cleanup: { attempted: false, outcome: "no_process_metadata", adapterType: "process" },
        now,
      });
      foldOutcome = fold.then(
        (value) => ({ ok: true as const, value }),
        (error) => ({ ok: false as const, error }),
      );
      await waitForFoldBlockedBy(foldOutcome, competitorPid);
    } finally {
      release();
    }

    const [competitorResult, foldResult] = await Promise.all([competitorOutcome, foldOutcome!]);
    expect(
      competitorResult.ok,
      `evaluation-issue-then-run writer failed: ${competitorResult.ok ? "ok" : describeError(competitorResult.error)}`,
    ).toBe(true);
    expect(
      foldResult.ok,
      `evaluation-update fold failed: ${foldResult.ok ? "ok" : describeError(foldResult.error)}`,
    ).toBe(true);
    if (!foldResult.ok) throw foldResult.error;
    expect(foldResult.value).toMatchObject({ kind: "folded", evaluationIssueId });

    const [storedEvaluation] = await db.select({ status: issues.status }).from(issues)
      .where(eq(issues.id, evaluationIssueId!));
    expect(storedEvaluation?.status).toBe("done");
  }, 30_000);

  it("lists chat attachments without deadlocking against a same-run tool_call_events insert", async () => {
    const chat = await seedBoundChatAuthorization(db);
    const { companyId, agentId, issueId, runId } = chat;
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      invocationSource: "assignment",
      triggerDetail: "system",
      contextSnapshot: chat.context,
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

    // A gate transaction holds the issue row FOR UPDATE so both contenders queue
    // behind it in a fixed order before the deadlock cycle is opened.
    let releaseGate!: () => void;
    const gateReleased = new Promise<void>((resolve) => { releaseGate = resolve; });
    let gateReadyResolve!: (pid: number) => void;
    const gateReady = new Promise<number>((resolve) => { gateReadyResolve = resolve; });
    const gateOutcome = db.transaction(async (tx) => {
      await tx.execute(sql`set local statement_timeout = '20s'`);
      const [pidRow] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      await tx.select({ id: issues.id }).from(issues)
        .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)))
        .for("update");
      gateReadyResolve(Number(pidRow?.pid ?? 0));
      await gateReleased;
    });
    const gatePid = await gateReady;

    let listingOutcome:
      | Promise<{ ok: true; value: Awaited<ReturnType<typeof listAuthorizedChatAttachments>> } | { ok: false; error: unknown }>
      | undefined;
    let insertOutcome: Promise<{ ok: true; value: number } | { ok: false; error: unknown }> | undefined;
    try {
      listingOutcome = listAuthorizedChatAttachments({
        db,
        binding: { companyId, issueId, runId, agentId },
        limit: 20,
      }).then(
        (value) => ({ ok: true as const, value }),
        (error) => ({ ok: false as const, error }),
      );
      // list_chat_attachments locks the issue row first.
      const listingWaiter = await waitForLockWaiter(
        listingOutcome,
        /from\s+"?issues"?[\s\S]*for\s+(?:no\s+key\s+)?update/i,
        [gatePid],
      );
      expect(listingWaiter.blockers).toContain(gatePid);

      let insertPidResolve!: (pid: number) => void;
      const insertPidKnown = new Promise<number>((resolve) => { insertPidResolve = resolve; });
      insertOutcome = db.transaction(async (tx) => {
        await tx.execute(sql`set local statement_timeout = '20s'`);
        const [pidRow] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        const insertPid = Number(pidRow?.pid ?? 0);
        insertPidResolve(insertPid);
        // Same insert shape as tool-gateway writeToolCallEvent: FK checks take
        // heartbeat_runs KEY SHARE then issues KEY SHARE (migration 0149 :366,:369).
        await tx.insert(toolCallEvents).values({
          companyId,
          eventType: "call_started",
          outcome: "pending",
          actorType: "agent",
          actorId: agentId,
          agentId,
          issueId,
          runId,
          toolName: "list_chat_attachments",
        });
        return insertPid;
      }).then(
        (value) => ({ ok: true as const, value }),
        (error) => ({ ok: false as const, error }),
      );
      const insertPid = await insertPidKnown;
      const insertWaiter = await waitForLockWaiter(
        insertOutcome,
        /insert\s+into\s+"?tool_call_events"?/i,
        [gatePid, listingWaiter.pid],
      );
      expect(insertWaiter.pid).toBe(insertPid);
      expect(
        insertWaiter.blockers.some((pid) => pid === gatePid || pid === listingWaiter.pid),
      ).toBe(true);

      // Releasing the gate grants the issue lock to the first waiter (the listing),
      // while the insert keeps heartbeat_runs KEY SHARE and waits on issues KEY SHARE.
      releaseGate();
      await gateOutcome;
    } finally {
      releaseGate();
      await gateOutcome;
      await listingOutcome;
      await insertOutcome;
    }
    const [listingResult, insertResult] = await Promise.all([listingOutcome!, insertOutcome!]);
    expect(
      insertResult.ok,
      `tool_call_events insert failed: ${insertResult.ok ? "ok" : describeError(insertResult.error)}`,
    ).toBe(true);
    expect(
      listingResult.ok,
      `list_chat_attachments failed: ${listingResult.ok ? "ok" : describeError(listingResult.error)}`,
    ).toBe(true);
    if (!listingResult.ok) throw listingResult.error;
    expect(listingResult.value.attachments).toEqual([]);
  }, 30_000);
});
