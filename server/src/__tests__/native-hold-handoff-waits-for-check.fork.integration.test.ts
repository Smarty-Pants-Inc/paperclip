import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { executionControlSchedule } from "../services/execution-control-work.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "../services/native-runtime/native-terminal-hold.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/continuation-ledger.js";

// A stopped run's task has used its automatic continuations of this hour. The system checks it again when the oldest
// one leaves the hour, and then continues it by itself. The 30-minute bound must not ask a person before that check.
// Real PostgreSQL, the real stop and the production pass.
const support = await getEmbeddedPostgresTestSupport();
const MINUTE = 60_000;
const GRACE_MINUTES = 2;

describe.skipIf(!support.supported)("the time bound of a system hold that is waiting for its own check", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("hold-handoff-check-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await database?.cleanup(); });

  /** A stopped run whose task continued six times in the last hour; the oldest of them leaves the hour in `minutes`. */
  async function stopped(minutes: number | null) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: `H${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "running",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the summary", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", triggerDetail: "system",
      status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex", startedAt: new Date(),
      contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", failureCode: "provider_failed" });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await heartbeatService(db).cancelRun(runId, "The server process ended", { errorCode: "process_lost", suppressImmediateRecovery: true });
    const read = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0]!;
    expect(await read()).toMatchObject({ status: "active", ownerType: "system" });
    const check = async () => (await read()).evidence.freshContinuationCheck as { kind: string; checkedAt: number; nextCheckAt: number };
    /** Automatic continuations that leave the hour `leaves` minutes after the hold was made. */
    const attempts = async (count: number, leaves: number) => {
      const made = (await read()).createdAt.getTime();
      await db.insert(activityLog).values(Array.from({ length: count }, () => ({ companyId, actorType: "system" as const,
        actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: issueId,
        details: { outcome: "queued" }, createdAt: new Date(made + (leaves - 60) * MINUTE) })));
    };
    /** The pass reads the real clock too, so time goes on by moving everything recorded into the past. */
    let minute = 0;
    const goTo = async (target: number) => {
      const by = (target - minute) * MINUTE, earlier = sql.raw(`interval '${by} milliseconds'`);
      minute = target;
      await db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - ${earlier}` }).where(eq(activityLog.entityId, issueId));
      await db.update(heartbeatRuns).set({ createdAt: sql`${heartbeatRuns.createdAt} - ${earlier}`, startedAt: sql`${heartbeatRuns.startedAt} - ${earlier}`,
        finishedAt: sql`${heartbeatRuns.finishedAt} - ${earlier}` }).where(eq(heartbeatRuns.id, runId));
      const { evidence } = await read(), recorded = await check();
      await db.update(issueRecoveryActions).set({ createdAt: sql`${issueRecoveryActions.createdAt} - ${earlier}`,
        ...(recorded ? { evidence: { ...evidence, freshContinuationCheck: { ...recorded, checkedAt: recorded.checkedAt - by,
          nextCheckAt: recorded.nextCheckAt - by } } } : {}) }).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    };
    const pass = async (target: number) => { await goTo(target); await settleUnrecoverableExecutions(db); };
    if (minutes !== null) {
      await attempts(1, minutes);
      await attempts(5, 59);
      await settleUnrecoverableExecutions(db);
      expect(await check()).toMatchObject({ kind: "backoff", nextCheckAt: (await read()).createdAt.getTime() + minutes * MINUTE });
    }
    const handOffs = async () => (await db.select({ details: activityLog.details }).from(activityLog).where(and(
      eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.execution_recovery_handed_off")))).map(row => row.details?.reason);
    return { issueId, runId, read, check, goTo, pass, attempts, handOffs };
  }

  it.each([40, 52])("does not ask a person at 30 minutes when the system's own check is due at %i, and that check continues the task", async minutes => {
    const f = await stopped(minutes);
    await f.pass(30);
    expect.soft(await f.handOffs(), "at the 30-minute bound").toEqual([]);
    await f.pass(minutes - 1);
    expect.soft((await f.read()).ownerType, "a minute before the check").toBe("system");
    await f.pass(minutes);
    expect(await f.handOffs(), "after the check").toEqual([]);
    expect(await f.read()).toMatchObject({ status: "resolved", outcome: "restored", ownerType: "system",
      evidence: { freshContinuation: { sourceRunId: f.runId } } });
  }, 60_000);

  it("schedules the next pass for the check, not at once, while the hand-off waits", async () => {
    const f = await stopped(40);
    await f.goTo(31);
    expect(await executionControlSchedule(db).disposition()).toBe((await f.check()).nextCheckAt);
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
  }, 60_000);

  it("asks a person once when the check never came, shortly after it was due", async () => {
    const f = await stopped(40);
    await f.pass(30);
    // Nothing ran for a while, and the hour is full again: the next pass finds the check overdue by more than the grace.
    await f.attempts(1, 75);
    await f.pass(40 + GRACE_MINUTES);
    await f.pass(41 + GRACE_MINUTES);
    expect(await f.handOffs()).toEqual(["recovery_time_bound"]);
    expect((await f.read()).ownerType).toBe("board");
  }, 60_000);

  it("asks a person once when the check only put the task off again", async () => {
    const f = await stopped(40);
    await f.pass(30);
    // Another path continued the task meanwhile, so the hour is full again at the check.
    await f.attempts(1, 75);
    const due = (await f.check()).nextCheckAt;
    await f.pass(40);
    const again = await f.check();
    expect(again.kind).toBe("backoff");
    expect(again.nextCheckAt, "put off again").toBeGreaterThan(due);
    await f.pass(41);
    await f.pass(42);
    expect(await f.handOffs()).toEqual(["recovery_time_bound"]);
  }, 60_000);

  it("control: with no check pending the hand-off at 30 minutes stays", async () => {
    const f = await stopped(null);
    await settleUnrecoverableExecutions(db, new Date((await f.read()).createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS));
    expect(await f.handOffs()).toEqual(["recovery_time_bound"]);
    expect(await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.retryOfRunId} = ${f.runId}`)).toEqual([]);
  }, 60_000);
});
