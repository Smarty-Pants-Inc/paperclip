import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql, type SQL } from "drizzle-orm";
import {
  agents,
  companies,
  controllerInstances,
  createDb,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { recoveryService } from "../services/recovery/service.js";
import { meterDatabaseStatements } from "./helpers/database-statement-meter.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The stale-lock sweep runs after each change to a task that holds a lock, and reads the runs the task names. A run
// row is large: its wake context and its result copy the task and the thread. These cases give every run a wide row,
// sweep one task the way the sweep's own settle path does, and check each decision that depends on what was read of
// the row, then the bytes the database sent for the sweeps that leave the run row alone.
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const WIDE = 200_000;
/** Far above what a sweep of one task needs, far below one wide run row. */
const SWEEP_BYTE_CEILING = 40_000;
const DEAD_PID = 2_000_000_000;

type Run = typeof heartbeatRuns.$inferInsert;
type Task = typeof issues.$inferInsert;

describeEmbeddedPostgres("stale-lock sweep over wide run rows", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let reader: ReturnType<typeof createDb>;
  let meter: ReturnType<typeof meterDatabaseStatements>;
  const crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stale-lock-run-columns-");
    db = createDb(temporary.connectionString);
    reader = createDb(temporary.connectionString);
    meter = meterDatabaseStatements(reader, temporary.connectionString);
  }, 120_000);

  afterAll(async () => {
    if (crossProcessWork === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = crossProcessWork;
    meter?.uninstall();
    await reader?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** One task holding one run's execution lock, in a company of its own. */
  async function seed(input: {
    task?: Partial<Task>;
    run?: Partial<Run>;
    context?: (ids: { issueId: string }) => Record<string, unknown>;
  }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip",
      issuePrefix: `S${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "active",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, invocationSource: "manual", status: "running",
      startedAt: new Date(Date.now() - 3_600_000),
      resultJson: { stdout: "r".repeat(WIDE) },
      stdoutExcerpt: "o".repeat(WIDE / 4),
      ...input.run,
      contextSnapshot: { ...(input.context?.({ issueId }) ?? { issueId }), thread: "t".repeat(WIDE) },
    });
    await db.insert(issues).values({ id: issueId, companyId, title: "Locked task", status: "in_progress",
      assigneeAgentId: agentId, executionRunId: runId, ...input.task });
    return { companyId, agentId, issueId, runId };
  }

  async function sweep(ids: { companyId: string; issueId: string; runId: string }) {
    const deadlines: number[] = [];
    const before = meter.read().bytesReceived;
    // The construction the ownership reconciler's lock settlement uses (recovery/issue-lock-settlement.ts).
    const result = await recoveryService(reader, { enqueueWakeup: async () => null }).sweepStaleIssueLocks({
      companyId: ids.companyId, issueId: ids.issueId, onDeferredDeadline: (at) => deadlines.push(at),
    });
    const bytes = meter.read().bytesReceived - before;
    const [task] = await db.select({ lock: issues.executionRunId }).from(issues).where(eq(issues.id, ids.issueId));
    const [run] = await db.select({ status: heartbeatRuns.status, error: heartbeatRuns.error,
      errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, ids.runId));
    return { result, deadlines, bytes, locked: task!.lock === ids.runId, run: run! };
  }

  const otherControllerLease = () => ({
    controllerBootId: randomUUID(), controllerLeaseExpiresAt: new Date(Date.now() + 600_000),
  });

  /** Puts the column's value in place as given, past what a write through the ORM would make of it. */
  async function storeContext(runId: string, stored: SQL) {
    const [row] = await db.update(heartbeatRuns).set({ contextSnapshot: stored }).where(eq(heartbeatRuns.id, runId))
      .returning({ type: sql<string | null>`jsonb_typeof(${heartbeatRuns.contextSnapshot})` });
    return row!.type;
  }

  /** A JSON string that holds an encoded object. The column's decoder parses it, so a whole-row read sees the object. */
  const encoded = (value: object) => sql`to_jsonb(${JSON.stringify(value)}::text)`;

  async function onboardingHandoff(input: { key: "issueId" | "taskId"; wakeReason: string }) {
    const childId = randomUUID();
    const ids = await seed({
      task: { status: "done", originKind: "onboarding_first_task" },
      run: { runtimeMode: "native" },
      context: ({ issueId }) => ({ [input.key]: issueId, wakeReason: input.wakeReason, completedChildIssueId: childId }),
    });
    await db.insert(issues).values({ id: childId, companyId: ids.companyId, title: "Child", status: "done",
      parentId: ids.issueId });
    return { ...ids, childId };
  }

  it("keeps the lock of a run another controller still leases", async () => {
    const lease = otherControllerLease();
    const outcome = await sweep(await seed({ run: lease }));
    expect(outcome.result.cleared).toBe(0);
    expect(outcome.locked).toBe(true);
    expect(outcome.run.status).toBe("running");
    expect(outcome.deadlines).toEqual([lease.controllerLeaseExpiresAt.getTime()]);
  });

  it("ends a running run under a finished task, and keeps the error it already had", async () => {
    const outcome = await sweep(await seed({ task: { status: "done" }, run: { error: "said before", errorCode: "earlier" } }));
    expect(outcome.result.cleared).toBe(1);
    expect(outcome.run).toEqual({ status: "succeeded", error: "said before", errorCode: "earlier" });
  });

  it("gives a young run under a finished task its grace period", async () => {
    const startedAt = new Date();
    const outcome = await sweep(await seed({ task: { status: "cancelled" }, run: { startedAt, runtimeMode: "native" } }));
    expect(outcome.locked).toBe(true);
    expect(outcome.deadlines).toEqual([startedAt.getTime() + 60_000]);
  });

  it("leaves a session goal control run running under a finished task", async () => {
    const outcome = await sweep(await seed({ task: { status: "done" }, run: { runtimeMode: "native" },
      context: ({ issueId }) => ({ issueId, resumeIntent: true, goalControlRequestId: randomUUID() }) }));
    expect(outcome.locked).toBe(true);
    expect(outcome.run.status).toBe("running");
  });

  it.each(["issueId", "taskId"] as const)("leaves an onboarding handoff report running (context %s)", async (key) => {
    const outcome = await sweep(await onboardingHandoff({ key, wakeReason: "issue_children_completed" }));
    expect(outcome.locked).toBe(true);
    expect(outcome.run.status).toBe("running");
  });

  it("ends the same onboarding run when another reason woke it", async () => {
    const outcome = await sweep(await onboardingHandoff({ key: "issueId", wakeReason: "issue_commented" }));
    expect(outcome.run.status).toBe("succeeded");
    expect(outcome.locked).toBe(false);
  });

  it("leaves a native run whose runner ownership is held", async () => {
    const outcome = await sweep(await seed({ task: { status: "done" },
      run: { runtimeMode: "native", errorCode: "native_adopted_runner_authentication_timeout" } }));
    expect(outcome.locked).toBe(true);
    expect(outcome.run.status).toBe("running");
  });

  const deadProcess = () => ({ runtimeMode: "native", processPid: DEAD_PID, processGroupId: DEAD_PID,
    processStartedAt: new Date(Date.now() - 3_600_000), processHostHash: currentProcessSpaceHash() });

  it("interrupts a native run whose recorded process is gone", async () => {
    const outcome = await sweep(await seed({ run: deadProcess() }));
    expect(outcome.run).toEqual({ status: "interrupted",
      error: "run terminalized by recovery backstop: process and sandbox gone while heartbeat_runs.status stayed live",
      errorCode: "orphaned_running_run" });
    expect(outcome.locked).toBe(false);
  });

  it("waits while another controller still prepares a native run", async () => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    try {
      const bootId = randomUUID(), leaseExpiresAt = new Date(Date.now() + 600_000);
      await db.insert(controllerInstances).values({ bootId, processSpace: "elsewhere", pid: 1, leaseExpiresAt });
      const ids = await seed({ run: { ...deadProcess(),
        controllerProcess: { bootId, pid: 1, hostHash: "elsewhere" } } });
      await db.update(heartbeatRuns).set({ nativeIssueId: ids.issueId }).where(eq(heartbeatRuns.id, ids.runId));
      await db.insert(nativeRunFinalizations).values({ runId: ids.runId, companyId: ids.companyId, issueId: ids.issueId,
        phase: "observed" });
      const outcome = await sweep(ids);
      expect(outcome.run.status).toBe("running");
      expect(outcome.locked).toBe(true);
      expect(outcome.deadlines).toEqual([leaseExpiresAt.getTime()]);
    } finally {
      delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    }
  });

  const failedContinuation = ({ issueId }: { issueId: string }) => ({
    issueId, explicitUserContinuation: { previousRunId: randomUUID(), commentId: randomUUID() },
  });

  it("keeps the lock an explicit retry still owns, and clears an ordinary failed run's", async () => {
    const claimed = await sweep(await seed({ run: { status: "failed", finishedAt: new Date() }, context: failedContinuation }));
    expect(claimed.locked).toBe(true);
    const ordinary = await sweep(await seed({ run: { status: "failed", finishedAt: new Date() } }));
    expect(ordinary.locked).toBe(false);
  });

  it("waits for another controller to finish settling its ended run", async () => {
    const lease = otherControllerLease();
    const outcome = await sweep(await seed({ run: { status: "succeeded", finishedAt: new Date(), ...lease } }));
    expect(outcome.locked).toBe(true);
    expect(outcome.deadlines).toEqual([lease.controllerLeaseExpiresAt.getTime()]);
  });

  // A stored value that is not a JSON object must decide as a read of the whole row decides.
  it("leaves a session goal control run whose context is stored as an encoded string", async () => {
    const ids = await seed({ task: { status: "done" }, run: { runtimeMode: "native" } });
    expect(await storeContext(ids.runId,
      encoded({ issueId: ids.issueId, resumeIntent: true, goalControlRequestId: randomUUID() }))).toBe("string");
    const outcome = await sweep(ids);
    expect(outcome.locked).toBe(true);
    expect(outcome.run.status).toBe("running");
  });

  it("leaves an onboarding handoff report whose context is stored as an encoded string", async () => {
    const ids = await onboardingHandoff({ key: "issueId", wakeReason: "issue_children_completed" });
    expect(await storeContext(ids.runId, encoded({ issueId: ids.issueId, wakeReason: "issue_children_completed",
      completedChildIssueId: ids.childId }))).toBe("string");
    const outcome = await sweep(ids);
    expect(outcome.locked).toBe(true);
    expect(outcome.run.status).toBe("running");
  });

  it("keeps an explicit retry's lock when its context is stored as an encoded string", async () => {
    const ids = await seed({ run: { status: "failed", finishedAt: new Date() } });
    expect(await storeContext(ids.runId, encoded(failedContinuation(ids)))).toBe("string");
    expect((await sweep(ids)).locked).toBe(true);
  });

  it.each([
    ["a string that is not JSON", sql`to_jsonb('not json {'::text)`, "string"],
    ["a JSON null", sql`'null'::jsonb`, "null"],
    ["no value", sql`null`, null],
    ["an array", sql`'["issueId"]'::jsonb`, "array"],
  ] as const)("ends a run under a finished task when its context is %s", async (_name, stored, type) => {
    const ids = await seed({ task: { status: "done" }, run: { runtimeMode: "native" } });
    expect(await storeContext(ids.runId, stored)).toBe(type);
    const outcome = await sweep(ids);
    expect(outcome.run.status).toBe("succeeded");
    expect(outcome.locked).toBe(false);
  });

  it("receives less than a run row for a sweep that keeps or clears a lock", async () => {
    const received = {
      liveRun: (await sweep(await seed({ run: otherControllerLease() }))).bytes,
      heldOwnership: (await sweep(await seed({ task: { status: "done" },
        run: { runtimeMode: "native", errorCode: "native_adopted_runner_authentication_timeout" } }))).bytes,
      claimedRetry: (await sweep(await seed({ run: { status: "failed", finishedAt: new Date() },
        context: failedContinuation }))).bytes,
      clearedEndedRun: (await sweep(await seed({ run: { status: "succeeded", finishedAt: new Date() } }))).bytes,
    };
    for (const [name, bytes] of Object.entries(received)) expect(bytes, name).toBeLessThan(SWEEP_BYTE_CEILING);
  });
});
