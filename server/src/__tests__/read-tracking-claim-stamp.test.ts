import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agentWakeupRequests, agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";

// Ours. A run's first claim by this release stamps that its reads and prompts are counted from its start
// (person_read_tracked_runs), which a shared-account conversation needs for every run of its session; a run that had
// started before (a retry, or recovery across the upgrade) is never stamped. Real Postgres through the real
// claimQueuedRun (the queue's one claim boundary, which every claim path ends in); no run executes. At d8826058 no claim
// stamps anything.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the read-tracking stamp at a run's first claim", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("read-tracking-claim-stamp-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A queued run on a task, as admission leaves it; `startedBefore` when it started once already (a retry). */
  async function queuedRun(startedBefore: boolean) {
    const [company] = await db.insert(companies).values({ name: "Claim stamp", issuePrefix: `CS${Math.random().toString(36).slice(2, 6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Stamp agent", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {} }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Stamp task", status: "todo", assigneeAgentId: agent!.id }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company!.id, agentId: agent!.id, source: "assignment",
      status: "claimed", claimedAt: new Date() }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, status: "queued",
      invocationSource: "assignment", wakeupRequestId: wake!.id, startedAt: startedBefore ? new Date(Date.now() - 60_000) : null,
      responsibleUserId: "stamp-test-user",
      contextSnapshot: { issueId: issue!.id } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, executionAgentNameKey: agent!.name, executionLockedAt: new Date() })
      .where(eq(issues.id, issue!.id));
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockResolvedValue(agent!);
    return { run: run!, queue: createHeartbeatQueue(db, deps) };
  }

  /** The stamp rows for a run, read as the session decision reads them. */
  async function stamps(runId: string) {
    const rows = await db.execute(sql`select tracking_version from person_read_tracked_runs where run_id = ${runId}::uuid`)
      .catch((error: unknown) => { throw new Error(`no stamp table: ${(error as Error).message}`); });
    return (rows as unknown as Array<{ tracking_version: number }>).map(row => row.tracking_version);
  }

  it("RED: the first claim of a run that never started stamps it, before anything runs", async () => {
    const f = await queuedRun(false);
    const claimed = await f.queue.claimQueuedRun(f.run);
    const observed = { status: claimed?.status ?? null, stamps: await stamps(f.run.id) };
    process.stdout.write(`CLAIM_STAMP ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ status: "running", stamps: [1] });
  }, 60_000);

  // What must hold: a run that started before (a retry, or a run recovered across the upgrade) is claimed as before
  // and is never stamped, so a conversation it ran stays with its writer.
  it("a run that had started before is claimed but not stamped", async () => {
    const f = await queuedRun(true);
    const claimed = await f.queue.claimQueuedRun(f.run);
    const observed = { status: claimed?.status ?? null, stamps: await stamps(f.run.id).catch(() => [] as number[]) };
    process.stdout.write(`CLAIM_NO_STAMP ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ status: "running", stamps: [] });
  }, 60_000);
});
