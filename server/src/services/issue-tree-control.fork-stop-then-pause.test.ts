// Fork-only. Resume restarts work the task Pause itself stopped, never a person's Stop it only joined; one press-time rule (pauseOwnsStopSql) decides.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, issueTreeHoldMembers, issueTreeHolds } from "@paperclipai/db";
import { heartbeatService } from "./heartbeat.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";

// A person pressed Stop on the agent's run, then paused the task while that Stop was still settling, then resumed.
// The Pause only joined the Stop, so Resume must not restart the work the person stopped. The person's Stop keeps
// its first press time on the run (`personStop.requestedAt`); a Pause that ends a live turn itself writes its own
// mark just after its turn stop. A person's cancel and the Pause's cancel both write an "operator" cancellation,
// overwritten by the later one, so only the person's press time tells them apart.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("Resume after a Stop that a task Pause joined", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stop-then-pause-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** One task (or chat) whose run a pause, created at `pauseMs` and released since, named as active. A person
   * pressed Stop at `stopMs` (no press when absent). The run either ended through its result after the Pause's
   * turn stop at `pauseMs`, or was cancelled. Times are ms after the run was created. */
  async function seed(input: { cancelled: boolean; stopMs?: number; pauseMs: number; chat?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), userId = "local-board";
    const runCreatedAt = new Date(Date.now() - 600_000);
    const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: input.chat ? "Chat" : "Task", status: "in_progress",
      assigneeAgentId: agentId, ...(input.chat ? { conversationAgentId: agentId, conversationUserId: userId,
        conversationState: "active" } : {}) }).returning();
    const [hold] = await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issue!.id, mode: "pause",
      status: "released", createdByActorType: "user", createdByUserId: userId, createdAt: at(input.pauseMs - 10),
      releasedAt: at(input.pauseMs + 60_000), releasedByActorType: "user", releasedByUserId: userId }).returning();
    const personStop = input.stopMs === undefined ? {} : { personStop: { requestedAt: at(input.stopMs).toISOString(), userId } };
    // The later cancel's record is the one kept, so it carries the Pause's time.
    const resultJson = input.cancelled
      ? { ...personStop, cancelledByUserId: userId, cancellation: { source: "operator", expected: true,
          initiator: { type: "user", id: userId }, reason: "Cancelled by a user's subtree pause",
          recordedAt: at(input.pauseMs).toISOString() } }
      : { ...personStop, treeHoldTurnStop: { holdId: hold!.id, stoppedAt: at(input.pauseMs).toISOString() } };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: issue!.id, status: input.cancelled
      ? "cancelled" : "succeeded", invocationSource: "on_demand", contextSnapshot: { issueId: issue!.id }, resultJson,
      createdAt: runCreatedAt, startedAt: runCreatedAt, finishedAt: at(input.pauseMs + 5_000) });
    await db.insert(issueTreeHoldMembers).values({ companyId, holdId: hold!.id, issueId: issue!.id, depth: 0,
      issueTitle: "Task", issueStatus: "in_progress", assigneeAgentId: agentId, activeRunId: runId,
      activeRunStatus: "running", createdAt: at(input.pauseMs - 10) });
    return { companyId, issueId: issue!.id, runId, holdId: hold!.id };
  }
  const owed = async (name: string, f: Awaited<ReturnType<typeof seed>>) => {
    const found = await issueTreeControlService(db).findOwedPauseResume(f.companyId, f.issueId);
    process.stdout.write(`STOP_THEN_PAUSE ${name} ${JSON.stringify(found && { turnStopped: found.turnStopped })}\n`);
    return found;
  };

  it.each([false, true])("does not restart a live turn the person stopped before the Pause took its turn stop (chat %s)",
    async chat => {
      const f = await seed({ cancelled: false, stopMs: 30_000, pauseMs: 32_000, chat });
      expect(await owed(`turn chat=${chat}`, f)).toBeNull();
    }, 60_000);

  // The cancel driven as the Pause route drives it: a person's Stop is still ending the run when the task is paused,
  // the Pause's own cancel lands on that run (it replaces the run's cancellation record with the Pause's), and the
  // pause is released. Only the person's first press, which the Stop keeps, shows who stopped the work.
  it.each([true, false])("drives Stop, Pause's cancel and Resume through the real hold and cancel (person's Stop first: %s)",
    async stoppedFirst => {
      const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), userId = "local-board";
      const actor = { actorType: "user" as const, actorId: userId, userId };
      await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: companyId.slice(0, 8) });
      await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "running", adapterType: "process" });
      const [issue] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress",
        assigneeAgentId: agentId }).returning();
      const startedAt = new Date(Date.now() - 60_000);
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: issue!.id, status: "running",
        invocationSource: "on_demand", contextSnapshot: { issueId: issue!.id }, createdAt: startedAt, startedAt,
        resultJson: stoppedFirst ? { personStop: { requestedAt: new Date(Date.now() - 2_000).toISOString(), userId } } : {} });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
      const svc = issueTreeControlService(db);
      const { hold } = await svc.createHold(companyId, issue!.id, { mode: "pause", actor });
      expect(hold.members?.find(member => member.issueId === issue!.id)?.activeRunId).toBe(runId);
      await heartbeatService(db).cancelRun(runId, "Cancelled by a user's subtree pause",
        { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
      const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      process.stdout.write(`STOP_THEN_PAUSE driven first=${stoppedFirst} ${JSON.stringify({ status: ended!.status,
        personStop: ended!.resultJson?.personStop ?? null, cancellationAt: (ended!.resultJson?.cancellation as
          { recordedAt?: string } | undefined)?.recordedAt ?? null, holdCreatedAt: hold.createdAt })}\n`);
      await svc.releaseHold(companyId, issue!.id, hold.id, { actor });
      const found = await svc.findOwedPauseResume(companyId, issue!.id);
      if (stoppedFirst) expect(found).toBeNull();
      else expect(found).toMatchObject({ interruptedRunId: runId, holdId: hold.id, turnStopped: false });
    }, 60_000);

  it.each([false, true])("does not restart a run the person's Stop was ending before the Pause cancelled it (chat %s)",
    async chat => {
      const f = await seed({ cancelled: true, stopMs: 30_000, pauseMs: 32_000, chat });
      expect(await owed(`cancelled chat=${chat}`, f)).toBeNull();
    }, 60_000);

  // What must still work: a Pause that took the stop itself is owed its one restart. Its own Stop mark is written
  // just after its turn stop; a run it cancelled carries no person's press, or a press after the Pause.
  it("still restarts a live turn the Pause itself stopped", async () => {
    const f = await seed({ cancelled: false, stopMs: 32_001, pauseMs: 32_000 });
    expect(await owed("turn pause-owned", f)).toMatchObject({ interruptedRunId: f.runId, holdId: f.holdId, turnStopped: true });
  }, 60_000);

  it("still restarts a run the Pause cancelled with no person's Stop", async () => {
    const f = await seed({ cancelled: true, pauseMs: 32_000 });
    expect(await owed("cancelled pause-owned", f)).toMatchObject({ interruptedRunId: f.runId, holdId: f.holdId, turnStopped: false });
  }, 60_000);

  it("still restarts a run the Pause cancelled before a person's Stop reached it", async () => {
    const f = await seed({ cancelled: true, stopMs: 40_000, pauseMs: 32_000 });
    expect(await owed("cancelled stop-after", f)).toMatchObject({ interruptedRunId: f.runId, turnStopped: false });
  }, 60_000);
});
