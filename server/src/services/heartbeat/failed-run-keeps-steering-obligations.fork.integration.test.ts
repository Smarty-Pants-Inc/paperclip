import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerSteeredWakeReleaseWork } from "../steered-wake-release-work.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState } from "./run-state.js";

vi.mock("../live-events.js", () => ({ publishLiveEvent: vi.fn() }));

// A run that ends in any non-success status through the run lifecycle's own terminal write (a provider process killed under it, a timeout, a stop) keeps what it owes the person's
// steered messages: its acknowledgements. Without them the run's end finds nothing to release and the message is left with no reply and no wake. The writes here are the real ones.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a run's terminal write keeps its steered-message acknowledgements", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("failed-run-steering-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  function lifecycle() {
    const state = createHeartbeatRunState(db);
    const deps = {
      ...state, ...createHeartbeatRunPreparation(db),
      issuesSvc: { addComment: vi.fn(), listReviewAttention: vi.fn() }, recovery: { escalateStrandedAssignedIssue: vi.fn() }, companySkills: { completeTestRunForIssue: vi.fn() },
      budgets: { getInvocationBlock: vi.fn(async () => null) }, treeControlSvc: { getActivePauseHoldGate: vi.fn(async () => null) }, enqueueWakeup: vi.fn(),
      getCurrentUserRedactionOptions: vi.fn<HeartbeatLifecycleDependencies["getCurrentUserRedactionOptions"]>(async () => ({ enabled: false })),
      getAgentInvokability: vi.fn<HeartbeatLifecycleDependencies["getAgentInvokability"]>(async () => ({ invokable: true })),
      emitTerminalAgentTaskRun: vi.fn(), budgetHooks: {},
    } satisfies HeartbeatLifecycleDependencies;
    return createHeartbeatLifecycle(db, deps);
  }

  async function runningRunWithAcknowledgedMessage() {
    const [company] = await db.insert(companies).values({ name: "Steer", issuePrefix: `ST${randomUUID().slice(0, 6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Chat agent", adapterType: "paperclip_runner" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Chat", status: "in_progress", assigneeAgentId: agent!.id, conversationAgentId: agent!.id,
      conversationUserId: "local-board", conversationState: "active" }).returning();
    const ackAt = new Date(Date.now() - 30_000);
    const [message] = await db.insert(issueComments).values({ companyId: company!.id, issueId: issue!.id, authorType: "user", authorUserId: "local-board", body: "KIWI",
      createdAt: new Date(Date.now() - 60_000), updatedAt: new Date(Date.now() - 60_000) }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company!.id, agentId: agent!.id, source: "on_demand", reason: "issue_commented", status: "cancelled",
      idempotencyKey: `conversation-comment:${message!.id}`, payload: { issueId: issue!.id, commentId: message!.id, _paperclipWakeContext: { wakeCommentIds: [message!.id] } } }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
      startedAt: new Date(Date.now() - 120_000), contextSnapshot: { issueId: issue!.id },
      resultJson: { queuedSteeringAcknowledgements: { [message!.id]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1", acknowledgedAt: ackAt.toISOString(), afterEventSeq: 5 } } } }).returning();
    return { run: run!, messageId: message!.id, companyId: company!.id, wakeId: wake!.id };
  }

  it.each(["failed", "timed_out", "cancelled", "interrupted"] as const)("a run that ends %s through the lifecycle's write still holds the acknowledgement, so the end releases the message", async status => {
    const f = await runningRunWithAcknowledgedMessage();
    // The failure path writes its own result fields (what a killed provider process leaves), not the run's whole row.
    await lifecycle().setRunStatusIfRunning(f.run.id, status, { error: "provider process killed", errorCode: "adapter_failed", finishedAt: new Date(),
      resultJson: { failureCause: "provider_process_killed" } });
    const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect(ended!.status).toBe(status);
    expect(ended!.resultJson).toHaveProperty(["queuedSteeringAcknowledgements", f.messageId, "status"], "acknowledged");
    expect(await releaseUncoveredSteeredWakes(db, { companyId: f.companyId, runId: f.run.id })).toEqual([f.messageId]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  // The live status writer commits a native run's end before run completion's release. If the process stops in between, only the
  // steered-wake release work can give the message its wake back: the status write itself tells the work, so it need not wait for
  // the next server start to find the run.
  it("the lifecycle's terminal write of a native run tells the registered steered-wake release work, which gives the message its wake back", async () => {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => { errors.push(error); } });
    const registered = registerSteeredWakeReleaseWork(db, coordinator, () => true);
    try {
      await registered.ready;
      const f = await runningRunWithAcknowledgedMessage();
      await lifecycle().setRunStatusIfRunning(f.run.id, "failed", { error: "provider process killed", errorCode: "adapter_failed", finishedAt: new Date() });
      const restored = async () => (await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, f.wakeId)))[0]?.status === "deferred_issue_execution";
      const deadline = Date.now() + 12_000;
      while (Date.now() < deadline && !(await restored())) await new Promise(resolve => setTimeout(resolve, 200));
      expect(await restored(), "the message's wake is back without a restart").toBe(true);
    } finally { await registered.stop?.(); await coordinator.stop(); }
    expect(errors).toEqual([]);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
