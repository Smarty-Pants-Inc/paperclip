// Ours (fork-only): a Pi steer keeps its saved wake until Pi has heard it (see
// queued-comment-board-postgres.ts). When the live run ends, the wake sends exactly what Pi
// never heard through ordinary delivery, and nothing it did hear. Real PostgreSQL release.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createWakeQueue } from "../../modules/wake-queue/index.js";
import { filterZombieCoalesceTarget } from "../heartbeat.js";
import { mergeCoalescedContextSnapshot } from "./run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "./queue.js";
import { withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Pi run's kept steer wake when the run ends", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pi-kept-wake-release-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const release = () => createWakeQueue(db, {
    resolveResponsibleUserId: async () => "person",
    getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
    resolveSessionBeforeForWakeup: async () => null,
    wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
      shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  }).releaseIssueExecution;

  /** A Pi run that started, took a person's steer (acknowledged), and whose wake was kept. */
  async function acknowledgedSteer(options: { heard: boolean; runEnds: "succeeded" | "failed" }) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Kept wake", issuePrefix: `K${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi", adapterType: "paperclip_runner", status: "idle" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [steer] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorUserId: "person", authorType: "user",
      body: "Also update the changelog", createdAt: new Date(Date.now() - 20_000), updatedAt: new Date(Date.now() - 20_000) }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issue!.id, runtimeMode: "native",
      scopeKind: "issue", status: "running", startedAt: new Date(Date.now() - 60_000),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id },
      resultJson: { queuedSteeringAcknowledgements: { [steer!.id]: { status: "acknowledged", queueId: randomUUID(), turnId: "turn-1",
        acknowledgedAt: new Date(Date.now() - 15_000).toISOString(), afterEventSeq: 3 } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedAt: new Date(Date.now() - 19_000),
      requestedByActorType: "user", requestedByActorId: "person",
      payload: withQueuedCommentIdsInWakePayload({ issueId: issue!.id,
        _paperclipWakeContext: { issueId: issue!.id, wakeReason: "issue_commented" } }, [steer!.id]) }).returning();
    if (options.heard) {
      const sourceEventId = randomUUID();
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "item.started", stream: "system",
        level: "info", sourceEventId, createdAt: new Date(Date.now() - 10_000),
        payload: { prpEvent: { eventType: "item.started", turnId: "turn-1", itemId: `turn-1:input:${steer!.id}`, sourceEventId,
          payload: { kind: "userMessage", content: [] } } } } as any);
    }
    await db.update(heartbeatRuns).set({ status: options.runEnds, startedAt: new Date(Date.now() - 60_000), finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId));
    await release()({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId))).filter(run => run.id !== runId);
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    return { steerId: steer!.id, runs, wake: saved! };
  }

  it("sends a steer Pi never heard through ordinary delivery, once", async () => {
    const f = await acknowledgedSteer({ heard: false, runEnds: "succeeded" });
    expect(f.runs).toHaveLength(1);
    expect(f.runs[0]!.contextSnapshot).toMatchObject({ wakeCommentIds: [f.steerId] });
  });

  it("sends nothing again for a steer the run heard", async () => {
    const f = await acknowledgedSteer({ heard: true, runEnds: "succeeded" });
    expect(f.runs).toHaveLength(0);
    expect(f.wake.status).toBe("cancelled");
  });

  // Documents the residue: a steer Pi heard in a run that did not end succeeded is not counted
  // delivered, so its wake stays queued for the next run (a duplicate the model can recognise,
  // never a drop). The same holds for a steer Pi never heard: a failed run starts nothing itself.
  it("keeps a steer queued after a run that did not succeed", async () => {
    const f = await acknowledgedSteer({ heard: true, runEnds: "failed" });
    expect(f.runs).toHaveLength(0);
    expect(f.wake.status).toBe("deferred_issue_execution");
  });
});

