// test-budget:allow-standalone-db: fork-only case; the owning suites are upstream files that fork cases may not extend
// Fork-only. A person presses Stop on a live Pi turn, then pauses the task while that Stop is still ending the turn:
// the Pause only joins the Stop (pause-turn-before-cancel.ts). Pi then hands back the person's steer #2, sent before
// the press and never used. That hand-back is the person's own Stop's: #2 goes back to their input box
// (personStop.returned, which the chat restores to the draft), as after a Stop with no Pause. It is not held for the
// Resume, which restarts nothing the person stopped (issue-tree-control.ts findOwedPauseResume), and never delivered.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { heartbeatService } from "./heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./heartbeat/run-admission.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { resumePauseInterruptedWork } from "./issue-tree-resume.js";
import { stopTaskPauseTurn } from "./pause-turn-before-cancel.js";
import { settleProviderReturnedStopInput } from "./person-stop-before-turn.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("Pi's hand-back after a person's Stop that a task Pause joined", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stop-pause-handback-");
    db = createDb(database.connectionString);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task whose agent runs #1 as a live Pi turn; the person steered #2 into it before any Stop. */
  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), first = randomUUID(), second = randomUUID(), turnId = randomUUID();
    const t0 = new Date(Date.now() - 60_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: t0, updatedAt: t0 });
    await db.insert(companies).values({ id: companyId, name: "Stopped turn", issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "A long command", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(issueComments).values([
      { id: first, companyId, issueId, authorType: "user", authorUserId: userId, body: "#1: run sleep 45; echo ONE.", createdAt: at(0), updatedAt: at(0) },
      { id: second, companyId, issueId, authorType: "user", authorUserId: userId, body: "#2: also reply TWO.", createdAt: at(27_000), updatedAt: at(27_000) },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "automation",
      runtimeMode: "native", runtimeModeResolvedAt: at(200), runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      nativeIssueId: issueId, responsibleUserId: userId, createdAt: at(100), startedAt: at(200),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: first, wakeCommentIds: [first] } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: at(200) }).where(eq(issues.id, issueId));
    const sourceEventId = `runner-instance:${runId}:1`;
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started", sourceInstanceId: "runner-instance",
      sourceEventId, sourceSeq: 1, protocolSchemaVersion: 1, createdAt: at(15_000), payload: { prpEvent: { schema: "paperclip.prp.event.v1",
        schemaVersion: 1, eventType: "turn.started", sourceKind: "runner", sourceEventId, runId, turnId, payload: { status: "inProgress" } } } });
    return { companyId, agentId, issueId, userId, runId, first, second };
  }
  type Seeded = Awaited<ReturnType<typeof seed>>;
  const readRun = async (f: Seeded) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  /** The person's Stop press, as the Stop route records it on a live Pi run before its interrupt. */
  const pressStop = (f: Seeded, pressedAt: Date) => db.update(heartbeatRuns).set({ resultJson: { personStop:
    { requestedAt: pressedAt.toISOString(), userId: f.userId } } }).where(eq(heartbeatRuns.id, f.runId));
  /** The person's task Pause: the production hold, as the board route creates it. */
  const pauseTask = async (f: Seeded) => (await issueTreeControlService(db).createHold(f.companyId, f.issueId, {
    mode: "pause", expectedScope: "leaf", releasePolicy: { strategy: "manual", note: "leaf_pause" },
    actor: { actorType: "user", actorId: f.userId, userId: f.userId } })).hold.id;
  /** The turn ends; Pi's hand-back is settled; the person resumes the task (release, then the route's resume pass). */
  async function endHandBackAndResume(f: Seeded, holdId: string) {
    await settleProviderReturnedStopInput(db, await readRun(f), [f.second]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    const actor = { actorType: "user" as const, actorId: f.userId };
    await issueTreeControlService(db).releaseHold(f.companyId, f.issueId, holdId, { actor: { ...actor, userId: f.userId } });
    expect(await resumePauseInterruptedWork(db, { companyId: f.companyId, issueIds: [f.issueId], actor, suppressedByHoldId: holdId,
      rootIssueId: f.issueId, wakeup: (agentId, opts) => heartbeatService(db).wakeup(agentId, opts) })).toEqual([]);
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    return { run: await readRun(f), carriedSecond: wakes.filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(f.second)
      || JSON.stringify(wake.payload).includes(f.second)) };
  }

  it("returns the stopper's unused steer #2 to their input box, not to the Resume, and never delivers it", async () => {
    const f = await seed();
    await pressStop(f, new Date(Date.now() - 1_000));
    const holdId = await pauseTask(f);
    // The production Pause on a live Pi turn: it marks its turn stop and, finding the person's Stop ending it, joins.
    expect(await stopTaskPauseTurn(db, f.runId, f.userId, holdId)).toBe(true);
    const { run, carriedSecond } = await endHandBackAndResume(f, holdId);
    expect(run.resultJson?.treeHoldTurnStop).toMatchObject({ holdId });
    expect((run.resultJson?.personStop as { returned?: unknown })?.returned, "#2 goes back to the person's draft").toEqual([f.second]);
    expect(run.resultJson?.treeHoldReturned, "#2 is not held for a Resume that restarts nothing").toBeUndefined();
    expect(carriedSecond, "#2 is never delivered").toEqual([]);
  }, 60_000);

  it("still holds the hand-back for the Resume when the Pause itself stopped the turn", async () => {
    const f = await seed();
    const holdId = await pauseTask(f);
    const stoppedAt = new Date();
    // The Pause's turn stop, then its own Stop mark just after it (pause-turn-before-cancel.ts stopTurnAsPersonStop).
    await db.update(heartbeatRuns).set({ resultJson: { treeHoldTurnStop: { holdId, stoppedAt: stoppedAt.toISOString() },
      personStop: { requestedAt: new Date(stoppedAt.getTime() + 1).toISOString(), userId: f.userId } } }).where(eq(heartbeatRuns.id, f.runId));
    const { run, carriedSecond } = await endHandBackAndResume(f, holdId);
    expect((run.resultJson?.personStop as { returned?: unknown })?.returned).toBeUndefined();
    expect(run.resultJson?.treeHoldReturned).toEqual([f.second]);
    expect(carriedSecond.map(wake => wake.reason), "the Resume's one restart carries #2").toEqual(["issue_tree_resumed"]);
  }, 60_000);
});
