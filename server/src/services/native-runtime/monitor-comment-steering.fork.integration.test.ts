import { randomUUID } from "node:crypto";
import { and, desc, eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { heartbeatService } from "../heartbeat.js";
import { cancelNativeSession, executePaperclipNativeSession, getNativeSessionSteeringState } from "./native-session-executor.js";

// A live task run (a monitor check, or a person-started run for the control) is held open at the provider-session boundary.
// The database, admission, wake queue, post-commit steering and native executor are the real code; the provider session is
// recorded here (the Pi driver is its own package).
describeEmbeddedPostgres("a person's plain comment arriving during a live native task run", () => {
  const environment = nativeRestartFixture();
  const piAgentId = randomUUID();
  beforeAll(async () => {
    const db = createDb(environment.current.temporary.connectionString);
    await db.insert(agents).values({
      id: piAgentId, companyId: environment.current.companyId, name: "Pi task agent",
      role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/agent-default" }, runtimeConfig: {}, permissions: {},
    });
  });

  async function startLiveTurn(label: string, wakeReason: string, source: string) {
    const fixture = await environment.seedRun(label, undefined, { agentId: piAgentId });
    const { db, issueId, runId, native } = fixture;
    const { companyId } = environment.current;
    await db.update(issues).set({ executionRunId: runId, assigneeAgentId: piAgentId, status: "in_progress" })
      .where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({
      contextSnapshot: { issueId, taskId: issueId, wakeReason, source },
    }).where(eq(heartbeatRuns.id, runId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "paperclip/agent-default" },
      task: { identifier: issueId, title: "Pi task", description: null, prompt: "Check the task.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: {
        normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      },
      completionContract: {
        id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) },
      } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const identity = { companyId, issueId, runId, agentId: piAgentId, sessionId: native.normalizedSessionId };
    const steered: string[] = [];
    const calls: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const session = {
      identity: () => identity,
      capabilities: async () => ({ steering: true, goals: false, threadLineage: false } as never),
      events: () => ({ [Symbol.asyncIterator]: () => ({ next: async () => { await gate; return { done: true as const, value: undefined }; } }) }) as never,
      startTurn: async () => { calls.push("startTurn"); return { turnId: "turn-1" }; },
      steer: async (input: { message: { text: string } }) => { steered.push(input.message.text); },
      interrupt: async () => { calls.push("interrupt"); },
      snapshot: async () => ({ identity, sessionId: identity.sessionId, backendKind: "mock" as const, activeTurnId: "turn-1" }),
      result: async () => { await gate; return null; },
      cancel: () => ({ settled: Promise.resolve() }),
      close: async () => { release(); },
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "runner", name: "pi-fixture", version: "1", capabilities: { steering: true, goals: false, threadLineage: false } as never }),
      openSession: async () => session as never,
    };
    let outcome: unknown;
    const running = executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend })
      .then((value: unknown) => { outcome = value; return value; }, (error: unknown) => { outcome = error; return error; });
    await expect.poll(() => calls.includes("startTurn") || outcome !== undefined, { timeout: 30_000 }).toBe(true);
    if (!calls.includes("startTurn")) throw outcome;
    await expect.poll(async () => getNativeSessionSteeringState(runId), { timeout: 30_000 })
      .toMatchObject({ disposition: "available", activeTurnId: "turn-1" });
    // The provider's turn-start event, as the executor's event pump records it.
    await db.insert(heartbeatRunEvents).values({
      companyId, runId, agentId: piAgentId, seq: 1_000, eventType: "turn.started",
      payload: { prpEvent: { turnId: "turn-1" } },
    } as never);
    return { db, runId, issueId, steered, calls, running, release: () => release() };
  }

  const finish = async (f: Awaited<ReturnType<typeof startLiveTurn>>) => {
    await cancelNativeSession(f.runId, "test over").catch(() => undefined);
    f.release();
    await f.running;
  };

  async function savePersonCommentAndWake(f: Awaited<ReturnType<typeof startLiveTurn>>, userId: string) {
    const { companyId } = environment.current;
    const commentId = randomUUID();
    await f.db.insert(issueComments).values({
      id: commentId, companyId, issueId: f.issueId, authorType: "user", authorUserId: userId,
      body: "Please also check the second case.", createdAt: new Date(), updatedAt: new Date(),
    });
    await heartbeatService(f.db).wakeup(piAgentId, {
      source: "automation",
      triggerDetail: "system",
      reason: "issue_commented",
      payload: { issueId: f.issueId, commentId, mutation: "comment" },
      requestedByActorType: "user",
      requestedByActorId: userId,
      contextSnapshot: {
        issueId: f.issueId, taskId: f.issueId, commentId, wakeCommentId: commentId,
        wakeCommentIds: [commentId], source: "issue.comment", wakeReason: "issue_commented",
      },
    });
    return commentId;
  }

  const steeringProof = async (f: Awaited<ReturnType<typeof startLiveTurn>>, commentId: string) => {
    await expect.poll(() => f.steered.length, { timeout: 15_000 }).toBeGreaterThan(0);
    const [wake] = await f.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, environment.current.companyId),
      eq(agentWakeupRequests.agentId, piAgentId),
      eq(agentWakeupRequests.status, "cancelled"),
    )).orderBy(desc(agentWakeupRequests.updatedAt)).limit(1);
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const acknowledgement = (run?.resultJson as any)?.queuedSteeringAcknowledgements?.[commentId];
    return {
      steered: f.steered.map(text => text.includes("Please also check the second case.")),
      wakeCancelled: Boolean(wake && (wake.payload as any)?._paperclipWakeContext?.wakeCommentIds?.includes(commentId)),
      acknowledgement: acknowledgement ? { status: acknowledgement.status, turnId: acknowledgement.turnId } : null,
    };
  };

  it("monitor-check run: the live run reads the comment as a steer and no run waits behind it", async () => {
    const f = await startLiveTurn("monitor-live", "issue_monitor_due", "issue.monitor");
    try {
      const commentId = await savePersonCommentAndWake(f, "person-monitor-live");
      const proof = await steeringProof(f, commentId);
      process.stdout.write(`MONITOR_COMMENT ${JSON.stringify(proof)}\n`);
      expect(proof).toEqual({
        steered: [true],
        wakeCancelled: true,
        acknowledgement: { status: "acknowledged", turnId: "turn-1" },
      });
      const queuedRuns = await f.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, environment.current.companyId),
        eq(heartbeatRuns.nativeIssueId, f.issueId),
        eq(heartbeatRuns.status, "queued"),
      ));
      expect(queuedRuns).toEqual([]);
    } finally { await finish(f); }
  }, 60_000);

  it("control: person-started run reads the comment as a steer, as today", async () => {
    const f = await startLiveTurn("person-live", "issue_commented", "issue.comment");
    try {
      const commentId = await savePersonCommentAndWake(f, "person-person-live");
      const proof = await steeringProof(f, commentId);
      process.stdout.write(`PERSON_RUN_COMMENT ${JSON.stringify(proof)}\n`);
      expect(proof).toEqual({
        steered: [true],
        wakeCancelled: true,
        acknowledgement: { status: "acknowledged", turnId: "turn-1" },
      });
    } finally { await finish(f); }
  }, 60_000);

  it("control: a monitor wake during a live person run is held off the active issue run", async () => {
    const f = await startLiveTurn("person-live-monitor", "issue_commented", "issue.comment");
    try {
      const { companyId } = environment.current;
      const nextCheckAt = new Date();
      const requestedAt = new Date();
      await f.db.update(issues).set({
        monitorNextCheckAt: nextCheckAt,
        monitorWakeRequestedAt: requestedAt,
        executionPolicy: { monitor: { nextCheckAt: nextCheckAt.toISOString(), serviceName: "test" } },
      }).where(eq(issues.id, f.issueId));
      const result = await heartbeatService(f.db).wakeup(piAgentId, {
        source: "automation",
        triggerDetail: "system",
        reason: "issue_monitor_due",
        idempotencyKey: `issue-monitor:${f.issueId}:${nextCheckAt.toISOString()}`,
        issueStateGuard: {
          statuses: ["in_progress"],
          assigneeAgentId: piAgentId,
          monitorNextCheckAt: nextCheckAt.toISOString(),
          monitorWakeRequestedAt: requestedAt.toISOString(),
        },
        payload: {
          issueId: f.issueId, nextCheckAt: nextCheckAt.toISOString(), monitorAttemptCount: 1,
          serviceName: "test", source: "scheduled",
        },
        requestedByActorType: "system",
        requestedByActorId: "heartbeat_scheduler",
        contextSnapshot: {
          issueId: f.issueId, source: "issue.monitor", wakeReason: "issue_monitor_due",
          nextCheckAt: nextCheckAt.toISOString(), monitorAttemptCount: 1, serviceName: "test",
        },
      });
      const newRuns = await f.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, f.issueId),
      ));
      const monitorWakes = await f.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, piAgentId),
        eq(agentWakeupRequests.reason, "issue_monitor_due"),
      ));
      const observed = { result: result === null ? null : "run", runs: newRuns.length, monitorWakes: monitorWakes.length };
      process.stdout.write(`MONITOR_WAKE_DURING_PERSON ${JSON.stringify(observed)}\n`);
      expect(observed).toEqual({ result: null, runs: 1, monitorWakes: 0 });
    } finally { await finish(f); }
  }, 60_000);
});
