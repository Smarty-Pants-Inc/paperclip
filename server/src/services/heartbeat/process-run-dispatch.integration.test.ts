import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, controllerInstances, createDb, heartbeatRuns,
  completionContracts, environmentLeases, environments, issues, nativeRunFinalizations, userCompanyPreferences, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createRunDispatch } from "../../modules/run-dispatch/index.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { PaperclipControlPlanePort } from "../native-runtime/paperclip-control-plane-port.js";

// Both controllers use the real queue and dispatch lease on the same PostgreSQL. Give the non-owner the first
// dispatch pass, as happens when its notification arrives first. No provider process or external service is used.
describe("warm follow-up placement", () => {
  type Claim = { bootId: string; pid: number; hostHash: string; processStartedAt: string; sourceRunId: string | null;
    claimed: string | null; status: string; waitingOn: string | null; nextAt: number | null };
  let db: Db, database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let owner: Awaited<ReturnType<typeof controller>>, peer: typeof owner;
  const children: ChildProcess[] = [];
  async function controller() {
    const child = fork(fileURLToPath(new URL("../../__tests__/helpers/warm-follow-up-claimer.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller",
        PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1", HEARTBEAT_SCHEDULER_ENABLED: "true" },
    });
    children.push(child);
    function request(message: object | string) {
      return new Promise<Claim>((resolve, reject) => {
        const exit = () => reject(new Error("controller exited before its response"));
        child.once("exit", exit);
        child.once("message", (reply: Claim & { error?: string }) => {
          child.off("exit", exit);
          if (reply.error) reject(new Error(reply.error)); else resolve(reply);
        });
        child.send(message);
      });
    }
    const { bootId, pid, hostHash, processStartedAt } = await request(database.connectionString);
    return { bootId, pid, hostHash, processStartedAt, request };
  }
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-claim-");
    db = createDb(database.connectionString);
    [owner, peer] = await Promise.all([controller(), controller()]);
    expect(owner.bootId).not.toBe(peer.bootId);
  }, 120_000);
  afterAll(async () => {
    await Promise.all(children.map(async child => {
      if (!child.connected) return;
      const done = once(child, "disconnect");
      child.send({ stop: true });
      await done;
    }));
    await database?.cleanup();
  }, 30_000);

  async function followUp(mode: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), runId = randomUUID();
    const user = randomUUID(), prior = randomUUID(), now = Date.now();
    await db.insert(authUsers).values({ id: user, name: "Member", email: `${user}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: companyId.slice(0, 8), defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    if (mode === "primary") await db.insert(userCompanyPreferences).values({ companyId, userId: user, primaryAgentId: agentId, primaryAgentInitialized: true });
    await db.insert(issues).values({ companyId, id: issueId, title: "Continue", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: user, ...(mode === "chat" ? { conversationAgentId: agentId, conversationUserId: user, conversationState: "active" } : {}) });
    const run = { companyId, agentId, issueId, responsibleUserId: user, invocationSource: "on_demand", triggerDetail: "manual" };
    const nativeExecutionInput = { session: { lifecyclePolicy: { mode: mode === "cold" ? "per_turn" : "warm",
      idleTimeoutMs: mode === "idle" ? 10_000 : 900_000 } } };
    await db.insert(heartbeatRuns).values({ ...run, id: prior, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, createdAt: new Date(now - 60_000), finishedAt: new Date(now - (mode === "full-cleanup" ? 1_000 : 30_000)),
      runnerProfileJson: { nativeExecutionInput, sessionCheckpoint: { providerSessionId: sessionId } } });
    await db.insert(nativeRunFinalizations).values({ runId: prior, companyId, issueId, phase: "committed", controllerBootId: owner.bootId,
      controllerPid: owner.pid, controllerHostHash: owner.hostHash, controllerProcessStartedAt: new Date(owner.processStartedAt),
      ...(mode === "closed" ? { failureDetail: { warmSessionClosed: { controllerBootId: owner.bootId } } } : {}) });
    if (mode !== "missing") await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: mode === "replaced" ? randomUUID() : sessionId }, lastRunId: prior });
    if (mode === "full-cleanup") {
      // Success freed the owner's slot but the executor is still releasing its environment. Enqueue has
      // cleared the terminal issue owner, so another process cannot see the local settling guard.
      const [environment] = await db.insert(environments).values({ name: `Warm ${prior}`, driver: "sandbox" }).returning();
      await db.insert(environmentLeases).values({ companyId, environmentId: environment!.id, issueId, heartbeatRunId: prior,
        status: "active", leasePolicy: "reuse_by_environment", providerLeaseId: randomUUID() });
    }
    const full = ["full", "full-cleanup", "primary", "chat"].includes(mode);
    const busy = randomUUID();
    if (full) {
      const other = randomUUID();
      await db.insert(agents).values({ id: other, companyId, name: "Busy" });
      await db.insert(heartbeatRuns).values({ companyId, agentId: other, id: busy, status: "running", runtimeMode: "legacy",
        invocationSource: "automation", controllerBootId: owner.bootId });
    }
    // A predecessor has finished but its controller can still be settling the workspace when a peer gets the
    // sixth-second pass. The claim must remain queued for the owner's ordinary post-settlement dispatch.
    const age = ["ready", "chat", "primary", "full"].includes(mode) ? 6_000 : mode === "elapsed" ? 16_000 : mode === "deadline" ? 10_000 : 0;
    if (mode !== "parked") await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "queued", createdAt: new Date(now - age), runnerProfileJson: { nativeExecutionInput },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", ...(mode === "reset" ? { forceFreshSession: true } : {}) } });
    return { companyId, agentId, issueId, sessionId, user, runId, prior, busy, createdAt: now - age };
  }

  function workspaceWait(holderRunId: string) {
    return { key: `execution:${randomUUID()}`, holderRunId, waitingSince: new Date(Date.now() - 20_000).toISOString(),
      issueProjectWorkspaceId: null, issueExecutionWorkspaceId: null };
  }

  it.each(["live", "closed", "different session", "missing wait", "reset"])("places a parked retry after suppressed publication: %s", async mode => {
    const f = await followUp("parked");
    const { companyId, agentId, issueId, runId, user } = f;
    const previous = randomUUID(), runner = randomUUID(), contractId = randomUUID(), cancelled = randomUUID();
    const sessionId = mode === "different session" ? randomUUID() : f.sessionId;
    const now = Date.now();
    const run = { companyId, agentId, issueId, responsibleUserId: user, scopeKind: "issue" as const };
    const nativeExecutionInput = { session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } } };
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Conformance", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: "test-contract", createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ ...run, id: previous, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId: runner, completionContractId: contractId, completionContractSha256: "test-contract",
      createdAt: new Date(now - 25_000), startedAt: new Date(now - 24_000), runnerProfileJson: { nativeExecutionInput } });
    await db.insert(nativeRunFinalizations).values({ runId: previous, companyId, issueId, phase: "observed", controllerBootId: owner.bootId,
      controllerPid: owner.pid, controllerHostHash: owner.hostHash, controllerProcessStartedAt: new Date(owner.processStartedAt),
      leaseOwner: "test-owner", leaseExpiresAt: new Date(now + 60_000) });
    await db.update(agentTaskSessions).set({ goalSourceId: `${runner}:${previous}` }).where(eq(agentTaskSessions.taskKey, issueId));
    const identity = { companyId, agentId, issueId, runId: previous, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runner, controlPlaneSourceInstanceId: randomUUID(),
      completionContractId: contractId, completionContractSha256: "test-contract" }, {
      taskSessionPublication: { taskKey: issueId, adapterType: "paperclip_runner", sessionParamsJson: null },
      taskSessionPublicationOwner: { ...identity, authorityRunId: previous, bootId: owner.bootId, generation: 0, leaseOwner: "test-owner" } });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: runner });
    // The workspace wait transfers the issue lock to a retry, not the saved task-session pointer.
    await db.insert(heartbeatRuns).values({ ...run, id: cancelled, status: "cancelled", errorCode: "workspace_busy",
      createdAt: new Date(now - 21_000), finishedAt: new Date(now - 20_000) });
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "scheduled_retry", createdAt: new Date(now - 20_000),
      retryOfRunId: cancelled, scheduledRetryReason: "workspace_busy", scheduledRetryAt: new Date(now), scheduledRetryAttempt: 1,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "workspace_busy_retry", retryReason: "workspace_busy", retryOfRunId: cancelled,
        ...(mode === "missing wait" ? {} : { workspaceBusyWait: workspaceWait(previous) }), ...(mode === "reset" ? { forceFreshSession: true } : {}) },
      runnerProfileJson: { nativeExecutionInput } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "test-turn" });
    await port.checkpointSession({ backendKind: "mock", identity, sessionId, providerSessionId: sessionId, activeTurnId: null,
      pendingRuntimeRequests: [], goal: null, semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL });
    const finishedAt = new Date();
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null,
      failureDetail: mode === "closed" ? { warmSessionClosed: { controllerBootId: owner.bootId } } : null }).where(eq(nativeRunFinalizations.runId, previous));
    const [settled] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt }).where(eq(heartbeatRuns.id, previous)).returning();
    expect(settled.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "suppressed_newer" });
    const [saved] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
    expect(saved.lastRunId).toBe(f.prior);
    expect(await createRunDispatch(db).promoteScheduledRetry({ companyId, runId })).toMatchObject({ outcome: "promoted" });
    try {
      const first = await peer.request(f);
      if (mode === "live") {
        expect(first).toMatchObject({ claimed: null, status: "queued", nextAt: finishedAt.getTime() + 12_000 });
        expect(await owner.request(f)).toMatchObject({ claimed: owner.bootId, status: "running", sourceRunId: previous, waitingOn: null });
      } else expect(first).toMatchObject({ claimed: peer.bootId, status: "running" });
    } finally {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    }
  });

  it.each(["other task", "other agent", "malformed", "other retry"])("keeps ordinary placement for an unrelated workspace holder: %s", async mode => {
    const f = await followUp("workspace");
    const { companyId, agentId, issueId, runId, sessionId } = f;
    const holder = randomUUID();
    const task = mode === "other task" ? randomUUID() : issueId;
    const agent = mode === "other agent" ? randomUUID() : agentId;
    if (task !== issueId) await db.insert(issues).values({ companyId, id: task, title: "Other" });
    if (agent !== agentId) await db.insert(agents).values({ companyId, id: agent, name: "Other" });
    // Even a matching session id is not enough. This holder would direct the claim to the wrong boot.
    await db.insert(heartbeatRuns).values({ id: holder, companyId, agentId: agent, issueId: task, nativeIssueId: task, runtimeMode: "native",
      status: "succeeded", nativeSessionId: sessionId, createdAt: new Date(f.createdAt - 2_000), finishedAt: new Date(),
      runnerProfileJson: { nativeExecutionInput: { session: { lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } } } } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId: task, runId: holder, phase: "committed", controllerBootId: peer.bootId });
    await db.update(heartbeatRuns).set({ scheduledRetryReason: mode === "other retry" ? "agent_directory_busy" : "workspace_busy",
      contextSnapshot: { issueId, workspaceBusyWait: workspaceWait(mode === "malformed" ? "not-an-id" : holder) } }).where(eq(heartbeatRuns.id, runId));
    try {
      expect(await peer.request(f)).toMatchObject({ status: "queued", claimed: null });
      expect(await owner.request(f)).toMatchObject({ status: "running", claimed: owner.bootId });
    } finally {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    }
  });

  it("a peer reclaims at the original deadline without a new notification when the owner cannot finish settling", async () => {
    const f = await followUp("deadline");
    try {
      // Give the peer two passes; neither is allowed to restart the window. Only its real deadline worker
      // can pick the row up from here: the parent neither notifies nor calls dispatch again.
      const first = await peer.request(f);
      expect(first).toMatchObject({ status: "queued", nextAt: f.createdAt + 12_000 });
      expect(await peer.request(f)).toMatchObject({ status: "queued", nextAt: first.nextAt });
      await expect.poll(async () => (await db.select({ boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, f.runId)))[0]?.boot, { timeout: 5_000 }).toBe(peer.bootId);
      const [picked] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(picked!.startedAt!.getTime() - f.createdAt).toBeGreaterThanOrEqual(12_000);
      expect(picked!.startedAt!.getTime() - f.createdAt).toBeLessThan(15_000);
    } finally {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    }
  });

  it.each(["ready", "primary", "chat", "full", "closed", "idle", "elapsed", "reset", "cold", "missing", "replaced",
    "closing", "stopped", "gone", "draining"])("places the follow-up: %s", async mode => {
    const f = await followUp(mode);
    try {
      if (mode === "draining" || mode === "gone" || mode === "closing" || mode === "stopped") {
        const state = mode === "closing" ? { fencedByEpoch: 1 } : mode === "stopped" ? { stoppedAt: new Date() }
          : { dispatchLeaseExpiresAt: mode === "draining" ? null : new Date(0) };
        await db.update(controllerInstances).set(state).where(eq(controllerInstances.bootId, owner.bootId));
      }
      const first = await peer.request(f);
      if (["ready", "primary", "chat"].includes(mode)) {
        expect(first).toMatchObject({ claimed: null, status: "queued", waitingOn: null });
        expect(first.nextAt).toBeGreaterThanOrEqual(f.createdAt + 10_000);
        expect(first.nextAt).toBeLessThanOrEqual(f.createdAt + 15_000);
        expect(await owner.request(f)).toMatchObject({ claimed: owner.bootId, status: "running", sourceRunId: f.prior, waitingOn: null });
      } else {
        expect(first).toMatchObject({ claimed: peer.bootId, status: "running" });
        if (mode === "elapsed") expect(first).toMatchObject({ sourceRunId: f.prior, waitingOn: owner.bootId });
      }
    } finally {
      for (const id of [f.runId, f.busy]) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
      await db.update(controllerInstances).set({ stoppedAt: null, fencedByEpoch: null, dispatchLeaseExpiresAt: new Date(Date.now() + 20_000) })
        .where(eq(controllerInstances.bootId, owner.bootId));
    }
  });

  it("keeps the first five seconds for a full owner still releasing its predecessor's environment", async () => {
    const f = await followUp("full-cleanup");
    try {
      expect(await peer.request(f)).toMatchObject({ claimed: null, status: "queued" });
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() })
        .where(eq(environmentLeases.heartbeatRunId, f.prior));
      // No new notification: confirm the existing deadline re-drives a full owner's queued follow-up.
      await expect.poll(async () => (await db.select({ boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, f.runId)))[0]?.boot, { timeout: 8_000 }).toBe(peer.bootId);
      const [picked] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      expect(picked!.startedAt!.getTime() - f.createdAt).toBeGreaterThanOrEqual(5_000);
      expect(picked!.startedAt!.getTime() - f.createdAt).toBeLessThan(10_000);
    } finally {
      for (const id of [f.runId, f.busy]) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    }
  });
});
