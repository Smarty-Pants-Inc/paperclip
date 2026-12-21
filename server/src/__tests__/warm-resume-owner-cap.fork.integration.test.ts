import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { and, count, eq, or, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, controllerInstances, createDb, heartbeatRuns,
  issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { memberOwnAgentSql } from "../services/heartbeat/run-slot-admission.js";

// A peer with room claims a queued follow-up while its task's warm session is held by the full owner. The peer
// meets the live warm owner, defers with waitingForOwner, the owner closes the session and claims the same-run
// resume. Count running runs exactly as process-run-dispatch.ts atCapacity does: native runs count under their
// finalization controllerBootId, falling back to heartbeatRuns.controllerProcess.bootId.
describe("warm resume on a full owner", () => {
  type Controller = {
    bootId: string; pid: number; hostHash: string; processStartedAt: string;
    request<T = Record<string, unknown>>(message: object | string): Promise<T>;
  };
  let db: Db, database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let owner: Controller, peer: Controller;
  const children: ChildProcess[] = [];
  const MAX_OWNED = 2;

  async function controller() {
    const child = fork(fileURLToPath(new URL("./helpers/warm-resume-cap-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller",
        PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(MAX_OWNED), HEARTBEAT_SCHEDULER_ENABLED: "true" },
    });
    children.push(child);
    function request<T = Record<string, unknown>>(message: object | string) {
      return new Promise<T>((resolve, reject) => {
        const exit = () => reject(new Error("controller exited before its response"));
        child.once("exit", exit);
        child.once("message", (reply: T & { error?: string }) => {
          child.off("exit", exit);
          if (reply.error) reject(new Error(reply.error)); else resolve(reply);
        });
        child.send(message);
      });
    }
    const { bootId, pid, hostHash, processStartedAt } = await request<Controller>(database.connectionString);
    return { bootId, pid, hostHash, processStartedAt, request };
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-resume-cap-");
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

  // Same query as atCapacity(limit, controllerBootId) in server/src/services/heartbeat/process-run-dispatch.ts,
  // returning the owned run count instead of comparing it to the limit.
  async function ownedRunningCount(controllerBootId: string) {
    const [row] = await db.select({ owned: count() }).from(heartbeatRuns)
      .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
        eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(heartbeatRuns.runtimeMode, "native")))
      .where(and(sql`${heartbeatRuns.status} = 'running'`,
        sql`not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)}`, or(
        and(eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.controllerBootId, controllerBootId)),
        and(eq(heartbeatRuns.runtimeMode, "native"), sql`coalesce(${nativeRunFinalizations.controllerBootId},
          ${heartbeatRuns.controllerProcess}->>'bootId') = ${controllerBootId}`),
      )));
    return row?.owned ?? 0;
  }

  async function setup(lifecycleMode: "warm" | "per_turn") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID();
    const prior = randomUUID(), runId = randomUUID(), user = randomUUID(), now = Date.now();
    const busy = [randomUUID(), randomUUID()];
    const other = randomUUID();
    await db.insert(authUsers).values({ id: user, name: "Member", email: `${user}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: companyId.slice(0, 8), defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" } });
    await db.insert(agents).values({ id: other, companyId, name: "Busy", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" } });
    await db.insert(issues).values({ companyId, id: issueId, title: "Continue", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: user });
    const runnerProfile = { session: { lifecyclePolicy: { mode: lifecycleMode, idleTimeoutMs: 900_000 } } };
    const run = { companyId, agentId, issueId, responsibleUserId: user, invocationSource: "on_demand", triggerDetail: "manual" };
    await db.insert(heartbeatRuns).values({ ...run, id: prior, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, createdAt: new Date(now - 60_000), finishedAt: new Date(now - 30_000),
      runnerProfileJson: { nativeExecutionInput: runnerProfile, sessionCheckpoint: { providerSessionId: sessionId } } });
    await db.insert(nativeRunFinalizations).values({ runId: prior, companyId, issueId, phase: "committed",
      controllerBootId: owner.bootId, controllerPid: owner.pid, controllerHostHash: owner.hostHash,
      controllerProcessStartedAt: new Date(owner.processStartedAt) });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId }, lastRunId: prior });
    // The owner is already at its cap with two running runs it owns.
    for (const id of busy) {
      await db.insert(heartbeatRuns).values({ companyId, agentId: other, id, status: "running", runtimeMode: "legacy",
        invocationSource: "automation", controllerBootId: owner.bootId });
    }
    // Older than the full-owner five-second grace, so the peer with room claims the queued follow-up.
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "queued", createdAt: new Date(now - 6_000),
      runnerProfileJson: { nativeExecutionInput: runnerProfile },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented" } });
    return { companyId, agentId, issueId, sessionId, prior, runId, busy, runnerProfile };
  }

  // Drives the peer's real queued claim, then writes the run state runtime selection would have written for this
  // claimed native follow-up before the peer's executor reaches its owner wait. Then the peer calls the product's
  // waitForLiveWarmSessionOwner + deferNativeControllerRecovery on that boot. Returns what happened at the wait.
  async function peerClaimsAndMeetsOwner(f: Awaited<ReturnType<typeof setup>>) {
    const first = await peer.request<{ bootId: string; claimed: string | null; status: string }>(f);
    expect(first).toMatchObject({ claimed: peer.bootId, status: "running" });
    await db.update(heartbeatRuns).set({
      runtimeMode: "native",
      controllerBootId: null,
      controllerLeaseExpiresAt: null,
      nativeIssueId: f.issueId,
      nativeSessionId: f.sessionId,
      nativePhase: "observed",
      nativePhaseUpdatedAt: new Date(),
      runnerProfileJson: { nativeExecutionInput: f.runnerProfile, sessionCheckpoint: { providerSessionId: f.sessionId } },
    }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(nativeRunFinalizations).values({ runId: f.runId, companyId: f.companyId, issueId: f.issueId, phase: "observed" });
    return peer.request<{ bootId: string; metWarmOwner: boolean; retryAt: string | null;
      waitingForOwner: { runId: string; controllerBootId: string } | null }>({
      meetWarmOwner: { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId, priorRunId: f.prior },
    });
  }

  async function cleanup(f: Awaited<ReturnType<typeof setup>>) {
    for (const id of [f.runId, ...f.busy]) {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    }
  }

  async function setupTwoWarmConversations() {
    const companyId = randomUUID(), agentId = randomUUID(), user = randomUUID(), now = Date.now();
    const busy = [randomUUID(), randomUUID()];
    const other = randomUUID();
    await db.insert(authUsers).values({ id: user, name: "Member", email: `${user}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: companyId.slice(0, 8), defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" } });
    await db.insert(agents).values({ id: other, companyId, name: "Busy", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" } });
    const runnerProfile = { session: { lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 900_000 } } };
    for (const id of busy) {
      await db.insert(heartbeatRuns).values({ companyId, agentId: other, id, status: "running", runtimeMode: "legacy",
        invocationSource: "automation", controllerBootId: owner.bootId });
    }
    const conversations: Awaited<ReturnType<typeof setup>>[] = [];
    for (let i = 0; i < 2; i++) {
      const issueId = randomUUID(), sessionId = randomUUID(), prior = randomUUID(), runId = randomUUID();
      await db.insert(issues).values({ companyId, id: issueId, title: `Continue ${i}`, status: "in_progress",
        assigneeAgentId: agentId, responsibleUserId: user });
      const run = { companyId, agentId, issueId, responsibleUserId: user, invocationSource: "on_demand", triggerDetail: "manual" };
      await db.insert(heartbeatRuns).values({ ...run, id: prior, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        nativeSessionId: sessionId, createdAt: new Date(now - 60_000), finishedAt: new Date(now - 30_000),
        runnerProfileJson: { nativeExecutionInput: runnerProfile, sessionCheckpoint: { providerSessionId: sessionId } } });
      await db.insert(nativeRunFinalizations).values({ runId: prior, companyId, issueId, phase: "committed",
        controllerBootId: owner.bootId, controllerPid: owner.pid, controllerHostHash: owner.hostHash,
        controllerProcessStartedAt: new Date(owner.processStartedAt) });
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
        sessionParamsJson: { sessionId }, lastRunId: prior });
      await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "queued", createdAt: new Date(now - 6_000),
        runnerProfileJson: { nativeExecutionInput: runnerProfile },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented" } });
      conversations.push({ companyId, agentId, issueId, sessionId, prior, runId, busy, runnerProfile });
    }
    return { companyId, agentId, busy, conversations };
  }

  async function expectTaskSessionKept(f: Awaited<ReturnType<typeof setup>>, runId: string) {
    const [pointer] = await db.select({ sessionParamsJson: agentTaskSessions.sessionParamsJson,
      lastRunId: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, f.companyId), eq(agentTaskSessions.agentId, f.agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, f.issueId)));
    expect(pointer).toMatchObject({ sessionParamsJson: { sessionId: f.sessionId }, lastRunId: f.prior });
    const [run] = await db.select({ nativeSessionId: heartbeatRuns.nativeSessionId, runtimeMode: heartbeatRuns.runtimeMode,
      runnerProfileJson: heartbeatRuns.runnerProfileJson, nativeIssueId: heartbeatRuns.nativeIssueId,
      status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run).toMatchObject({ nativeSessionId: f.sessionId, runtimeMode: "native", nativeIssueId: f.issueId, status: "running" });
    expect((run?.runnerProfileJson as { sessionCheckpoint?: { providerSessionId?: string } } | null)
      ?.sessionCheckpoint?.providerSessionId).toBe(f.sessionId);
  }

  type ClaimResult = { runId: string; claims: unknown[]; finalization:
    { controllerBootId: string | null; leaseOwner: string | null; phase: string; nextAttemptAt: string | null } | null };

  it("allows a warm resume of the owner's own conversation one over its cap while its RSS is under the limit", async () => {
    const f = await setup("warm");
    try {
      const met = await peerClaimsAndMeetsOwner(f);
      expect(met).toMatchObject({ metWarmOwner: true, waitingForOwner: { runId: f.prior, controllerBootId: owner.bootId } });
      // The warm owner closes the handed-over session, then its own controller claims the due same-run resume.
      await owner.request({ closeWarmSession: { companyId: f.companyId, runId: f.prior } });
      const claimed = await owner.request<{ bootId: string; claims: unknown[];
        finalization: { controllerBootId: string | null; leaseOwner: string | null; phase: string } | null }>({
        claimResumption: { companyId: f.companyId, runId: f.runId, now: new Date(Date.parse(met.retryAt!) + 1).toISOString() },
      });
      expect(claimed.claims).toHaveLength(1);
      expect(claimed.finalization).toMatchObject({ controllerBootId: owner.bootId, phase: "observed" });
      expect(claimed.finalization!.leaseOwner).toContain(":resume:");
      const [ownerCount, peerCount] = await Promise.all([ownedRunningCount(owner.bootId), ownedRunningCount(peer.bootId)]);
      console.info(`[warm-resume-owner-cap] warm case: owner=${ownerCount} peer=${peerCount} cap=${MAX_OWNED}`);
      expect({ owner: ownerCount, peer: peerCount }, `owner owns ${ownerCount} running runs (cap ${MAX_OWNED}); peer owns ${peerCount}`)
        .toEqual({ owner: MAX_OWNED + 1, peer: 0 });
    } finally {
      await cleanup(f);
    }
  }, 60_000);

  it("refuses the second of two concurrent warm resumes at the cap and leaves it to resume cold on the peer with its task session kept", async () => {
    const shared = await setupTwoWarmConversations();
    const fs = shared.conversations;
    try {
      const mets: Array<Awaited<ReturnType<typeof peerClaimsAndMeetsOwner>>> = [];
      for (const f of fs) mets.push(await peerClaimsAndMeetsOwner(f));
      for (const [i, f] of fs.entries()) {
        expect(mets[i]).toMatchObject({ metWarmOwner: true,
          waitingForOwner: { runId: f.prior, controllerBootId: owner.bootId } });
      }
      for (const f of fs) await owner.request({ closeWarmSession: { companyId: f.companyId, runId: f.prior } });
      const now = new Date(Math.max(...mets.map(m => Date.parse(m.retryAt!))) + 1).toISOString();
      const concurrent = await owner.request<{ bootId: string; results: ClaimResult[] }>({
        claimResumptions: { companyId: shared.companyId, runIds: fs.map(f => f.runId), now },
      });
      const winners = concurrent.results.filter(result => result.claims.length === 1);
      const refusals = concurrent.results.filter(result => result.claims.length === 0);
      expect(winners).toHaveLength(1);
      expect(refusals).toHaveLength(1);
      const winnerF = fs.find(f => f.runId === winners[0].runId)!;
      const refusedF = fs.find(f => f.runId === refusals[0].runId)!;
      expect(winners[0].finalization).toMatchObject({ controllerBootId: owner.bootId, phase: "observed" });
      expect(refusals[0].finalization).toMatchObject({ phase: "retryable_failure" });
      expect(refusals[0].finalization?.controllerBootId).not.toBe(owner.bootId);
      expect(refusals[0].finalization?.nextAttemptAt).toBeTruthy();
      const [ownerCount, peerCount] = await Promise.all([ownedRunningCount(owner.bootId), ownedRunningCount(peer.bootId)]);
      console.info(`[warm-resume-owner-cap] concurrent case: owner=${ownerCount} peer=${peerCount} cap=${MAX_OWNED}`);
      expect({ owner: ownerCount, peer: peerCount }).toEqual({ owner: MAX_OWNED + 1, peer: 1 });
      // The refused resume stays for the peer, which resumes it cold from the saved task session.
      const coldNow = new Date(Date.parse(refusals[0].finalization!.nextAttemptAt!) + 1).toISOString();
      const cold = await peer.request<{ bootId: string; claims: unknown[]; finalization: ClaimResult["finalization"] }>({
        claimResumption: { companyId: refusedF.companyId, runId: refusedF.runId, now: coldNow },
      });
      expect(cold.claims).toHaveLength(1);
      expect(cold.finalization).toMatchObject({ controllerBootId: peer.bootId, phase: "observed" });
      await expectTaskSessionKept(refusedF, refusedF.runId);
      await expectTaskSessionKept(winnerF, winnerF.runId);
      const [afterOwner, afterPeer] = await Promise.all([ownedRunningCount(owner.bootId), ownedRunningCount(peer.bootId)]);
      console.info(`[warm-resume-owner-cap] concurrent cold case: owner=${afterOwner} peer=${afterPeer} cap=${MAX_OWNED}`);
      expect({ owner: afterOwner, peer: afterPeer }).toEqual({ owner: MAX_OWNED + 1, peer: 1 });
    } finally {
      for (const f of fs) await cleanup(f);
    }
  }, 90_000);

  it("refuses a warm resume when the owner's RSS is over the limit and leaves it to resume cold on the peer with its task session kept", async () => {
    const f = await setup("warm");
    try {
      const met = await peerClaimsAndMeetsOwner(f);
      expect(met).toMatchObject({ metWarmOwner: true, waitingForOwner: { runId: f.prior, controllerBootId: owner.bootId } });
      await owner.request({ closeWarmSession: { companyId: f.companyId, runId: f.prior } });
      await owner.request({ rssBytes: 9 * 1024 * 1024 * 1024 });
      const refused = await owner.request<{ bootId: string; claims: unknown[]; finalization: ClaimResult["finalization"] }>({
        claimResumption: { companyId: f.companyId, runId: f.runId, now: new Date(Date.parse(met.retryAt!) + 1).toISOString() },
      });
      expect(refused.claims).toHaveLength(0);
      expect(refused.finalization).toMatchObject({ phase: "retryable_failure" });
      expect(refused.finalization?.controllerBootId).not.toBe(owner.bootId);
      expect(refused.finalization?.nextAttemptAt).toBeTruthy();
      const [ownerCount, peerCount] = await Promise.all([ownedRunningCount(owner.bootId), ownedRunningCount(peer.bootId)]);
      console.info(`[warm-resume-owner-cap] over-RSS refusal: owner=${ownerCount} peer=${peerCount} cap=${MAX_OWNED}`);
      expect({ owner: ownerCount, peer: peerCount }).toEqual({ owner: MAX_OWNED, peer: 1 });
      const coldNow = new Date(Date.parse(refused.finalization!.nextAttemptAt!) + 1).toISOString();
      const cold = await peer.request<{ bootId: string; claims: unknown[]; finalization: ClaimResult["finalization"] }>({
        claimResumption: { companyId: f.companyId, runId: f.runId, now: coldNow },
      });
      expect(cold.claims).toHaveLength(1);
      expect(cold.finalization).toMatchObject({ controllerBootId: peer.bootId, phase: "observed" });
      await expectTaskSessionKept(f, f.runId);
      const [afterOwner, afterPeer] = await Promise.all([ownedRunningCount(owner.bootId), ownedRunningCount(peer.bootId)]);
      console.info(`[warm-resume-owner-cap] over-RSS cold case: owner=${afterOwner} peer=${afterPeer} cap=${MAX_OWNED}`);
      expect({ owner: afterOwner, peer: afterPeer }).toEqual({ owner: MAX_OWNED, peer: 1 });
    } finally {
      await owner.request({ rssBytes: null }).catch(() => undefined);
      await cleanup(f);
    }
  }, 90_000);

  it("leaves the peer's run on the peer and the owner at its cap when the task session is not warm", async () => {
    const f = await setup("per_turn");
    try {
      const met = await peerClaimsAndMeetsOwner(f);
      expect(met).toMatchObject({ metWarmOwner: false, waitingForOwner: null });
      const [ownerCount, peerCount] = await Promise.all([ownedRunningCount(owner.bootId), ownedRunningCount(peer.bootId)]);
      console.info(`[warm-resume-owner-cap] control case: owner=${ownerCount} peer=${peerCount} cap=${MAX_OWNED}`);
      expect({ owner: ownerCount, peer: peerCount }, `owner owns ${ownerCount}; peer owns ${peerCount}`)
        .toEqual({ owner: MAX_OWNED, peer: 1 });
    } finally {
      await cleanup(f);
    }
  }, 60_000);
});
