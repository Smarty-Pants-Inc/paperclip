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

  it("keeps the full owner at or below its cap when a peer-claimed follow-up is resumed on the warm owner", async () => {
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
      expect(ownerCount, `owner owns ${ownerCount} running runs (cap ${MAX_OWNED}); peer owns ${peerCount}`)
        .toBeLessThanOrEqual(MAX_OWNED);
    } finally {
      await cleanup(f);
    }
  }, 60_000);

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
