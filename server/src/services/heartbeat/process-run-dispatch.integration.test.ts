import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns,
  environmentLeases, environments, issues, nativeRunFinalizations, userCompanyPreferences, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { recordWarmSessionOwnerClosed } from "../native-runtime/native-restart-recovery.js";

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
    function request<T = Claim>(message: object | string) {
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
    const { bootId, pid, hostHash, processStartedAt } = await request<Claim>(database.connectionString);
    return { bootId, pid, hostHash, processStartedAt, request, child,
      async setCanDispatch(canDispatch: boolean) {
        await request<{ bootId: string; canDispatch: boolean }>({ canDispatch });
      } };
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

  async function followUp(mode: string, chat = mode === "chat") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), runId = randomUUID();
    const user = randomUUID(), prior = randomUUID(), now = Date.now();
    await db.insert(authUsers).values({ id: user, name: "Member", email: `${user}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: companyId.slice(0, 8), defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } });
    if (mode === "primary") await db.insert(userCompanyPreferences).values({ companyId, userId: user, primaryAgentId: agentId, primaryAgentInitialized: true });
    await db.insert(issues).values({ companyId, id: issueId, title: "Continue", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: user, ...(chat ? { conversationAgentId: agentId, conversationUserId: user, conversationState: "active" } : {}) });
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
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "queued", createdAt: new Date(now - age), runnerProfileJson: { nativeExecutionInput },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", ...(mode === "reset" ? { forceFreshSession: true } : {}) } });
    return { companyId, agentId, runId, prior, busy, run, createdAt: now - age };
  }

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
      if (mode === "draining" || mode === "gone") {
        await owner.setCanDispatch(false);
        // Draining stops the owner's renewal, so the lease can now be written without a race: 'gone' keeps
        // an expired lease, as an owner that stopped renewing has, and 'draining' keeps the cleared one.
        if (mode === "gone") await db.update(controllerInstances).set({ dispatchLeaseExpiresAt: new Date(0) })
          .where(eq(controllerInstances.bootId, owner.bootId));
      } else if (mode === "closing" || mode === "stopped") {
        const state = mode === "closing" ? { fencedByEpoch: 1 } : { stoppedAt: new Date() };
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
      if (mode === "draining" || mode === "gone") await owner.setCanDispatch(true);
      await db.update(controllerInstances).set({ stoppedAt: null, fencedByEpoch: null,
        ...(mode === "draining" || mode === "gone" ? {} : { dispatchLeaseExpiresAt: new Date(Date.now() + 20_000) }) })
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

  // The last turn has ended, but the server that holds the conversation is still tidying up after it and takes no new turn
  // until then. Its mark for the end of that is the event 'task.run.measured'.
  async function afterTidying(ended: number, tidiedAgo: number | null, { chat = false, age = 13_000 } = {}) {
    const f = await followUp("ended", chat), now = Date.now();
    await db.update(heartbeatRuns).set({ finishedAt: new Date(now - ended) }).where(eq(heartbeatRuns.id, f.prior));
    await db.update(heartbeatRuns).set({ createdAt: new Date(now - age) }).where(eq(heartbeatRuns.id, f.runId));
    const mark = (at: number) => db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: f.prior, seq: 1,
      eventType: "lifecycle", stream: "system", level: "info", message: "task.run.measured", payload: { phase: "task.run.measured" }, createdAt: new Date(at) });
    if (tidiedAgo !== null) await mark(now - tidiedAgo);
    return { ...f, now, mark, done: () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId)) };
  }

  // A person's Stop interrupts the turn, but its session goes on: such a turn ends as succeeded, and the holder still has the conversation.
  it.each([["the last turn ended well", null], ["a person stopped it and it ended as succeeded", { personStop: { requestedAt: new Date().toISOString() } }]] as const)(
    "a peer leaves the next turn to the holder for as long as it is tidying up, and the holder takes it then: %s", async (_how, resultJson) => {
    const f = await afterTidying(14_000, null);
    await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, f.prior));
    try {
      const waits = await peer.request(f);
      expect(waits).toMatchObject({ claimed: null, status: "queued" });
      expect(waits.nextAt, "it looks again soon").toBeLessThanOrEqual(Date.now() + 3_000);
      await f.mark(Date.now());
      expect(await peer.request(f), "the holder has its time after the tidying").toMatchObject({ claimed: null, status: "queued" });
      expect(await owner.request(f)).toMatchObject({ claimed: owner.bootId, status: "running", sourceRunId: f.prior, waitingOn: null });
    } finally { await f.done(); }
  });

  // Fork: the mark would leave another eleven seconds. Neither change to the holder sends a new dispatch hint.
  it.each([["closes", 10_000], ["stops", 13_000]] as const)(
    "a peer rechecks without a notification when the holder %s", async (action, age) => {
      const f = await afterTidying(20_000, 1_000, { chat: true, age });
      try {
        await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date(f.now - 21_000).toISOString() } } })
          .where(eq(heartbeatRuns.id, f.prior));
        expect(await peer.request(f)).toMatchObject({ claimed: null, status: "queued" });
        if (action === "closes") {
          await recordWarmSessionOwnerClosed(db, { companyId: f.companyId, runId: f.prior, controllerBootId: owner.bootId });
        } else {
          await db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, owner.bootId));
        }
        await expect.poll(async () => (await db.select({ boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, f.runId)))[0]?.boot, { timeout: 6_000 }).toBe(peer.bootId);
        const [picked] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
        expect(picked!.startedAt!.getTime()).toBeGreaterThanOrEqual(f.now - age + 12_000);
      } finally {
        if (action === "stops") await db.update(controllerInstances).set({ stoppedAt: null }).where(eq(controllerInstances.bootId, owner.bootId));
        await f.done();
      }
    }, 10_000);

  it("does not extend grace for a dead local holder whose dispatch lease still looks live", async () => {
    const f = await afterTidying(14_000, null, { chat: true });
    const exited = once(owner.child, "exit");
    owner.child.kill("SIGKILL");
    await exited;
    try {
      const [row] = await db.select().from(controllerInstances).where(eq(controllerInstances.bootId, owner.bootId));
      expect(row!.stoppedAt).toBeNull();
      expect(row!.dispatchLeaseExpiresAt!.getTime()).toBeGreaterThan(Date.now());
      expect(await peer.request(f)).toMatchObject({ claimed: peer.bootId, status: "running", waitingOn: null });
    } finally {
      await f.done();
      owner = await controller();
    }
  }, 120_000);

  it("keeps the holder's twelve seconds after a mark at +25s even on a pass at +31s", async () => {
    const f = await afterTidying(31_000, 6_000, { chat: true });
    try {
      // An unrelated failure for the same agent does not take this chat's grace away.
      await db.insert(heartbeatRuns).values({ ...f.run, issueId: null, status: "failed",
        createdAt: new Date(f.now - 16_000), finishedAt: new Date(f.now - 14_000) });
      expect(await peer.request(f)).toMatchObject({ claimed: null, status: "queued" });
      expect(await owner.request(f)).toMatchObject({ claimed: owner.bootId, status: "running", sourceRunId: f.prior, waitingOn: null });
    } finally { await f.done(); }
  });

  it("keeps the grace when a waiting turn was cancelled before it began", async () => {
    const f = await afterTidying(20_000, null, { chat: true });
    try {
      await db.insert(heartbeatRuns).values({ ...f.run, status: "cancelled", startedAt: null, createdAt: new Date(f.now - 16_000), finishedAt: new Date(f.now - 14_000) });
      expect(await peer.request(f)).toMatchObject({ claimed: null, status: "queued" });
      expect(await owner.request(f)).toMatchObject({ claimed: owner.bootId, status: "running", sourceRunId: f.prior, waitingOn: null });
    } finally { await f.done(); }
  });

  it.each(["failed", "cancelled"])("does not extend grace when a later %s turn left the session pointer alone", async status => {
    const f = await afterTidying(20_000, status === "failed" ? 4_000 : null, { chat: true });
    try {
      await db.insert(heartbeatRuns).values({ ...f.run, status, createdAt: new Date(f.now - 16_000), startedAt: new Date(f.now - 15_000), finishedAt: new Date(f.now - 14_000),
        ...(status === "cancelled" ? { issueId: null, contextSnapshot: { issueId: f.run.issueId } } : {}) });
      expect(await peer.request(f)).toMatchObject({ claimed: peer.bootId, status: "running" });
    } finally { await f.done(); }
  });

  it("finds an expired mark even after fifty later events", async () => {
    const f = await afterTidying(20_000, 15_000, { chat: true });
    try {
      await db.insert(heartbeatRunEvents).values(Array.from({ length: 50 }, (_, i) => ({
        companyId: f.companyId, agentId: f.agentId, runId: f.prior, seq: i + 2, eventType: "lifecycle", message: "later diagnostic",
      })));
      expect(await peer.request(f)).toMatchObject({ claimed: peer.bootId, status: "running" });
    } finally { await f.done(); }
  });

  it.each([["the holder had its time after the tidying and did not take it", 28_000, 13_000, "succeeded"], ["the holder hangs in its tidying", 31_000, null, "succeeded"],
    ["the last turn was cancelled, and its end can take many minutes", 14_000, null, "cancelled"], ["the last turn failed", 14_000, null, "failed"]] as const)(
    "a peer takes the next turn: %s", async (_why, ended, tidiedAgo, status) => {
      const f = await afterTidying(ended, tidiedAgo);
      await db.update(heartbeatRuns).set({ status }).where(eq(heartbeatRuns.id, f.prior));
      try { expect(await peer.request(f)).toMatchObject({ claimed: peer.bootId, status: "running" }); } finally { await f.done(); }
    });
});
