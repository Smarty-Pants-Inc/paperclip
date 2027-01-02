// test-budget:allow-standalone-db: real native executor on a second server process sharing this test database.
import { createRequire } from "node:module";
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { nativeRestartFixture } from "./helpers/native-restart.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { admitPersonStop, answerPersonStop } from "../services/native-runtime/native-person-stop-delivery.js";
import { createAgentLifecycle, startAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { idleWorkSnapshot } from "../services/task-admission.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { readActiveNativeTurn, registerNativeCommandTopics } from "../services/native-runtime/native-command-delivery.js";

describe("manual Pause on another controller", () => {
  const fixture = nativeRestartFixture();
  let owner: ChildProcess, db: ReturnType<typeof createDb>, stop: () => Promise<void>;
  let lifecycle: ReturnType<typeof startAgentLifecycle>, visits: ReturnType<typeof setInterval>;
  let events: string[];
  const settled = () => expect.poll(() => idleWorkSnapshot().active, { timeout: 15_000 }).toBe(0);
  const heard = (message: string, timeout = 6_000) =>
    expect.poll(() => events.find(v => v === message || /^(ended|error|exit):/.test(v)), { timeout }).toBe(message);
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    const url = fixture.current.temporary.connectionString;
    db = createDb(url);
    registerNativeCommandTopics(db);
    stop = await startCrossProcessWork(db, url);
    events = [];
    owner = fork(new URL("./helpers/pause-owner.ts", import.meta.url), { execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")] });
    owner.on("message", event => events.push(String(event)));
    owner.on("exit", (code, signal) => events.push("exit:" + (code ?? signal)));
    owner.send(url);
    await heard("ready", 60_000);
    // It visits a pausing agent again until its run is over, and it owns the deadline.
    lifecycle = startAgentLifecycle(db, createLifecycleDriver(db, {} as never), () => true);
    visits = setInterval(() => void lifecycle.dispatch().catch(error => events.push("error:" + String(error))), 500);
  }, 75_000);
  afterEach(async () => {
    try {
      expect(events.filter(v => v.startsWith("error:"))).toEqual([]);
    } finally {
      if (owner?.exitCode === null && !owner.signalCode) {
        owner.kill();
        await once(owner, "exit");
      }
      clearInterval(visits);
      await lifecycle?.stop();
      await stop?.();
      vi.unstubAllEnvs();
    }
  });

  async function turn(label: string, takeover = false, hang = false) {
    const { companyId, runtimeRoot } = fixture.current;
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } });
    const { issueId, runId, native, preparedProfile } = await fixture.seedRun(label, db, { agentId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const binding = { companyId, issueId, runId, agentId };
    const sessionId = native.normalizedSessionId;
    const execution = {
      schema: "paperclip.native-execution-input.v1", binding: { ...binding, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "example/model" },
      task: { identifier: issueId, title: label, description: null, prompt: "Count the apples.", workMode: "standard" },
      workspace: { cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: sessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } },
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ startedAt: new Date(), runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      ...(takeover ? { sessionCheckpoint: { identity: { ...binding, sessionId }, sessionId: "thread", providerSessionId: "conversation",
        driverKind: "pi_rpc", backendKind: "runner", activeTurnId: "turn-1", terminalTurns: [], pendingRuntimeRequests: [] } } : {}) } })
      .where(eq(heartbeatRuns.id, runId));
    if (takeover) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1_000, eventType: "turn.started",
      payload: { prpEvent: { turnId: "turn-1" } } });
    owner.send({ runId, takeover, hang });
    if (takeover) await heard("attaching:" + runId, 30_000);
    else await expect.poll(() => readActiveNativeTurn(db, companyId, runId), { timeout: 30_000 }).toBe("turn-1");
    const read = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    let deadline = 0;
    const pause = async () => {
      await createAgentLifecycle(db).pauseAgent(agentId);
      deadline ||= performance.now() + 34_000;
      return heartbeatService(db).cancelActiveForAgent(agentId);
    };
    const interrupted = async (byPause = true) => {
      await heard("exitCode=0:" + runId);
      const results = await db.select().from(nativeRunResults)
        .where(and(eq(nativeRunResults.runId, runId), eq(nativeRunResults.schemaStatus, "accepted")));
      expect(results).toMatchObject([{ resultJson: { result: { reportedWorkDisposition: "yielded", summary: "Stopped." } } }]);
      if (byPause) await settled();
      expect((await read()).resultJson?.nativeCancellation).toBeUndefined();
    };
    const cancelled = async () => {
      await expect.poll(async () => (await read()).resultJson?.nativeCancellation,
        { timeout: Math.max(1, deadline - performance.now()) }).toMatchObject({ scope: "run" });
      expect(performance.now()).toBeLessThan(deadline);
    };
    return { ...binding, pause, read, interrupted, cancelled };
  }

  it("a) delivers the stop after a takeover that has its lease but no session yet", async () => {
    const t = await turn("takeover", true);
    const [lease] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, t.runId));
    expect(lease!.controllerPid).toBe(owner.pid);
    expect(lease!.leaseExpiresAt!.getTime()).toBeGreaterThan(Date.now());
    let deferred = false;
    const pausing = t.pause().then(() => { deferred = true; });
    const hard = async () => (await t.read()).resultJson?.nativeCancellation;
    await expect.poll(async () => deferred || !!await hard()).toBe(true);
    owner.send({ deliver: true });
    await expect.poll(async () => events.includes("scanned") || !!await hard()).toBe(true);
    owner.send({ release: true });
    await expect.poll(async () => events.includes("person_stop:" + t.runId) ||
      (await hard() as { dispatched?: boolean })?.dispatched, { timeout: 6_000 }).toBe(true);
    await pausing;
    if (!await hard()) await t.interrupted();
  }, 90_000);

  it("b) sends a remote Pause as a turn interrupt, not a run cancellation", async () => {
    const t = await turn("ordinary");
    owner.send({ deliver: true });
    await heard("scanned");
    const paused = await t.pause();
    expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    expect(paused.unsettled).toContainEqual({ runId: t.runId, reason: "turn_deferred" });
    await heard("person_stop:" + t.runId);
    await t.interrupted();
  }, 90_000);

  it("c) records a run Stop at the deadline if the owner dies after taking the Pause", async () => {
    const t = await turn("lost", false, true);
    owner.send({ deliver: true });
    await heard("scanned");
    await t.pause();
    await heard("person_stop:" + t.runId);
    owner.kill("SIGKILL");
    await once(owner, "exit");
    await t.cancelled();
  }, 90_000);

  it("d) answers a person's Stop while three Pause interrupts are still hanging", async () => {
    const slow = await Promise.all(["one", "two", "three"].map(name => turn(name, false, true)));
    const healthy = await turn("healthy");
    owner.send({ deliver: true });
    await heard("scanned");
    await Promise.all(slow.map(t => t.pause()));
    await Promise.all(slow.map(t => heard("person_stop:" + t.runId)));
    const admitted = await admitPersonStop(db, await healthy.read(), { pressedAt: new Date().toISOString(), userId: randomUUID(), requestId: null });
    if (admitted.kind !== "turn") throw new Error(admitted.kind);
    expect(await answerPersonStop(db, healthy.companyId, healthy.runId, admitted)).toEqual({ turnId: "turn-1" });
    await healthy.interrupted(false);
    for (const t of slow) expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    await Promise.all(slow.map(t => t.cancelled()));
  }, 105_000);

  it("e) records cancellation at the deadline when the live owner never takes the Pause", async () => {
    const t = await turn("silent");
    // No delivery worker, like an older owner that cannot read a handoff.
    await t.pause();
    expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
    await t.cancelled();
    owner.send({ deliver: true });
    await expect.poll(async () => (await t.read()).resultJson?.nativeCancellation, { timeout: 6_000 })
      .toMatchObject({ dispatchState: "acknowledged", dispatched: true });
  }, 90_000);

  it("f) keeps one interruption and the hold across Pause, Resume, Pause", async () => {
    const t = await turn("again");
    await t.pause();
    await createAgentLifecycle(db).resumeAgent(t.agentId);
    await t.pause();
    owner.send({ deliver: true });
    await t.interrupted();
    expect(events.filter(event => event === "person_stop:" + t.runId)).toHaveLength(1);
    expect((await db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleHolds).toEqual(["manual"]);
    expect((await t.read()).resultJson?.nativeCancellation).toBeUndefined();
  }, 90_000);

  it("g) the owner has changed: no stale take, and no second wait", async () => {
    const t = await turn("change");
    await t.pause();
    await db.transaction(async tx => {
      await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, t.runId)).for("update");
      owner.send({ deliver: true });
      // The owner saw its generation, but must check it under lock before sending.
      // pg_locks is read anew each time; pg_stat_activity keeps its first look until the transaction ends, without connections opened since.
      await expect.poll(async () => (await tx.execute(sql`select exists(select 1 from pg_locks
        where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))) as waiting`))[0]!.waiting, { timeout: 6_000 }).toBe(true);
      await tx.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId(), controllerGeneration: 3 })
        .where(eq(nativeRunFinalizations.runId, t.runId));
    });
    await t.cancelled();
    expect(events).not.toContain("person_stop:" + t.runId);
    expect(events).toContain("scanned");
  }, 90_000);
});
