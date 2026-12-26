import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerNativeCancellationDelivery } from "../services/native-runtime/native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "../services/native-runtime/native-command-delivery.js";
import { cancelNativeSession, executePaperclipNativeSession, getNativeSessionSteeringState } from "../services/native-runtime/native-session-executor.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// A manual Pause whose lifecycle worker is another server process than the one with the live Pi turn. The two share only the
// database. The provider session is the process boundary and is recorded here (the Pi driver is its own package).
describeEmbeddedPostgres("a manual Pause carried out by a server without the run", () => {
  const environment = nativeRestartFixture();
  let child: ChildProcess;
  let db: ReturnType<typeof createDb>;
  let ends: Array<() => unknown> = [];
  let errors: unknown[] = [];

  async function send(message: string) {
    const replies = on(child, "message", { close: ["exit"] });
    child.send(message);
    for await (const [reply] of replies) {
      if (reply.error) throw new Error(reply.error);
      return reply;
    }
    throw new Error("Controller exited before replying");
  }

  beforeEach(async () => {
    errors = [];
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    const url = environment.current.temporary.connectionString;
    db = createDb(url);
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const unregister = registerNativeCommandTopics(db), endSharing = await startCrossProcessWork(db, url);
    const delivery = registerNativeCancellationDelivery(db, coordinator);
    await delivery.ready;
    ends = [() => delivery.stop(), () => coordinator.stop(), endSharing, unregister];
    child = fork(fileURLToPath(new URL("./fixtures/pause-lifecycle-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))], env: { ...process.env } });
    expect((await send(url)).bootId).not.toBe(currentControllerBootId());
  }, 180_000);
  afterEach(async () => {
    if (child && child.exitCode === null && child.signalCode === null) { const stopped = once(child, "exit"); child.kill(); await stopped; }
    for (const end of ends) await end();
    vi.unstubAllEnvs();
    expect(errors).toEqual([]);
  });

  async function liveTurn(label: string, interrupt: () => Promise<void>) {
    const { companyId } = environment.current;
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: label, role: "engineer", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "paperclip/agent-default" }, runtimeConfig: {}, permissions: {} });
    const { issueId, runId, native } = await environment.seedRun(label, db, { agentId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "paperclip/agent-default" },
      task: { identifier: issueId, title: "Task", description: null, prompt: "Work.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const identity = { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId };
    const calls: unknown[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const session = {
      identity: () => identity,
      capabilities: async () => ({ steering: true, goals: false, threadLineage: false } as never),
      events: () => ({ [Symbol.asyncIterator]: () => ({ next: async () => { await gate; return { done: true as const, value: undefined }; } }) }) as never,
      startTurn: async () => ({ turnId: "turn-1" }),
      steer: async () => undefined,
      interrupt: async (input: unknown) => { calls.push(input); await interrupt(); },
      snapshot: async () => ({ identity, sessionId: identity.sessionId, backendKind: "mock" as const, activeTurnId: "turn-1" }),
      result: async () => { await gate; return null; },
      cancel: () => { calls.push("cancel"); release(); return { cleanup: Promise.resolve() }; },
      close: async () => { release(); },
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "runner", name: "pi-fixture", version: "1", capabilities: { steering: true, goals: false, threadLineage: false } as never }),
      openSession: async () => session as never,
    };
    const running = executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend }).catch((error: unknown) => error);
    await expect.poll(async () => (await getNativeSessionSteeringState(runId)).activeTurnId, { timeout: 30_000 }).toBe("turn-1");
    // What the server's own start stores on the run and the seeded one lacks.
    await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} ||
      '{"nativeExecutionInput":{"provider":{"kind":"pi_rpc"}}}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1_000, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } });
    const read = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const state = async () => ((await read()).resultJson?.pauseTurnStop as { interrupt?: { state?: string } } | undefined)?.interrupt?.state;
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(owner?.controllerBootId).toBe(currentControllerBootId());
    await createAgentLifecycle(db).pauseAgent(agentId);
    return { agentId, runId, calls, read, state, end: async () => { await cancelNativeSession(runId, "test over").catch(() => undefined); release(); await running; } };
  }

  it("interrupts the turn on the server that has it, and leaves the run to finish", async () => {
    const f = await liveTurn("pause-lands", async () => undefined);
    try {
      expect(await send(f.agentId)).toEqual({ result: { pending: "run_not_terminal" } });
      await expect.poll(f.state, { timeout: 20_000 }).toBe("acknowledged");
      expect(await send(f.agentId)).toEqual({ result: { pending: "run_not_terminal" } });
      expect(f.calls).toEqual([{ turnId: "turn-1", reason: "person_stop" }]);
      const run = await f.read();
      expect(run.status).toBe("running");
      expect(run.resultJson?.nativeCancellation).toBeUndefined();
      expect(run.resultJson?.personStop).toBeUndefined();
    } finally { await f.end(); }
  }, 90_000);

  it("cancels the run when that server cannot interrupt the turn", async () => {
    const f = await liveTurn("pause-refused", async () => { throw new Error("refused"); });
    try {
      expect(await send(f.agentId)).toEqual({ result: { pending: "run_not_terminal" } });
      await expect.poll(f.state, { timeout: 20_000 }).toBe("unconfirmed");
      // The owner can end the run before this step has finished its Stop. The step then reports that, and the worker repeats it.
      await send(f.agentId).catch(error => { expect(String(error)).toContain("controller_step_failed"); });
      const run = await f.read();
      expect(run.resultJson?.nativeCancellation).toMatchObject({ scope: "run" });
      expect(run.resultJson?.pauseTurnStop).toBeUndefined();
      expect(f.calls.slice(0, 2)).toEqual([{ turnId: "turn-1", reason: "person_stop" }, "cancel"]);
    } finally { await f.end(); }
  }, 90_000);
});
