// Fork: the sandbox provider doesn't confirm ONE command of a start that is claimed and has begun no turn: "possibly ran". The command may
// have been carried out or not. The next start goes on in the same conversation, the message is answered once, and no second Runner starts
// beside one that may still be there. Real queue, PostgreSQL, executor, Runner, tar and rm; the provider is a stand-in at its plug-in's
// RPC edge, and the model is one too.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, dotAgentBindings, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { defaultCapabilityRunnerdBinary, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { closeWarmNativeSessionsForEnvironment, createRunnerdBackend } from "./native-session-executor.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

const unconfirmed = () => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
const isDelete = (args: string[]) => /^-c rm -rf -- \S+\/provider-pack.$/.test(args.join(" "));
const isUnpacking = (args: string[]) => /tar --zstd .* -xf \S+\/provider-pack\.upload-/.test(args.join(" "));
const isLaunch = (args: string[]) => args[2] === "paperclip-runner-launch";
const mark = "paperclip-runner-process-identity";
const cleanup = "paperclip-runner-identity-failure-cleanup";
const monitor = "paperclip-runner-monitor";
/** How long a start looks for its Runner's mark: REMOTE_RUNNER_PROCESS_IDENTITY_WAIT_MS. The monitor begins once the mark is read. */
const START_WAIT_MS = 20_000;

describeEmbeddedPostgres("a start whose sandbox provider doesn't confirm one command", () => {
  let t: Task;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { await t?.close(); });

  /** The server's own periodic work, some minutes later. */
  async function pass(other: Awaited<ReturnType<Task["otherServer"]>> | null) {
    const later = new Date(Date.now() + 20 * 60_000);
    if (other) await other.takesOver();
    else {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
    }
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, other ? other.wakeup as never : t.heartbeat.wakeup);
    await t.db.execute(sql`update environment_leases set metadata = jsonb_set(metadata, '{releaseDeferral,retryAt}', to_jsonb('2000-01-01T00:00:00.000Z'::text)) where metadata ? 'releaseDeferral'`);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
  }

  /** Another agent's message, written in a run of its own. */
  async function agentSays(body: string) {
    const peer = randomUUID(), review = randomUUID();
    await t.db.insert(agents).values({ id: peer, companyId: t.companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner" });
    await t.db.insert(heartbeatRuns).values({ id: review, companyId: t.companyId, agentId: peer, status: "running", responsibleUserId: t.owner, startedAt: new Date() });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body, authorType: "agent", authorAgentId: peer,
      createdByRunId: review, onBehalfOfUserId: t.owner }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
      requestedByActorId: peer, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }

  async function answeredMarch(which: typeof isLaunch) {
    const launches: { server: string; living: number }[] = [];
    t = await refusingSandboxTask(fixture);
    t.provider.onLaunch = (server, living) => launches.push({ server, living });
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 30_000 }).toContain("current");
    if (which === isLaunch) await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    else await t.upgradePack();

    return { first: first!, launches };
  }

  boxIt.each([
    ["the delete of the old provider pack", "did run", "a person", isDelete],
    ["the delete of the old provider pack", "did not run", "an agent", isDelete],
    ["the unpacking of the new one", "did run", "an agent", isUnpacking],
    ["the unpacking of the new one", "did not run", "a person", isUnpacking],
    ["the start of the Runner", "did run", "a person", isLaunch],
    ["the start of the Runner", "did not run", "a person", isLaunch],
    ["the start of the Runner", "did run", "an agent", isLaunch],
    ["the start of the Runner", "did not run", "an agent", isLaunch],
    ["the start of the Runner", "did run, and its mark is seen late", "an agent", isLaunch],
    ["the start of the Runner", "ran only when nobody waited any more", "an agent", isLaunch],
    ["the start of the Runner", "did not run, and another server goes on", "a person", isLaunch],
    ["the start of the Runner", "ran only when nobody waited any more, and another server goes on", "an agent", isLaunch],
  ] as const)("goes on in the same conversation: %s got no answer, and it %s, after the message of %s", async (_what, ran, who, which) => {
    const { first, launches } = await answeredMarch(which);
    const other = ran.endsWith("another server goes on") ? await t.otherServer() : null;
    let lost = false, looks = 0;
    let late: (() => Promise<unknown>) | undefined;
    const stops: [number, string, number][] = [];
    t.provider.around = async (args, run) => {
      if (!lost && which(args)) {
        lost = true;
        if (ran.startsWith("did run")) await run();
        if (ran.startsWith("ran only")) late = run;
        throw unconfirmed();
      }
      if (lost && args[2] === mark) {
        looks++;
        if (ran.endsWith("seen late") && looks < 4) throw unconfirmed();
      }
      if (late && args[2] === "paperclip-runner-retired-stop") {
        // Measure before the lease can be stopped. A successful reply alone isn't proof.
        const before = t.livingRunners();
        const result = await run();
        stops.push([before, result.stdout.trim(), t.livingRunners()]);
        console.info("Retired Runner: before, reply, after", stops.at(-1));
        return result;
      }
      return run();
    };
    if (who === "an agent") await agentSays(WORDS); else await t.say(WORDS);
    const [, attempt] = await t.drain();
    expect(lost, "one reply was lost").toBe(true);
    if (which === isLaunch && ran.startsWith("did run")) {
      expect(attempt?.status, attempt?.error ?? "lost launch answer").toBe("succeeded");
      expect(looks).toBeGreaterThanOrEqual(ran.endsWith("seen late") ? 4 : 1);
    } else if (which === isLaunch) {
      expect.soft(attempt?.status).toBe("failed");
      expect.soft(attempt?.error).toContain(unconfirmed().message);
    }
    if (late) {
      await late();
      await expect.poll(t.livingRunners, { timeout: 10_000 }).toBe(1);
    }
    // Make this attempt due only after the delayed launch is alive. The chosen server takes
    // the recovery claim itself, not just a possible later wake for a different run.
    if (which === isLaunch && attempt?.status === "failed") {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
        .where(eq(nativeRunFinalizations.runId, attempt.id));
    }
    await expect.poll(async () => {
      if (await t.heard(WORDS)) return 1;
      await pass(other);
      return t.heard(WORDS);
    }, { timeout: 120_000 }).toBe(1);
    await t.drain();
    const runs = await t.runs(), last = runs.at(-1)!;
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"}`).join("\n");
    console.info("Follow-up", ran, JSON.stringify({ launches, before: (await t.turns()).map(turn => turn.before),
      deliveries: await t.heard(WORDS), sameSession: last.nativeSessionId === first.nativeSessionId, status: last.status }));
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect.soft((await t.turns()).map(turn => turn.before), "the second turn knows the first").toEqual([0, 1]);
    expect.soft(await t.heard(WORDS), "answered once").toBe(1);
    if (ran.startsWith("did run") && which === isLaunch) {
      expect.soft(runs.map(run => run.status), seen).toEqual(["succeeded", "succeeded"]);
    }
    if (late) expect.soft(stops, "the mark-bound stop itself removed the live Runner").toContainEqual([1, "stopped", 0]);
    const servers = ["first", ...(late ? ["first"] : []), other ? "other" : "first"];
    expect(launches).toEqual(servers.map(server => ({ server, living: 0 })));
  }, 280_000);

  boxIt.each(["answered", "RPC timeout", "lost", "lost with a disconnect"])(
    "hears the next message immediately after the answer: launch reply %s", async reply => {
      const { first, launches } = await answeredMarch(isLaunch);
      const disconnect = reply === "lost with a disconnect";
      const commands: string[] = [];
      let sawMonitor!: () => void;
      const monitored = new Promise<void>(resolve => { sawMonitor = resolve; });
      let launched = 0, refused = 0;
      t.provider.around = async (args, run) => {
        if (isLaunch(args) || args[2] === mark || args[2] === cleanup || args[2] === monitor) {
          if (commands.at(-1) !== args[2]) commands.push(args[2]!);
        }
        if (args[2] === monitor) sawMonitor();
        if (isLaunch(args) && !launched) {
          const result = await run();
          launched = Date.now();
          if (reply === "RPC timeout") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.TIMEOUT, message: "RPC timed out" });
          if (reply.startsWith("lost")) throw unconfirmed();
          return result;
        }
        if (reply.startsWith("lost") && args[2] === mark && Date.now() - launched < 10_000) {
          refused++;
          throw unconfirmed();
        }
        return run();
      };
      if (disconnect) await t.hold("answer");
      await t.say(WORDS);
      const working = t.drain();
      if (disconnect) {
        try {
          await expect.poll(async () => (await t.runs())[1]?.status === "failed" || await t.heard(WORDS) === 1,
            { timeout: 45_000 }).toBe(true);
          expect(await t.heard(WORDS)).toBe(1);
          let reconnected = false;
          t.provider.answers = () => (reconnected = true);
          for (const box of t.boxes.values()) box.cut();
          await expect.poll(() => reconnected, { timeout: 30_000 }).toBe(true);
          expect(t.livingRunners()).toBe(1);
        } finally { await t.release("answer"); }
      }
      const [, answer] = await working;
      expect(answer?.status, answer?.error ?? "second turn").toBe("succeeded");
      const next = "And May, please.";
      await t.say(next);
      const runs = await t.drain();
      expect(runs.map(run => [run.status, run.nativeSessionId])).toEqual(Array(3).fill(["succeeded", first.nativeSessionId]));
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
      expect([await t.heard(WORDS), await t.heard(next)]).toEqual([1, 1]);
      expect(launches).toEqual(Array(2).fill({ server: "first", living: 0 }));
      expect(refused > 0).toBe(reply.startsWith("lost"));
      // Both answers can be there before the mark is readable, and the monitor begins only after it. Wait for that command itself,
      // no longer than the start may look for the mark. If it never comes, the comparison below says what came instead.
      const atAnswer = [...commands];
      await Promise.race([monitored, delay(Math.max(0, launched + START_WAIT_MS - Date.now()), undefined, { ref: false })]);
      console.info("Launch path", reply, commands, { refused, atAnswer, comparedAfterMs: Date.now() - launched });
      expect(commands).toEqual(["paperclip-runner-launch", mark, monitor]);
    }, 150_000,
  );

  // Give Dot a real binding, controller and sandbox. Opening the session goes through the broker
  // and the external Runner's authenticated transport; no assignment is sent to an outside bot.
  async function dot() {
    const { first } = await answeredMarch(isLaunch);
    const { db, companyId, agentId, issueId, environmentId, pluginWorkerManager } = t;
    const runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), bindingId = randomUUID();
    const prior = parseNativeExecutionInput(first.runnerProfileJson!.nativeExecutionInput);
    if (!("runtimeContext" in prior)) throw new Error("Expected a start with a runtime context");
    const execution = parseNativeExecutionInput({
      schema: "paperclip.native-execution-input.v6", binding: { ...prior.binding, runId }, task: prior.task,
      provider: { kind: "openai_dot", model: null, binding: { companyId, agentId, bindingId, bindingGeneration: 1,
        acceptByUnixMs: Date.now() + 600_000, expiresAtUnixMs: Date.now() + 7_200_000 } },
      workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: sessionId, driverKind: "openai_dot_mcp", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      executionMode: "default", planningContext: null, completionContract: prior.completionContract,
      runtimeContext: prior.runtimeContext, interactionResponses: [], credentialBindings: [],
    });
    await db.insert(dotAgentBindings).values({ id: bindingId, companyId, agentId, operatorId: t.owner, status: "ready", readyAt: new Date() });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", nativeSessionId: sessionId, runnerInstanceId, driverKind: "openai_dot_mcp",
      contextSnapshot: { issueId, taskId: issueId }, responsibleUserId: t.owner, startedAt: new Date() });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "running",
      controllerGeneration: 1, leaseExpiresAt: new Date(Date.now() + 120_000) });
    const environmentRuntime = environmentRuntimeService(db, { pluginWorkerManager });
    const environment = (await environmentService(db).getById(environmentId))!;
    const { lease } = await environmentRuntime.acquireRunLease({ companyId, agentId, issueId, heartbeatRunId: runId,
      environment, persistedExecutionWorkspace: null, adapterType: "paperclip_runner" });
    const target = await resolveEnvironmentExecutionTarget({ db, companyId, environment, environmentRuntime,
      lease, leaseMetadata: lease.metadata, leaseId: lease.id, adapterType: "paperclip_runner" });
    if (target?.kind !== "remote" || target.transport !== "sandbox") throw new Error("Expected a sandbox");
    const backend = await createRunnerdBackend({ db, execution, runnerInstanceId, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerExecutionTarget: target });
    return (signal: AbortSignal) => backend.openSession({ identity: { companyId, agentId, issueId, runId, sessionId },
      workingDirectory: target.remoteCwd, signal });
  }

  boxIt.each([
    ["answered", "readable"], ["lost", "readable"],
    ["answered", "unreadable"], ["lost", "unreadable"],
    ["answered", "Stop"], ["lost", "Stop"],
  ] as const)("Dot: launch reply %s, mark %s", async (reply, scenario) => {
    const open = await dot();
    const stop = new AbortController();
    let launched = 0, looks = 0, cleanups = 0;
    t.provider.around = async (args, run) => {
      if (isLaunch(args)) {
        const result = await run();
        launched = Date.now();
        if (reply === "lost") throw unconfirmed();
        return result;
      }
      if (args[2] === mark) {
        looks++;
        if (scenario === "Stop" && looks === 3) stop.abort(new Error("native_session_cancelled"));
        if (scenario !== "readable") throw unconfirmed();
      }
      if (args[2] === cleanup) { cleanups++; throw unconfirmed(); }
      return run();
    };
    const opening = open(stop.signal);
    if (scenario === "readable") {
      const session = await opening;
      try {
        expect(t.livingRunners()).toBe(1);
        expect(cleanups).toBe(0);
      } finally { await session.close({ reason: "finished" }); }
    } else {
      await expect(opening).rejects.toThrow(reply === "lost" ? unconfirmed().message : "runner_remote_process_identity_unavailable_cleanup_failed");
      expect(stop.signal.aborted).toBe(scenario === "Stop");
      expect(cleanups).toBe(1);
      expect(Date.now() - launched).toBeLessThan(40_000);
    }
    console.info("Dot start", reply, scenario, { looks, cleanups, elapsedMs: Date.now() - launched });
    expect(launched).toBeGreaterThan(0);
    expect(looks).toBeGreaterThan(0);
  }, 90_000);
});
