import { randomUUID } from "node:crypto";
import { fork, type ChildProcess } from "node:child_process";
import { mkdir, readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import {
  completionContracts,
  environmentLeases,
  environments,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  type Db,
} from "@paperclipai/db";
import { afterEach, beforeAll, expect, it } from "vitest";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import {
  describeEmbeddedPostgres,
  nativeRestartFixture,
  waitForCondition,
} from "../../__tests__/helpers/native-restart.js";
import { resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { setStartupRecoveryPhase } from "../../startup-recovery-state.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { materializeAsset } from "./runtime-context.js";

const workerPath = fileURLToPath(new URL("../../__tests__/helpers/remote-graceful-drain-controller.test-worker.ts", import.meta.url));
const tsxLoaderPath = fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url));

interface WorkerSpec {
  runId: string;
  runnerInstanceId: string;
  environmentId: string;
  leaseId: string;
  providerLeaseId: string;
  remoteCwd: string;
  root: string;
  callLogPath: string;
  transcriptPath: string;
  execution: unknown;
}

interface WorkerHandle {
  child: ChildProcess;
  messages: Array<Record<string, unknown>>;
  stderr: string[];
  waitForMessage: (predicate: (message: Record<string, unknown>) => boolean, timeoutMs?: number, label?: string) => Promise<Record<string, unknown>>;
  waitForExit: (timeoutMs?: number) => Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  send: (input: Record<string, unknown>) => void;
  stop: () => Promise<void>;
}

function startWorker(label: string, env: NodeJS.ProcessEnv): WorkerHandle {
  const child = fork(workerPath, [], {
    execArgv: ["--import", tsxLoaderPath],
    env,
    stdio: ["ignore", "pipe", "pipe", "ipc"],
  });
  const messages: Array<Record<string, unknown>> = [];
  const stderr: string[] = [];
  const waiters: Array<{
    predicate: (message: Record<string, unknown>) => boolean;
    resolve: (message: Record<string, unknown>) => void;
    reject: (error: Error) => void;
    timer: ReturnType<typeof setTimeout>;
  }> = [];
  let exit: { code: number | null; signal: NodeJS.Signals | null } | null = null;
  const exitWaiters: Array<(value: { code: number | null; signal: NodeJS.Signals | null }) => void> = [];
  child.stdout?.on("data", chunk => {
    for (const line of String(chunk).split("\n")) {
      if (!line.trim()) continue;
      stderr.push(`[${label}:out] ${line}`);
    }
  });
  child.stderr?.on("data", chunk => {
    for (const line of String(chunk).split("\n")) {
      if (!line.trim()) continue;
      stderr.push(`[${label}:err] ${line}`);
    }
  });
  child.on("message", raw => {
    const message = (raw && typeof raw === "object" ? raw : { value: raw }) as Record<string, unknown>;
    messages.push(message);
    for (const waiter of [...waiters]) {
      if (!waiter.predicate(message)) continue;
      clearTimeout(waiter.timer);
      waiters.splice(waiters.indexOf(waiter), 1);
      waiter.resolve(message);
    }
  });
  const recordExit = (code: number | null, signal: NodeJS.Signals | null) => {
    if (exit) return;
    exit = { code, signal };
    for (const waiter of exitWaiters.splice(0)) waiter(exit);
  };
  child.on("exit", (code, signal) => recordExit(code, signal));
  child.on("error", error => {
    stderr.push(`[${label}:error] ${error.stack ?? String(error)}`);
    recordExit(1, null);
  });
  const stop = async () => {
    if (exit) return;
    child.kill("SIGKILL");
    await new Promise<void>(resolveStop => {
      const timer = setTimeout(resolveStop, 2_000);
      exitWaiters.push(() => { clearTimeout(timer); resolveStop(); });
    });
  };
  return {
    child,
    messages,
    stderr,
    waitForMessage: (predicate, timeoutMs = 20_000, timeoutLabel = label) => new Promise((resolveMessage, reject) => {
      const existing = messages.find(predicate);
      if (existing) return resolveMessage(existing);
      const timer = setTimeout(() => {
        waiters.splice(waiters.findIndex(waiter => waiter.timer === timer), 1);
        reject(new Error(`Timed out waiting for ${timeoutLabel}. messages=${JSON.stringify(messages)} stderr=${stderr.join("\n")}`));
      }, timeoutMs);
      waiters.push({ predicate, resolve: resolveMessage, reject, timer });
    }),
    waitForExit: (timeoutMs = 20_000) => exit
      ? Promise.resolve(exit)
      : new Promise((resolveExit, reject) => {
          const timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label} exit. stderr=${stderr.join("\n")}`)), timeoutMs);
          exitWaiters.push(value => { clearTimeout(timer); resolveExit(value); });
        }),
    send: input => child.send(input),
    stop,
  };
}

describeEmbeddedPostgres("remote run retaken by live peer after controller SIGTERM (fork)", () => {
  const environment = nativeRestartFixture();
  const { seedRun } = environment;
  let runtimeRoot: string;
  let paperclipHome: string;
  let companyId: string;
  let agentId: string;
  const workers: WorkerHandle[] = [];

  beforeAll(() => {
    ({ runtimeRoot, paperclipHome, companyId, agentId } = environment.current);
  });

  afterEach(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
    resetProcessRunAdmissionForTests();
    setStartupRecoveryPhase("ready");
  });

  async function buildExecution(input: {
    db: Db;
    issueId: string;
    runId: string;
    leaseId: string;
    normalizedSessionId: string;
    cwd: string;
  }) {
    const [issue] = await input.db.select().from(issues).where(eq(issues.id, input.issueId));
    const [contract] = await input.db.select().from(completionContracts).where(eq(completionContracts.issueId, input.issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([
      { path: "AGENTS.md", mode: 0o444, content: Buffer.from("Keep remote run history across controller stop.\n") },
    ]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const built = buildNativeExecutionInput({
      companyId,
      runId: input.runId,
      agentId,
      issue: {
        id: issue!.id,
        identifier: issue!.identifier ?? "STOP-1",
        title: issue!.title,
        description: issue!.description,
        workMode: "standard",
      },
      taskPrompt: "Reply before and after the controller stops.",
      workspace: { id: input.leaseId, cwd: input.cwd, repoUrl: null, repoRef: null, branchName: null },
      provider: "codex",
      normalizedSessionId: input.normalizedSessionId,
      completionContract: {
        id: contract!.id,
        sha256: contract!.canonicalSha256,
        schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
      },
      runtimeContext,
    });
    return {
      ...built,
      session: {
        ...built.session,
        lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 300_000 },
      },
    };
  }

  async function seedRemoteRun(label: string) {
    const fixture = await seedRun(label);
    const { db, issueId, runId, native } = fixture;
    const normalizedSessionId = native.normalizedSessionId;
    const runnerInstanceId = native.runnerInstanceId;
    const root = resolve(runtimeRoot, `remote-${label.toLowerCase().replaceAll(/[^a-z0-9]/g, "-")}-${runId.slice(0, 8)}`);
    await mkdir(root, { recursive: true });
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const providerLeaseId = `fixture-box-${randomUUID().slice(0, 8)}`;
    const execution = await buildExecution({ db, issueId, runId, leaseId, normalizedSessionId, cwd: root });
    await db.insert(environments).values({
      id: environmentId,
      name: `Remote ${label}`,
      driver: "sandbox",
    });
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      heartbeatRunId: runId,
      issueId,
      status: "active",
      provider: "fixture",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd: root },
    });
    await db.update(heartbeatRuns).set({
      driverKind: "codex_app_server",
      nativeSessionId: normalizedSessionId,
      runnerInstanceId,
      sessionIdBefore: null,
      sessionIdAfter: null,
      processHostHash: "remote",
      runnerProfileJson: {
        ...(fixture.preparedProfile as Record<string, unknown>),
        nativeExecutionInput: execution,
        environmentLeaseId: leaseId,
        nativePreparationFencingVersion: 1,
      },
    }).where(eq(heartbeatRuns.id, runId));
    const callLogPath = resolve(root, "provider-calls.jsonl");
    const transcriptPath = resolve(root, "provider-transcript.json");
    const spec: WorkerSpec = {
      runId,
      runnerInstanceId,
      environmentId,
      leaseId,
      providerLeaseId,
      remoteCwd: root,
      root,
      callLogPath,
      transcriptPath,
      execution,
    };
    return { db, issueId, runId, normalizedSessionId, runnerInstanceId, root, callLogPath, transcriptPath, spec };
  }

  function workerEnv() {
    return {
      ...process.env,
      PAPERCLIP_HOME: paperclipHome,
    };
  }

  async function readCallLog(path: string) {
    const raw = await readFile(path, "utf8").catch(() => "");
    return raw.split("\n").filter(Boolean).map(line => JSON.parse(line) as Record<string, unknown>);
  }

  async function eventRows(db: Db, runId: string) {
    return db.select().from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, runId))
      .orderBy(heartbeatRunEvents.seq);
  }

  async function runStoppedScenario(label: string) {
    const seeded = await seedRemoteRun(label);
    const { db, runId, normalizedSessionId, root, callLogPath, transcriptPath, spec } = seeded;

    const controllerA = startWorker("A", workerEnv());
    workers.push(controllerA);
    await controllerA.waitForMessage(message => message.phase === "ready", 15_000, "A ready");
    controllerA.send({ connectionString: environment.current.temporary.connectionString, mode: "mid-turn", label: "A", spec });

    await waitForCondition("pre-stop run history in Postgres", async () => {
      const failed = controllerA.messages.find(message => message.phase === "error" || message.phase === "execute-error" || message.phase === "shutdown-error");
      if (failed) throw new Error(`worker A failed: ${JSON.stringify(failed)}\n${JSON.stringify(controllerA.messages)}\n${controllerA.stderr.join("\n")}\n${await readFile(callLogPath, "utf8").catch(() => "")}`);
      const rows = await eventRows(db, runId);
      return rows.some(row => row.eventType === "item.completed"
        && JSON.stringify(row.payload).includes("before-stop-history"));
    }, 20_000);
    await waitForCondition("pre-stop provider call log", async () => {
      const calls = await readCallLog(callLogPath);
      return calls.some(call => call.kind === "provider-call" && call.label === "A" && call.method === "turn/start");
    }, 20_000);

    const preStopRows = await eventRows(db, runId);
    const preStopMaxSeq = Math.max(...preStopRows.map(row => row.seq));
    expect(preStopRows.some(row => JSON.stringify(row.payload).includes("before-stop-history"))).toBe(true);

    const stoppedAt = Date.now();
    controllerA.child.kill("SIGTERM");
    const shutdownMessage = await controllerA.waitForMessage(message => message.phase === "shutdown-complete" || message.phase === "shutdown-error", 16_000, "A shutdown");
    expect(shutdownMessage.phase).toBe("shutdown-complete");
    const aExit = await controllerA.waitForExit(16_000);
    const stopElapsedMs = Date.now() - stoppedAt;
    expect(aExit.signal).toBeNull();
    expect(aExit.code).toBe(0);
    expect(stopElapsedMs).toBeLessThan(15_000);
    const drained = shutdownMessage.drained as { restartSuspendedRunIds?: string[]; interruptedRunIds?: string[] };
    expect(drained.restartSuspendedRunIds ?? drained.interruptedRunIds ?? []).toContain(runId);

    const controllerB = startWorker("B", workerEnv());
    workers.push(controllerB);
    await controllerB.waitForMessage(message => message.phase === "ready", 15_000, "B ready");
    const resumeStartedAt = Date.now();
    controllerB.send({
      connectionString: environment.current.temporary.connectionString,
      mode: "resume",
      label: "B",
      beforeResumeMaxSeq: preStopMaxSeq,
      spec,
    });
    let bResult: Record<string, unknown>;
    try {
      bResult = await controllerB.waitForMessage(message => message.phase === "result" || message.phase === "error", 25_000, "B result");
    } catch (error) {
      throw new Error(`${String(error)}\nB calls=${await readFile(callLogPath, "utf8").catch(() => "")}`);
    }
    expect(bResult.phase, JSON.stringify(bResult) + controllerB.stderr.join("\n")).toBe("result");
    const bExit = await controllerB.waitForExit(25_000);
    expect(bExit.code).toBe(0);
    const peerElapsedMs = Date.now() - resumeStartedAt;
    expect(peerElapsedMs).toBeLessThan(15_000);

    const bRun = bResult.result as Record<string, unknown>;
    expect(bRun.exitCode).toBe(0);
    expect(bRun.sessionId).toBe(normalizedSessionId);
    expect(typeof bRun.claimKind).toBe("string");

    const afterRows = await eventRows(db, runId);
    for (const row of preStopRows) {
      const same = afterRows.find(candidate => candidate.seq === row.seq);
      expect(same, `pre-stop event seq ${row.seq} must survive the stop`).toBeTruthy();
      expect(same!.eventType).toBe(row.eventType);
      expect(same!.payload).toEqual(row.payload);
    }
    const postRows = afterRows.filter(row => row.seq > preStopMaxSeq);
    expect(postRows.length).toBeGreaterThan(0);
    expect(postRows[0]!.seq).toBe(preStopMaxSeq + 1);
    for (let index = preStopRows.length; index < afterRows.length; index++) {
      if (index === 0) continue;
      expect(afterRows[index]!.seq, `run event sequence gap at index ${index}`).toBe(afterRows[index - 1]!.seq + 1);
    }
    expect(afterRows.some(row => JSON.stringify(row.payload).includes("after-stop-history"))).toBe(true);

    const calls = await readCallLog(callLogPath);
    const threadStarts = calls.filter(call => call.kind === "provider-call" && call.method === "thread/start");
    const threadResumes = calls.filter(call => call.kind === "provider-call" && call.method === "thread/resume");
    expect(threadStarts).toHaveLength(1);
    expect(threadStarts[0]!.label).toBe("A");
    expect(threadResumes.some(call => call.label === "B")).toBe(true);
    expect(calls.some(call => call.label === "B" && call.method === "thread/start")).toBe(false);

    const transcript = JSON.parse(await readFile(transcriptPath, "utf8")) as { messages: string[] };
    expect(transcript.messages).toEqual(["before-stop-history", "after-stop-history"]);

    const [runRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(runRow?.nativeSessionId).toBe(normalizedSessionId);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(coordinator?.failureDetail?.waitingForOwner ?? null).toBeNull();
    const recoveryHistory = (coordinator?.recoveryHistory ?? []) as Array<Record<string, unknown>>;
    for (const entry of recoveryHistory) {
      const evidence = entry.evidence as Record<string, unknown> | undefined;
      const wait = (evidence?.waitingForOwner ?? entry.waitingForOwner) as { since?: string } | undefined;
      if (wait?.since) {
        const waitedMs = Date.now() - Date.parse(wait.since);
        expect(waitedMs).toBeLessThan(15_000);
      }
    }
    const results = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId));
    expect(results).toHaveLength(1);

    return {
      normalizedSessionId,
      providerCalls: calls.filter(call => call.kind === "provider-call"),
      exitCode: bRun.exitCode,
      terminal: bRun.terminal,
      transcriptMessages: transcript.messages,
      eventCount: afterRows.length,
      finalizationPhase: coordinator?.phase,
    };
  }

  async function runControlScenario(label: string) {
    const seeded = await seedRemoteRun(label);
    const { db, runId, normalizedSessionId, callLogPath, transcriptPath, spec } = seeded;
    const controllerA = startWorker("A", workerEnv());
    workers.push(controllerA);
    await controllerA.waitForMessage(message => message.phase === "ready", 15_000, "control A ready");
    const startedAt = Date.now();
    controllerA.send({
      connectionString: environment.current.temporary.connectionString,
      mode: "control",
      label: "A",
      spec,
    });
    const resultMessage = await controllerA.waitForMessage(message => message.phase === "result" || message.phase === "error", 25_000, "control A result");
    expect(resultMessage.phase, `${JSON.stringify(resultMessage)}\n${controllerA.stderr.join("\n")}\n${await readFile(callLogPath, "utf8").catch(() => "")}`).toBe("result");
    const exit = await controllerA.waitForExit(25_000);
    expect(exit.code).toBe(0);
    expect(Date.now() - startedAt).toBeLessThan(15_000);
    const result = resultMessage.result as Record<string, unknown>;
    expect(result.exitCode).toBe(0);
    expect(result.sessionId).toBe(normalizedSessionId);

    const calls = await readCallLog(callLogPath);
    const threadStarts = calls.filter(call => call.kind === "provider-call" && call.method === "thread/start");
    expect(threadStarts).toHaveLength(1);
    expect(calls.some(call => call.kind === "provider-call" && call.method === "thread/resume")).toBe(false);
    const transcript = JSON.parse(await readFile(transcriptPath, "utf8")) as { messages: string[] };
    expect(transcript.messages).toEqual(["before-stop-history", "after-stop-history"]);
    const rows = await eventRows(db, runId);
    expect(rows.filter((row, index) => index > 0 && row.seq !== rows[index - 1]!.seq + 1)).toEqual([]);
    const results = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId));
    expect(results).toHaveLength(1);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return {
      normalizedSessionId,
      providerCalls: calls.filter(call => call.kind === "provider-call"),
      exitCode: result.exitCode,
      terminal: result.terminal,
      transcriptMessages: transcript.messages,
      eventCount: rows.length,
      finalizationPhase: coordinator?.phase,
    };
  }

  it("a peer retakes a remote run in the same native session after controller A receives SIGTERM mid-turn, with no history lost", async () => {
    const stopped = await runStoppedScenario("STOP-MID-TURN");
    expect(stopped.terminal).toBeTruthy();
  }, 60_000);

  it("CONTROL: the same run on a controller that is not stopped ends the same way", async () => {
    const control = await runControlScenario("CONTROL");
    expect(control.terminal).toBeTruthy();
    expect(control.transcriptMessages).toEqual(["before-stop-history", "after-stop-history"]);
    expect(control.finalizationPhase).toBeTruthy();
  }, 60_000);
});
