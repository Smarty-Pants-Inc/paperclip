import { randomUUID } from "node:crypto";
import { execFileSync, fork, spawnSync, type ChildProcess } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import {
  completionContracts,
  environmentLeases,
  environments,
  executionWorkspaces,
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
  fakeCodexAppServer,
  nativeRestartFixture,
  realProcessIt,
  waitForCondition,
} from "../../__tests__/helpers/native-restart.js";
import { resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { setStartupRecoveryPhase } from "../../startup-recovery-state.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { materializeAsset } from "./runtime-context.js";
import { hasNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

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
  wrapperPath: string;
  providerStatePath: string;
  providerRequestLogPath: string;
  providerCallLogPath: string;
  plainProviderRequestLogPath: string;
  toolCallReleasePath: string;
  runnerPort: number;
  tlsKeyPath: string;
  tlsCertPath: string;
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
    waitForMessage: (predicate, timeoutMs = 30_000, timeoutLabel = label) => new Promise((resolveMessage, reject) => {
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

function freeLoopbackPort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (!address || typeof address === "string") return reject(new Error("No loopback port"));
      server.close(() => resolvePort(address.port));
    });
  });
}

function killRunProcesses(root: string) {
  const listing = spawnSync("ps", ["-eo", "pid=,pgid=,args="], { encoding: "utf8" });
  for (const line of (listing.stdout ?? "").split("\n")) {
    if (!line.includes(root)) continue;
    const match = /^\s*(\d+)\s+(\d+)\s+(.*)$/.exec(line);
    if (!match) continue;
    const pid = Number(match[1]);
    const pgid = Number(match[2]);
    if (!pid || pid === process.pid) continue;
    try { process.kill(-pgid, "SIGKILL"); } catch { /* group already gone */ }
    try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
  }
}

function codexWrapperScript(input: {
  statePath: string;
  requestLogPath: string;
  providerCallLogPath: string;
  resultPath: string;
  fakeCodexPath: string;
  toolCallReleasePath: string | null;
}) {
  return `#!/usr/bin/env node
const { spawn } = require("node:child_process");
const fs = require("node:fs");
if (process.argv.includes("--version")) {
  process.stdout.write("codex-cli 0.42.0\\n");
  process.exit(0);
}
const statePath = ${JSON.stringify(input.statePath)};
const requestLogPath = ${JSON.stringify(input.requestLogPath)};
const providerCallLogPath = ${JSON.stringify(input.providerCallLogPath)};
const resultPath = ${JSON.stringify(input.resultPath)};
const fakeCodexPath = ${JSON.stringify(input.fakeCodexPath)};
const log = entry => {
  fs.appendFileSync(requestLogPath, JSON.stringify({ ...entry, at: Date.now(), pid: process.pid }) + "\\n");
};
const toolCallReleasePath = ${JSON.stringify(input.toolCallReleasePath)};
const child = spawn(fakeCodexPath, [
  "--state-file", statePath,
  "--call-log", providerCallLogPath,
  "--durable-turn-ids",
  "--emit-tool-call",
], { stdio: ["pipe", "pipe", "pipe"], env: process.env });
const deferredToolCalls = [];
let releaseTimer = null;
function emitToolCall(message) {
  log({ kind: "tool-call-rewritten", from: message.params.tool, to: "paperclip_finish" });
  sendToRunner({
    ...message,
    params: {
      ...message.params,
      tool: "paperclip_finish",
      callId: message.params.callId || "terminal-result-call",
      arguments: JSON.parse(fs.readFileSync(resultPath, "utf8")),
    },
  });
}
function releaseDeferredToolCalls() {
  if (releaseTimer) { clearInterval(releaseTimer); releaseTimer = null; }
  for (const message of deferredToolCalls.splice(0)) emitToolCall(message);
}
child.stderr.on("data", chunk => process.stderr.write(chunk));
const sendToChild = message => child.stdin.write(JSON.stringify(message) + "\\n");
const sendToRunner = message => process.stdout.write(JSON.stringify(message) + "\\n");
function handleRunnerMessage(message) {
  if (message.method === "thread/resume") {
    let saved = null;
    try { saved = JSON.parse(fs.readFileSync(statePath, "utf8")); } catch { /* missing state */ }
    const requested = message.params && message.params.threadId;
    const expected = saved && typeof saved.threadId === "string" ? saved.threadId : null;
    if (!expected || requested !== expected) {
      log({ kind: "refused-resume", method: message.method, threadId: requested, expectedThreadId: expected });
      sendToRunner({ jsonrpc: "2.0", id: message.id, error: { code: -32602, message: "no rollout found for thread id " + String(requested) } });
      return;
    }
    log({ kind: "provider-request", method: message.method, threadId: requested, accepted: true });
    sendToChild(message);
    return;
  }
  if (message.method === "initialize" || message.method === "thread/start" || message.method === "turn/start" || message.method === "thread/read") {
    log({ kind: "provider-request", method: message.method, threadId: message.params && message.params.threadId, turnId: message.params && message.params.turnId });
  }
  if (message.id === "tool-request-1" && message.method === undefined) {
    log({ kind: "finish-result", success: Boolean(message.result && message.result.success) });
    if (message.error) { sendToChild(message); return; }
    sendToChild({
      jsonrpc: "2.0",
      id: message.id,
      result: {
        success: true,
        contentItems: [{ type: "inputText", text: JSON.stringify({ ok: true, task: { id: "task-1" } }) }],
      },
    });
    return;
  }
  sendToChild(message);
}
let runnerBuffer = "";
process.stdin.on("data", chunk => {
  runnerBuffer += chunk;
  let index;
  while ((index = runnerBuffer.indexOf("\\n")) >= 0) {
    const line = runnerBuffer.slice(0, index);
    runnerBuffer = runnerBuffer.slice(index + 1);
    if (!line.trim()) continue;
    let message;
    try { message = JSON.parse(line); } catch { continue; }
    handleRunnerMessage(message);
  }
});
let childBuffer = "";
child.stdout.on("data", chunk => {
  childBuffer += chunk;
  let index;
  while ((index = childBuffer.indexOf("\\n")) >= 0) {
    const line = childBuffer.slice(0, index);
    childBuffer = childBuffer.slice(index + 1);
    if (!line.trim()) continue;
    let message;
    try { message = JSON.parse(line); } catch { continue; }
    if (message.method === "item/tool/call" && message.params && message.params.tool !== "paperclip_finish") {
      if (toolCallReleasePath && !fs.existsSync(toolCallReleasePath)) {
        log({ kind: "tool-call-deferred", path: toolCallReleasePath });
        deferredToolCalls.push(message);
        if (!releaseTimer) {
          releaseTimer = setInterval(() => {
            if (fs.existsSync(toolCallReleasePath)) releaseDeferredToolCalls();
          }, 25);
        }
        continue;
      }
      emitToolCall(message);
      continue;
    }
    if (message.method === "item/completed") log({ kind: "provider-item", text: message.params && message.params.item && message.params.item.text });
    sendToRunner(message);
  }
});
child.on("exit", (code, signal) => {
  log({ kind: "provider-exit", code, signal });
  process.exit(code === null ? 0 : code);
});
`;
}

describeEmbeddedPostgres("remote run retaken by live peer after controller SIGTERM (fork)", () => {
  const environment = nativeRestartFixture();
  const { seedRun } = environment;
  let runtimeRoot: string;
  let paperclipHome: string;
  let companyId: string;
  let agentId: string;
  let tlsKeyPath: string;
  let tlsCertPath: string;
  const workers: WorkerHandle[] = [];
  const runRoots: string[] = [];

  beforeAll(async () => {
    ({ runtimeRoot, paperclipHome, companyId, agentId } = environment.current);
    tlsKeyPath = resolve(runtimeRoot, "runner-test.key");
    tlsCertPath = resolve(runtimeRoot, "runner-test.crt");
    execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", tlsKeyPath, "-out", tlsCertPath,
      "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  });

  afterEach(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
    for (const root of runRoots.splice(0)) {
      killRunProcesses(root);
      spawnSync("chmod", ["-R", "u+w", root], { stdio: "ignore" });
    }
    resetProcessRunAdmissionForTests();
    setStartupRecoveryPhase("ready");
  });

  async function buildExecution(input: {
    db: Db;
    issueId: string;
    runId: string;
    workspaceId: string;
    leaseId: string;
    normalizedSessionId: string;
    workspaceCwd: string;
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
      workspace: { id: input.workspaceId, cwd: input.workspaceCwd, repoUrl: null, repoRef: null, branchName: null },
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
    const slug = label.toLowerCase().replaceAll(/[^a-z0-9]/g, "-");
    const root = resolve(runtimeRoot, `remote-${slug}-${runId.slice(0, 8)}`);
    const workspaceCwd = resolve(root, "workspace");
    const remoteCwd = resolve(workspaceCwd, "box");
    const fixtures = resolve(root, "fixtures");
    await mkdir(remoteCwd, { recursive: true });
    await mkdir(fixtures, { recursive: true });
    runRoots.push(root);
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const workspaceId = randomUUID();
    const providerLeaseId = `fixture-box-${randomUUID().slice(0, 8)}`;
    const runnerPort = await freeLoopbackPort();
    const providerStatePath = resolve(fixtures, "provider-state.json");
    const providerRequestLogPath = resolve(fixtures, "provider-requests.jsonl");
    const providerCallLogPath = resolve(fixtures, "provider-calls.jsonl");
    const wrapperPath = resolve(fixtures, `codex-wrapper-${runId.slice(0, 8)}.cjs`);
    const resultPath = resolve(fixtures, "result.json");
    const toolCallReleasePath = resolve(fixtures, "release-tool-call");
    const holdFirstTurn = label.toUpperCase().includes("STOP");
    const execution = await buildExecution({
      db, issueId, runId, workspaceId, leaseId, normalizedSessionId, workspaceCwd,
    });
    const contract = execution.completionContract.contract as {
      revision: string;
      criteria: Array<{ id: string }>;
    };
    await writeFile(resultPath, JSON.stringify({
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "done",
      summary: "Finished the remote turn after the handover.",
      completionClaim: {
        contractRevision: contract.revision,
        objectiveSatisfied: true,
        criteria: contract.criteria.map(criterion => ({
          criterionId: criterion.id,
          status: "satisfied",
          evidenceRefs: ["event:remote-handover"],
        })),
        remainingWork: [],
      },
      evidence: [{ ref: "event:remote-handover" }],
      verification: [{ commandOrCheck: "the peer controller resumed the exact provider thread", status: "passed" }],
      attentionRequests: [],
      artifacts: [],
    }));
    await writeFile(wrapperPath, codexWrapperScript({
      statePath: providerStatePath,
      requestLogPath: providerRequestLogPath,
      providerCallLogPath,
      resultPath,
      fakeCodexPath: fakeCodexAppServer,
      toolCallReleasePath: holdFirstTurn ? toolCallReleasePath : null,
    }), { mode: 0o755 });
    await db.insert(environments).values({
      id: environmentId,
      name: `Remote ${label}`,
      driver: "sandbox",
    });
    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      sourceIssueId: issueId,
      mode: "isolated_workspace",
      strategyType: "git_worktree",
      name: `Remote ${label}`,
      providerType: "cloud_sandbox",
      metadata: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1",
          epoch: 1,
          snapshotId: null,
          source: { kind: "empty" },
          location: { environmentId, leaseId, providerLeaseId, remoteCwd },
          writerRunId: runId,
          dirty: false,
        },
      },
    });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      executionWorkspaceId: workspaceId,
      heartbeatRunId: runId,
      issueId,
      status: "active",
      provider: "sandbox-fixture",
      providerLeaseId,
      leasePolicy: "reuse_by_environment",
      metadata: { remoteCwd, agentId, provider: "sandbox-fixture" },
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
        remoteWorkspace: {
          schema: "paperclip.remote-workspace-run.v1",
          workspaceId,
          leaseId,
          providerLeaseId,
          remoteCwd,
          epoch: 1,
          state: "prepared",
          snapshotId: null,
        },
      },
    }).where(eq(heartbeatRuns.id, runId));
    const callLogPath = resolve(root, "worker-calls.jsonl");
    const plainProviderRequestLogPath = resolve(root, "plain-provider-requests.log");
    const spec: WorkerSpec = {
      runId,
      runnerInstanceId,
      environmentId,
      leaseId,
      providerLeaseId,
      remoteCwd,
      root,
      callLogPath,
      wrapperPath,
      providerStatePath,
      providerRequestLogPath,
      providerCallLogPath,
      plainProviderRequestLogPath,
      toolCallReleasePath,
      runnerPort,
      tlsKeyPath,
      tlsCertPath,
      execution,
    };
    return {
      db, issueId, runId, normalizedSessionId, runnerInstanceId, workspaceId, leaseId, providerLeaseId,
      root, remoteCwd, providerStatePath, providerRequestLogPath, toolCallReleasePath, spec,
    };
  }

  function workerEnv() {
    return {
      ...process.env,
      PAPERCLIP_HOME: paperclipHome,
      PAPERCLIP_CROSS_PROCESS_WORK: "true",
    };
  }

  async function readRequestLog(path: string) {
    const raw = await readFile(path, "utf8").catch(() => "");
    return raw.split("\n").filter(Boolean).map(line => JSON.parse(line) as Record<string, unknown>);
  }

  async function eventRows(db: Db, runId: string) {
    return db.select().from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, runId))
      .orderBy(heartbeatRunEvents.seq);
  }

  realProcessIt("a live peer retakes a remote run on the exact thread after controller A receives SIGTERM mid-turn", async () => {
    const seeded = await seedRemoteRun("STOP-MID-TURN");
    const { db, issueId, runId, normalizedSessionId, spec, providerStatePath, providerRequestLogPath, toolCallReleasePath } = seeded;

    const controllerA = startWorker("A", workerEnv());
    workers.push(controllerA);
    await controllerA.waitForMessage(message => message.phase === "ready", 30_000, "A ready");
    controllerA.send({
      connectionString: environment.current.temporary.connectionString,
      mode: "mid-turn",
      label: "A",
      spec,
    });
    await controllerA.waitForMessage(message => message.phase === "started", 10_000, "A started");
    await waitForCondition("A provider thread and active turn", async () => {
      const failed = controllerA.messages.find(message => message.phase === "error" || message.phase === "execute-error" || message.phase === "shutdown-error");
      if (failed) {
        throw new Error(`worker A failed: ${JSON.stringify(failed)}\n${JSON.stringify(controllerA.messages)}\n${controllerA.stderr.join("\n")}`);
      }
      const raw = await readFile(providerStatePath, "utf8").catch(() => "");
      if (!raw) return false;
      const state = JSON.parse(raw) as { threadId?: string; activeTurnId?: string; nextTurn?: number };
      return typeof state.threadId === "string" && state.threadId.length > 0
        && typeof state.activeTurnId === "string" && state.activeTurnId.length > 0
        && state.nextTurn === 1;
    }, 25_000);
    const providerState = JSON.parse(await readFile(providerStatePath, "utf8")) as { threadId: string; activeTurnId: string };
    const aThreadId = providerState.threadId;
    expect(aThreadId.length).toBeGreaterThan(0);
    await waitForCondition("A checkpoint and provider evidence in Postgres", async () => {
      const requests = await readRequestLog(providerRequestLogPath);
      const hasStart = requests.some(entry => entry.kind === "provider-request" && entry.method === "thread/start");
      const hasTurn = requests.some(entry => entry.kind === "provider-request" && entry.method === "turn/start");
      const checkpoint = await hasNativeRunnerCheckpoint(db, {
        companyId,
        issueId,
        runId,
      });
      const rows = await eventRows(db, runId);
      return hasStart && hasTurn && checkpoint && rows.length > 0;
    }, 25_000);

    const preStopRows = await eventRows(db, runId);
    const preStopMaxSeq = Math.max(...preStopRows.map(row => row.seq));
    expect(preStopRows.length).toBeGreaterThan(0);

    // B is alive before A stops. It watches A's run lease and waits for the real hand-over notification.
    const controllerB = startWorker("B", workerEnv());
    workers.push(controllerB);
    await controllerB.waitForMessage(message => message.phase === "ready", 30_000, "B loaded");
    controllerB.send({
      connectionString: environment.current.temporary.connectionString,
      mode: "resume",
      label: "B",
      spec,
    });
    await controllerB.waitForMessage(message => message.phase === "ready" && message.watching === true, 15_000, "B watching");

    const stoppedAt = Date.now();
    controllerA.child.kill("SIGTERM");
    const shutdownMessage = await controllerA.waitForMessage(message => message.phase === "shutdown-complete" || message.phase === "shutdown-error", 20_000, "A shutdown");
    expect(shutdownMessage.phase, JSON.stringify(shutdownMessage) + controllerA.stderr.join("\n")).toBe("shutdown-complete");
    const aExit = await controllerA.waitForExit(20_000);
    const stopElapsedMs = Date.now() - stoppedAt;
    expect(aExit.signal).toBeNull();
    expect(aExit.code).toBe(0);
    expect(stopElapsedMs).toBeLessThan(18_000);
    const drained = shutdownMessage.drained as { restartSuspendedRunIds?: string[]; interruptedRunIds?: string[] };
    expect(drained.restartSuspendedRunIds ?? drained.interruptedRunIds ?? []).toContain(runId);

    await controllerB.waitForMessage(message =>
      message.phase === "resume-claimed"
      || (message.phase === "log" && typeof message.entry === "object" && JSON.stringify(message.entry).includes("session.reconciled")),
      20_000, "B attach or claim");
    await controllerB.waitForMessage(message =>
      message.phase === "log" && typeof message.entry === "object" && JSON.stringify(message.entry).includes("session.reconciled"),
      20_000, "B attached resumed session");
    await writeFile(toolCallReleasePath, "release");
    let bResult: Record<string, unknown>;
    try {
      bResult = await controllerB.waitForMessage(message => message.phase === "result" || message.phase === "error", 40_000, "B result");
    } catch (error) {
      const providerRequests = await readRequestLog(providerRequestLogPath).catch(() => []);
      throw new Error(`${String(error)}\nB calls=${JSON.stringify(controllerB.messages.map(message => message.phase === "log" ? { phase: "log", kind: (message.entry as Record<string, unknown> | undefined)?.kind, entry: String(JSON.stringify(message.entry)).slice(0, 700) } : message))}\nproviderRequests=${JSON.stringify(providerRequests)}`);
    }
    expect(bResult.phase, `${JSON.stringify(bResult)}\n${controllerB.stderr.join("\n")}`).toBe("result");
    const bExit = await controllerB.waitForExit(20_000);
    expect(bExit.code).toBe(0);
    const claimMessage = controllerB.messages.find(message => message.phase === "resume-claimed");
    expect(claimMessage?.claimKind, JSON.stringify(controllerB.messages)).toBe("reattach_remote_runner");

    const bRun = bResult.result as Record<string, unknown>;
    expect(bRun.exitCode).toBe(0);
    expect(bRun.sessionId).toBe(normalizedSessionId);
    expect(bRun.claimKind).toBe("reattach_remote_runner");

    const afterRows = await eventRows(db, runId);
    for (const row of preStopRows) {
      const same = afterRows.find(candidate => candidate.seq === row.seq);
      expect(same, `pre-stop event seq ${row.seq} must survive the stop`).toBeTruthy();
      expect(same!.eventType).toBe(row.eventType);
      expect(same!.payload).toEqual(row.payload);
    }
    const postRows = afterRows.filter(row => row.seq > preStopMaxSeq);
    expect(postRows.length).toBeGreaterThan(0);
    for (let index = preStopRows.length; index < afterRows.length; index++) {
      if (index === 0) continue;
      expect(afterRows[index]!.seq, `run event sequence gap at index ${index}`).toBe(afterRows[index - 1]!.seq + 1);
    }

    // The live peerd retains the provider process and thread across the controller hand-over. B attaches
    // to that runner rather than opening a new provider session: the resumed session event must name A's
    // exact provider thread, and no thread/start may follow the SIGTERM. Any cold resume the runner does
    // send goes through the wrapper, which refuses a thread/resume for any id but A's.
    const cpPayload = (row: { payload?: unknown } | undefined) =>
      ((row?.payload as { prpEvent?: { payload?: Record<string, unknown> } } | undefined)?.prpEvent?.payload ?? {});
    const bResumed = postRows.find(row => row.eventType === "session.resumed");
    expect(bResumed, `post-stop events: ${postRows.map(row => row.eventType).join(", ")}`).toBeTruthy();
    expect(cpPayload(bResumed).driverSessionId).toBe(aThreadId);
    expect(postRows.some(row => row.eventType === "session.started")).toBe(false);
    expect(preStopRows.some(row => row.eventType === "session.started"
      && cpPayload(row).driverSessionId === aThreadId)).toBe(true);

    const requests = await readRequestLog(providerRequestLogPath);
    const threadStarts = requests.filter(entry => entry.kind === "provider-request" && entry.method === "thread/start");
    const acceptedResumes = requests.filter(entry => entry.kind === "provider-request" && entry.method === "thread/resume" && entry.accepted === true);
    const refusedResumes = requests.filter(entry => entry.kind === "refused-resume");
    expect(threadStarts).toHaveLength(1);
    for (const resume of acceptedResumes) expect(resume.threadId).toBe(aThreadId);
    expect(refusedResumes).toEqual([]);
    expect(requests.some(entry => entry.kind === "provider-request" && entry.method === "thread/start" && typeof entry.at === "number" && entry.at > stoppedAt)).toBe(false);
    expect(requests.some(entry => entry.kind === "tool-call-rewritten" && entry.to === "paperclip_finish")).toBe(true);

    const [runRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(runRow?.nativeSessionId).toBe(normalizedSessionId);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(coordinator?.failureDetail?.waitingForOwner ?? null).toBeNull();
    const results = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId));
    expect(results).toHaveLength(1);
  }, 150_000);

  realProcessIt("CONTROL: the same remote run finishes without a controller stop", async () => {
    const seeded = await seedRemoteRun("CONTROL");
    const { db, runId, normalizedSessionId, spec, providerStatePath, providerRequestLogPath } = seeded;
    const controllerA = startWorker("A", workerEnv());
    workers.push(controllerA);
    await controllerA.waitForMessage(message => message.phase === "ready", 30_000, "control A ready");
    controllerA.send({
      connectionString: environment.current.temporary.connectionString,
      mode: "control",
      label: "A",
      spec,
    });
    const resultMessage = await controllerA.waitForMessage(message => message.phase === "result" || message.phase === "error", 40_000, "control A result");
    expect(resultMessage.phase, `${JSON.stringify(resultMessage)}\n${controllerA.stderr.join("\n")}`).toBe("result");
    const exit = await controllerA.waitForExit(20_000);
    expect(exit.code).toBe(0);
    const result = resultMessage.result as Record<string, unknown>;
    expect(result.exitCode).toBe(0);
    expect(result.sessionId).toBe(normalizedSessionId);

    const state = JSON.parse(await readFile(providerStatePath, "utf8")) as { threadId: string };
    const requests = await readRequestLog(providerRequestLogPath);
    const threadStarts = requests.filter(entry => entry.kind === "provider-request" && entry.method === "thread/start");
    expect(threadStarts).toHaveLength(1);
    expect(requests.some(entry => entry.kind === "provider-request" && entry.method === "thread/resume")).toBe(false);
    expect(state.threadId).toBeTruthy();
    const rows = await eventRows(db, runId);
    expect(rows.filter((row, index) => index > 0 && row.seq !== rows[index - 1]!.seq + 1)).toEqual([]);
    const results = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId));
    expect(results).toHaveLength(1);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(coordinator?.failureDetail?.waitingForOwner ?? null).toBeNull();
  }, 120_000);
});
