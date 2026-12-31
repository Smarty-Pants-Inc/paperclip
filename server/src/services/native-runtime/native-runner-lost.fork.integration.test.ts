// Fork: a sandbox loses its Runner in the middle of a turn, as when its memory runs out. Whatever goes on with the task is
// told so, with the tool call that was open and never its command: the same run's next turn, when Pi reports the turn as lost,
// and the next run, when the run fails. Real PostgreSQL, the real executor, a real runnerd over a TLS WebSocket that the test
// kills, its real replacement, and the real finalizer. The sandbox is a local folder, and the provider behind the Pi pack is
// the repository's deterministic protocol fixture. The same is shown for a turn that fails while its Runner lives: Pi itself ends,
// or Pi's driver fails the turn and names the reason.
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmod, cp, mkdir, readdir, readFile, stat, writeFile } from "node:fs/promises";
import https from "node:https";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, count, eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { createRunnerTestTlsTunnel } from "../../__tests__/helpers/docker-command-runner.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeContinuationPrompt } from "./native-continuation.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "./off-loop-file-work.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const COMMAND = "made-up-tool --made-up-argument=blue-heron-4417";
const burst = Array.from({ length: 512 }, (_, i) => ({
  method: "item/started", item: { id: `command-${i}`, type: "commandExecution", command: COMMAND, status: "inProgress" },
}));
/** What the provider leaves open when the Runner goes, or the turn it fails by itself. */
const OPEN = {
  command: [{ method: "item/started", item: { id: "command", type: "commandExecution", command: COMMAND, status: "inProgress" } }],
  "two tools": [{ method: "item/started", item: { id: "command", type: "commandExecution", command: COMMAND, status: "inProgress" } },
    { method: "item/started", item: { id: "report", type: "mcpToolCall", server: "made-up", tool: "read_report", status: "inProgress" } }],
  "two commands": [{ method: "item/started", item: { id: "command", type: "commandExecution", command: COMMAND, status: "inProgress" } },
    { method: "item/started", item: { id: "last", type: "commandExecution", command: "true", status: "inProgress" } }],
  // A provider can report a display title as the name of a built-in tool. One word of it looks like an identifier.
  "built-in tools": [{ method: "item/started", item: { id: "script", type: "builtinToolCall", tool: "codemode", status: "inProgress" } },
    { method: "item/started", item: { id: "titled", type: "builtinToolCall", tool: "blue-heron", status: "inProgress" } }],
  // The write stays open. Completing all 512 newer calls must not erase it.
  "oldest write": [
    { method: "item/started", item: { id: "write", type: "mcpToolCall", server: "made-up", tool: "write_report", status: "inProgress" } },
    ...burst,
    ...burst.map(({ item }) => ({ method: "item/completed", item: { ...item, status: "completed", exitCode: 0 } })),
  ],
  // One more than the observer follows.
  "very many": Array.from({ length: 513 }, (_, i) => ({ method: "item/started", item: { id: `command-${i}`, type: "commandExecution", command: COMMAND, status: "inProgress" } })),
  "free text": [{ method: "item/started", item: { id: "report", type: "mcpToolCall", server: "made-up", tool: COMMAND, status: "inProgress" } }],
  "no tool": [{ method: "item/started", item: { id: "ended", type: "commandExecution", command: COMMAND, status: "inProgress" } },
    { method: "item/completed", item: { id: "ended", type: "commandExecution", command: COMMAND, status: "completed", exitCode: 0 } }],
  "runner alive": [],
} as const;
/** How a turn fails with its Runner alive: the error Pi's driver gives it, or "exit": the program behind the driver ends with code 1 and prints nothing. */
const FAILS = {
  "no reason": null,
  "Pi ends": "exit",
  "Pi killed": "signal",
  "projection": { message: "Pi exited unexpectedly (1)" },
  "single word": { code: "pi_history_unverified", why: "whoami" },
  "Pi crashes": { message: "Pi exited unexpectedly (SIGSEGV)" },
  "handoff": { message: "Pi exited unexpectedly (SIGSEGV)" },
  "history late": { code: "pi_history_unverified", why: "seal_tool_call:deadline_7500ms", message: "The history store could not verify this Pi turn (why=seal_tool_call:deadline_7500ms). The local session was kept." },
  "other check": { code: "pi_history_unverified", why: "example_check:part" },
  "history without a reason": { code: "pi_history_unverified", message: "The history store could not verify this Pi turn. The local session was kept." },
  "free text": { code: "pi_history_unverified", why: `see ${COMMAND}`, message: `Pi exited unexpectedly (${COMMAND})` },
} as const;
const hash = (value: string) => createHash("sha256").update(value).digest("hex");

/** A Pi pack whose driver is the protocol fixture; it holds the turn, and its log names the Runner that started it. */
async function installPack(pack: string, workspace: string, variant: keyof typeof OPEN, reportsLostTurn: boolean, fails?: keyof typeof FAILS) {
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml", state = join(workspace, "provider.json");
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"), `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, readFileSync, writeFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const state = ${JSON.stringify(state)};
// A provider that died with the Runner keeps the conversation, but does not run its turn any more. Pi says which turn that was.
const saved = existsSync(state) ? JSON.parse(readFileSync(state, "utf8")) : null;
let lost = ${reportsLostTurn} ? saved?.activeTurnId ?? null : null;
if (saved) writeFileSync(state, JSON.stringify({ ...saved, activeTurnId: null }));
const reads = new Set();
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", state, "--hold-turn", "--durable-turn-ids"], { stdio: ["pipe", "pipe", "inherit"] });
const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
createInterface({ input: child.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (reads.delete(frame.id) && lost) frame.result = { thread: { id: saved.threadId, sessionId: "pi", status: { type: "idle" },
    turns: [{ id: lost, status: "failed", error: { code: "provider_turn_lost_on_restore", recoverable: true } }] } };
  send(frame);
  if (frame.method !== "turn/started") return;
  const { threadId, turn: { id: turnId } } = frame.params;
  for (const { method, item } of ${JSON.stringify(OPEN[variant])}) send({ method, params: { threadId, turnId, item: { ...item, id: item.id + "-" + process.pid } } });
  const fails = ${JSON.stringify(fails ? { how: FAILS[fails] } : null)};
  if (fails?.how === "exit" || fails?.how === "signal") {
    process.once("SIGUSR2", () => {
      child.kill("SIGKILL");
      if (fails.how === "signal") process.kill(process.pid, "SIGKILL");
      else process.exit(1);
    });
    writeFileSync(${JSON.stringify(join(workspace, "provider.pid"))}, String(process.pid));
  }
  else if (fails) send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "failed", error: fails.how } } });
  writeFileSync(${JSON.stringify(join(workspace, "runner.pid"))}, String(process.ppid));
});
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "thread/read") reads.add(id);
  if (method === "turn/start") { lost = null; appendFileSync(${JSON.stringify(join(workspace, "turns.jsonl"))}, JSON.stringify(params.input) + "\\n"); }
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`, { mode: 0o755 });
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const distDigest = await sha256DirectoryTreeStreamed(join(pack, "dist"), path => new Error(path));
  const dist = { path: "dist", sha256: distDigest };
  const payload = { target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { runtime: dist, resources: dist }, distDigest,
    artifacts: { nodeCommand: await artifact(nodePath), productionLock: await artifact(lock) } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` }));
}

/** The TLS endpoint a sandbox provider publishes for its box. */
async function ingress(root: string) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const probe = createServer();
  await new Promise<void>((resolve, reject) => probe.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = probe.address();
  if (!address || typeof address === "string") throw new Error("No runner port");
  const tunnel = await createRunnerTestTlsTunnel({ key, cert, port: address.port });
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const previous = getCACertificates("default"), agent = https.globalAgent;
  const ca = [...previous, await readFile(cert, "utf8")];
  setDefaultCACertificates(ca);
  https.globalAgent = new https.Agent({ ca });
  return { runnerPort: address.port, url: `wss://127.0.0.1:${tunnel.port}`, async close() {
    https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(previous);
    await tunnel.close();
  } };
}

/** The box: a local folder. Its commands run here, and files cross by copy. */
function box(runnerPort: number, state: { gone: boolean }): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({
    operations: await Promise.all(operations.map(async ({ operationId, files }) => {
      let bytesTransferred = 0;
      for (const file of files) {
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.mode) await chmod(file.targetPath, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
      }
      return { operationId, filesTransferred: files.length, bytesTransferred };
    })) });
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    // What the Boat add-on says of any command while the box or its machine does not answer.
    if (state.gone) throw new Error("Boat command result_unconfirmed, evidence=unknown (possibly ran).");
    const startedAt = new Date().toISOString();
    // Each sandbox has its own ingress port. Give this local one an unused loopback port.
    if (args[2] === "paperclip-runner-launch") args = args.map((value, i) => args[i - 1] === "--listen-port" ? String(runnerPort) : value);
    const child = spawn(command, args, { cwd, env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs ?? 30_000);
    try {
      return await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null }));
      });
    } finally { clearTimeout(timer); }
  } };
}

describeEmbeddedPostgres("a Runner lost in the middle of a turn", () => {
  const environment = nativeRestartFixture();

  /** One run whose Runner is killed whenever the provider holds a turn, until the run ends, and what the next run is told. With
   *  `fails` the Runner lives, and the turn fails in that way. */
  async function lose(variant: keyof typeof OPEN, reportsLostTurn = false, boxGone = false, fails?: keyof typeof FAILS) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    const pack = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "provider-pack");
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID(), owner = randomUUID();
    await installPack(pack, workspace, variant, reportsLostTurn, fails);
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    const [issue] = await db.update(issues).set({ responsibleUserId: owner }).where(eq(issues.id, issueId)).returning();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Check the report.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.insert(environments).values({ id: environmentId, name: `Box ${runId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "test-container", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const tunnel = await ingress(workspace);
    const state = { gone: false };
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey: "test-container",
      environmentId, leaseId, remoteCwd, runner: box(tunnel.runnerPort, state), effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
        nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false, independentControlCommands: true,
        incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    const logs: string[] = [];
    try {
      const running = executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId: native.runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 60_000,
        onLog: async (stream, line) => { logs.push(`${stream}: ${line.trim().slice(0, 400)}`); } })
        .then(result => ({ result, error: null }), (error: unknown) => ({ result: null, error }));
      let ended = false;
      void running.then(() => { ended = true; });
      const last = OPEN[variant].at(-1)?.method === "item/completed" ? "tool.execution.completed" as const : "tool.execution.started" as const;
      const each = OPEN[variant].filter(({ method }) => method === OPEN[variant].at(-1)!.method).length;
      // End the provider only once its turn (and any open call) reached the server.
      if (fails === "Pi ends" || fails === "Pi killed") {
        const ready = OPEN[variant].length ? last : "turn.started";
        const pidFile = join(workspace, "provider.pid");
        let previousPid = 0;
        for (let turn = 1; turn <= (reportsLostTurn ? 2 : 1); turn++) {
          await waitForCondition("the turn before the provider exits", async () => {
            const [row] = await db.select({ n: count() }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, ready)));
            const pid = Number(await readFile(pidFile, "utf8").catch(() => ""));
            return ended || (row!.n >= turn && pid > 1 && pid !== previousPid);
          }, 60_000);
          if (ended) break;
          previousPid = Number(await readFile(pidFile, "utf8"));
          process.kill(previousPid, "SIGUSR2");
        }
      }
      let losses = 0;
      while (!ended && !fails) {
        // The server has every event of the turn before the Runner goes, as in a turn that ran for a while.
        await waitForCondition("the turn's tool calls, or the run's end", async () => {
          const [row] = await db.select({ n: count() }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, last)));
          return ended || row!.n === each * (losses + 1);
        }, 60_000).catch(error => { throw new Error(`${String(error)}\n${logs.slice(-20).join("\n")}`); });
        if (!ended) state.gone = boxGone;
        if (!ended) process.kill(Number(await readFile(join(workspace, "runner.pid"), "utf8")), "SIGKILL");
        losses += ended ? 0 : 1;
      }
      const { result, error } = await running;
      expect(logs.filter(line => line.includes("the runnerd this recovery replaced ended"))).toHaveLength(boxGone ? 0 : losses);
      // What the heartbeat records of a run that ended. Its finalizer settles a run that the executor gave a result for.
      // Only the structured result reached storage: the finalizer or its replay must supply the missing error.
      const missingError = fails === "projection" || fails === "history late";
      await db.update(heartbeatRuns).set({ startedAt: new Date(), ...(result ? { error: missingError ? null : result.errorMessage, errorCode: result.errorCode ?? null, resultJson: result.resultJson }
        : { status: "failed", finishedAt: new Date(), error: String(error) }) }).where(eq(heartbeatRuns.id, runId));
      // A handoff to a person can preserve the failed decision's reason but remove its retry.
      if (fails === "handoff") await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: owner }).where(eq(issues.id, issueId));
      // Also project an already committed decision, as after losing the heartbeat before its terminal write.
      if (result && fails === "history late") await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
      if (result) await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      if (fails === "projection") await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));
      const retry = wakes.map(wake => (wake.payload?._paperclipWakeContext ?? {}) as Record<string, any>).find(wake => wake.nativeStatusRetry?.sourceRunId === runId);
      const wakeFor = (contextSnapshot: Record<string, unknown>) => buildPaperclipWakePayload({
        db, companyId, agentId, contextSnapshot: { issueId, ...contextSnapshot },
        issueSummary: { id: issueId, identifier: issue!.identifier, title: issue!.title, description: null, status: "in_progress", priority: "medium", workMode: "standard" } });
      // The next run is the automatic retry when there is one, or one that a due monitor starts or joins.
      const monitor = await wakeFor({ ...retry, source: "issue.monitor", wakeReason: "issue_monitor_due" });
      const task = { title: issue!.title, description: null };
      const prompts = [...(retry ? [renderPaperclipWakePrompt(await wakeFor(retry))] : []), renderPaperclipWakePrompt(monitor)];
      // Later runs of the task: one that failed before the agent had a turn, then one whose agent had its turn.
      const after = async (resultJson: Record<string, unknown> | null) => {
        const at = new Date();
        await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, issueId, status: "failed", startedAt: at, finishedAt: at, createdAt: at, resultJson });
        return renderPaperclipWakePrompt(await wakeFor({ source: "issue.monitor", wakeReason: "issue_monitor_due" }));
      };
      const afterFailedStart = await after(null), afterTurn = await after({ firstTurnDispatchCommitted: true });
      return { failed: failed!, error, retry, losses, afterFailedStart, afterTurn, turns: (await readFile(join(workspace, "turns.jsonl"), "utf8")).trim().split("\n"),
        prompts,
        // A conversation that is still open takes that wake as a short turn.
        short: buildNativeContinuationPrompt({ previousRunId: runId, issue: task, previousIssue: task, wakePayload: { ...monitor,
          executionContinuation: { version: 1, companyId, issueId, objective: null, trigger: { reason: "issue_monitor_due", interactionId: null, sourceRunId: null },
            originCommentIds: [], messages: [], resumeDelta: { baseRunId: runId, messages: [] }, interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
            coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null } } } })! };
    } finally {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      vi.unstubAllEnvs();
      // Unseal the fixture's own runtime-context directories for the fixture cleanup.
      for (const item of await readdir(workspace, { recursive: true, withFileTypes: true })) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
      }
    }
  }

  const cases = [
    ["command", ', during the tool call "bash". '],
    ["two tools", ', while 2 tool calls were open: "bash", "read_report". '],
    ["two commands", ', while 2 tool calls were open: "bash" (2 calls). '],
    ["built-in tools", ', while 2 tool calls were open: "codemode", and 1 more. '],
    ["free text", ", during a tool call without a known name. "],
    ["no tool", ". "],
  ] as const;

  realProcessIt.each([...cases,
    ["very many", ', while up to 513 tool calls were open (exact count unknown); confirmed: "bash" (16 calls), and 496 more. '] as const,
    ["oldest write", ', while up to 2 tool calls were open (exact count unknown); confirmed: "write_report". '] as const,
  ])("fails its run, and that run and the next one's prompt name it, without the command: %s", async (variant, during) => {
    const { failed, retry, losses, prompts, short, afterFailedStart, afterTurn } = await lose(variant);
    if (variant === "oldest write" || variant === "very many") {
      expect(failed.resultJson?.nativeRunnerLost).toMatchObject({
        openCallsExact: false, openCalls: variant === "oldest write" ? 2 : 513,
      });
    }
    const said = `The runner was lost in the middle of the turn${during}`;
    expect(losses).toBe(1);
    expect(afterFailedStart).toContain(said);
    expect(afterTurn).not.toContain("runner was lost");
    expect(failed.error).not.toContain("Paperclip scheduled one automatic retry.");
    expect(failed.status).toBe("failed");
    expect(failed.error).toContain(said);
    expect(retry, "the wake that continues the task").toBeDefined();
    expect(prompts).toEqual([expect.stringContaining(`- previous turn failed: ${said}`), expect.stringContaining(`- previous turn failed: ${said}`)]);
    expect(JSON.parse(short)).toMatchObject({ previousTurnFailed: expect.stringContaining(said), wake: { reason: "issue_monitor_due" } });
    // The cause is not known, so both likely ones are named: smaller batches do not help against a command that ends the Runner.
    for (const text of [failed.error, ...prompts, short]) expect(text).toMatch(/ran out of memory, or a command ended the runner itself, for example pkill or killall/);
    for (const text of [failed.error, JSON.stringify(failed.resultJson), JSON.stringify(retry), ...prompts, short]) {
      expect(text).not.toMatch(/made-up-tool|blue-heron/);
    }
  }, 120_000);

  realProcessIt.each(cases)("goes on in the same run, whose next turn names it, and so does the next run's prompt after a second loss: %s", async (variant, during) => {
    const { failed, losses, turns, prompts, short } = await lose(variant, true);
    const said = `The runner was lost in the middle of the turn${during}`;
    expect(losses).toBe(2);
    expect(turns).toHaveLength(2);
    expect(turns[0]).not.toContain("runner was lost");
    const next = (JSON.parse(turns[1]!) as { text: string }[]).map(part => part.text).join("");
    expect(JSON.parse(next.slice(next.indexOf("{"))).events).toContain(said);
    expect(failed.status).toBe("failed");
    expect(prompts).toEqual([expect.stringContaining(`- previous turn failed: ${said}`)]);
    for (const text of [turns[1], JSON.stringify(failed.resultJson), ...prompts, short]) expect(text).not.toMatch(/made-up-tool|blue-heron/);
  }, 120_000);

  realProcessIt.each(cases)("fails its run when the whole box stops answering, and the next run's prompt says so: %s", async (variant, during) => {
    const { failed, losses, prompts, short, afterFailedStart, afterTurn } = await lose(variant, false, true);
    const said = `Paperclip lost contact with the runner in the middle of the turn${during}`;
    expect(losses).toBe(1);
    expect(afterFailedStart).toContain(said);
    expect(afterTurn).not.toContain("lost contact");
    expect(failed.status).toBe("failed");
    // The run keeps its own error: other parts of the server read it.
    expect(failed.error).toContain("runner_process_termination_unconfirmed");
    expect(prompts).toEqual([expect.stringContaining(`- previous turn failed: ${said}`)]);
    expect(JSON.parse(short)).toMatchObject({ previousTurnFailed: expect.stringContaining(said) });
    // No new Runner took over, and nothing says that memory or a command was the cause.
    for (const text of [...prompts, short]) expect(text).not.toMatch(/on a new runner|pkill|made-up-tool|blue-heron/);
    expect(JSON.stringify(failed.resultJson)).not.toMatch(/made-up-tool|blue-heron/);
  }, 120_000);

  realProcessIt.each(["Pi ends", "Pi killed"] as const)("reports the lost turn after the driver exits, then loses it again: %s", async fails => {
    const { failed, error, turns, prompts, short } = await lose("command", true, false, fails);
    const reason = fails === "Pi ends" ? "exit code 1" : "SIGKILL";
    const said = `The driver for Pi, the program that runs the agent, ended in the middle of the turn (${reason}), during the tool call "bash".`;
    expect(error).toMatchObject({ code: "native_provider_terminal_failed", providerCode: "provider_turn_lost_on_restore" });
    expect(turns).toHaveLength(2);
    const next = (JSON.parse(turns[1]!) as { text: string }[]).map(part => part.text).join("");
    expect.soft(JSON.parse(next.slice(next.indexOf("{"))).events).toContain(said);
    expect.soft(prompts).toEqual([expect.stringContaining(`- previous turn failed: ${said}`)]);
    expect.soft(JSON.parse(short).previousTurnFailed).toContain(said);
    expect(failed.error).not.toContain(said);
    for (const text of [failed.error, turns[1], JSON.stringify(failed.resultJson), ...prompts, short])
      expect(text).not.toMatch(/made-up-tool|blue-heron|runner was lost|automatic retry|already its second try/);
  }, 120_000);

  realProcessIt("is not named when the turn fails with its Runner alive", async () => {
    const { failed, retry, prompts, short } = await lose("runner alive", false, false, "no reason");
    expect(failed.status).toBe("failed");
    expect(prompts).toHaveLength(2);
    for (const text of [failed.error, JSON.stringify(failed.resultJson), JSON.stringify(retry), ...prompts, short]) expect(text).not.toContain("runner was lost");
  }, 120_000);

  realProcessIt("does not promise a retry when a handoff to a person removed the wake", async () => {
    const { failed, retry } = await lose("command", false, false, "handoff");
    expect(failed.resultJson?.finalizationReasonCode).toBe("run_failed_partial_evidence_preserved");
    expect(retry).toBeUndefined();
    expect(failed.error).toContain("in the middle of the turn (SIGSEGV)");
    expect(failed.error).not.toContain("Paperclip scheduled one automatic retry.");
  }, 120_000);

  const kept = "The conversation was kept";
  realProcessIt.each([
    ["Pi killed", "command", 'Pi, the program that runs the agent, ended in the middle of the turn (SIGKILL), during the tool call "bash". '],
    ["projection", "command", 'Pi, the program that runs the agent, ended in the middle of the turn (exit code 1), during the tool call "bash". '],
    ["Pi ends", "command", 'Pi, the program that runs the agent, ended in the middle of the turn (exit code 1), during the tool call "bash". '],
    ["Pi ends", "runner alive", "Pi, the program that runs the agent, ended in the middle of the turn (exit code 1). "],
    ...cases.map(([variant, during]) => ["Pi crashes", variant, `Pi, the program that runs the agent, ended in the middle of the turn (SIGSEGV)${during}`] as const),
    ["history late", "command", `The history store did not confirm this turn, so the turn was ended (seal_tool_call:deadline_7500ms), during the tool call "bash". ${kept}`],
    ["other check", "command", `The history store did not confirm this turn, so the turn was ended (example_check:part), during the tool call "bash". ${kept}`],
    ["history without a reason", "command", `The history store did not confirm this turn, so the turn was ended, during the tool call "bash". ${kept}`],
  ] as const)("says why a turn failed with its Runner alive, in the run and in the next one's prompt: %s, %s", async (fails, variant, said) => {
    const { failed, retry, prompts, short, afterFailedStart, afterTurn } = await lose(variant, false, false, fails);
    expect(failed.status).toBe("failed");
    expect(failed.error).toContain(said);
    const scheduled = "Paperclip scheduled one automatic retry.";
    expect(failed.error).toMatch(/ Paperclip scheduled one automatic retry\.$/);
    expect(failed.error?.split(scheduled)).toHaveLength(2);
    for (const text of [...prompts, short, afterFailedStart, JSON.stringify(retry)]) expect(text).not.toContain(scheduled);
    expect(failed.resultJson?.nativePiTurnFailure).toMatchObject({ openCalls: variant === "no tool" ? 0 : OPEN[variant].length });
    expect(afterFailedStart).toContain(said);
    expect(afterTurn).not.toContain(said);
    // Only the words change: the code and the automatic retry are those of any other failed turn.
    expect(failed.errorCode).toBe("native_run_failed");
    expect(retry, "the wake that continues the task").toBeDefined();
    expect(prompts).toEqual([expect.stringContaining(`- previous turn failed: ${said}`), expect.stringContaining(`- previous turn failed: ${said}`)]);
    expect(JSON.parse(short)).toMatchObject({ previousTurnFailed: expect.stringContaining(said) });
    for (const text of [failed.error, JSON.stringify(failed.resultJson), JSON.stringify(retry), ...prompts, short]) {
      expect(text).not.toMatch(/made-up-tool|blue-heron|runner was lost/);
    }
  }, 120_000);

  realProcessIt.each(["free text", "single word"] as const)("passes on nothing that is not one of the driver's own reasons: %s", async fails => {
    const { failed, retry, prompts, short } = await lose("runner alive", false, false, fails);
    expect(failed.error).toContain(`The history store did not confirm this turn, so the turn was ended. ${kept}`);
    for (const text of [failed.error, JSON.stringify(failed.resultJson), JSON.stringify(retry), ...prompts, short]) expect(text ?? "").not.toMatch(/made-up-tool|blue-heron|whoami/);
  }, 120_000);
});
