import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmod, cp, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import https from "node:https";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, completionContracts, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "../../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../../services/native-runtime/native-execution-input.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession } from "../../services/native-runtime/native-session-executor.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../../services/native-runtime/native-session-resume.js";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "../../services/native-runtime/off-loop-file-work.js";
import { buildIssueMonitorTriggeredPatch, normalizeIssueExecutionPolicy } from "../../services/issue-execution-policy.js";
import { PaperclipRunnerToolAuthority } from "../../services/native-runtime/paperclip-runner-tool-authority.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { materializeAsset } from "../../services/native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../../services/native-runtime/runtime-context.test-fixture.js";
import { createRunnerTestTlsTunnel } from "./docker-command-runner.js";
import { fakeCodexAppServer } from "./native-restart.js";

const hash = (value: string) => createHash("sha256").update(value).digest("hex");

// Only the external Pi peer is deterministic. Its history and state are on each
// allocation, never in the shared test directory. The second process must find both.
async function installPeer(root: string, sessionId: string, log: string) {
  const runtime = join(root, ".paperclip-runtime/paperclip-runner");
  const pack = join(runtime, "provider-pack");
  const history = join(runtime, "sessions", hash(sessionId), "runner/pi-sessions", hash(sessionId));
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml";
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"),
    `#!/bin/sh\nset -eu\nif test -s '${log}/calls.ndjson'; then\n` +
    `test -s '${history}/provider.json'\ngrep -qx 'previous work' '${root}/answer.txt'\ngrep -qx 'first turn' '${history}/session.jsonl'\n` +
    `else\nmkdir -p '${history}'\necho 'first turn' > '${history}/session.jsonl'\necho 'previous work' > '${root}/answer.txt'\nfi\n` +
    `exec '${fakeCodexAppServer}' --state-file '${history}/provider.json' --terminal-result-file '${log}/result.json' --durable-turn-ids --request-log '${log}/calls.ndjson'\n`, { mode: 0o755 });
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const distDigest = await sha256DirectoryTreeStreamed(join(pack, "dist"), path => new Error(path));
  const dist = { path: "dist", sha256: distDigest };
  const payload = { target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { runtime: dist, resources: dist }, distDigest,
    artifacts: { piProxy: await artifact("dist/cli/pi-rpc-command.sh"), nodeCommand: await artifact(nodePath), productionLock: await artifact(lock) } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` }));
  return pack;
}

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

export async function runExportTurn(input: {
  db: Db; companyId: string; issueId: string; agentId: string; runId: string; previousRunId?: string;
  root: string; sessionId: string; runnerInstanceId: string; workspaceId: string; target: AdapterSandboxExecutionTarget; monitor?: boolean;
}) {
  const { db, companyId, agentId, issueId, runId, previousRunId, root, sessionId, workspaceId, target } = input;
  const { leaseId, environmentId } = target;
  if (!leaseId || !environmentId || !target.runner) throw new Error("missing sandbox binding");
  const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
  const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
  const runtimeContext = nativeRuntimeContextFixture();
  runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
  runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
  const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "deepseek/fixture",
    issue, taskPrompt: previousRunId ? "Read the saved answer." : "Write the answer.",
    workspace: { id: workspaceId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
    normalizedSessionId: sessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
    completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
      contract: buildNativeCompletionContract(issue, { revision: contract.revision }) } });
  await mkdir(root, { recursive: true });
  const monitor = input.monitor && new PaperclipRunnerToolAuthority(db, { companyId, agentId, runId, issueId });
  if (monitor) await monitor.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "schedule",
    monitor: { nextCheckAt: new Date(Date.now() + 300_000).toISOString(), notes: "Check the answer." } } });
  await writeFile(join(root, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: monitor ? "yielded" : "done",
    ...(monitor ? { continuation: { kind: "monitor", summary: "Wait for the next check", idempotencyKey: "check" } } : {}),
    summary: "Saved the answer.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: !monitor,
      criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
      remainingWork: monitor ? [{ description: "Check the answer", blocksCompletion: true }] : [] },
    evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
  const run = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const previous = previousRunId ? await run(previousRunId) : null;
  const checkpoint = previous && rebindNativeSessionCheckpoint({ previousRun: previous, currentExecution: execution,
    executionTargetKind: "remote", toolRefreshOnResume: true });
  if (previous) expect(checkpoint?.providerSessionId).toBeTruthy();
  await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", nativeSessionId: sessionId, runnerInstanceId: input.runnerInstanceId,
    sessionIdBefore: checkpoint?.providerSessionId, runnerProfileJson: { ...(await run(runId)).runnerProfileJson,
      mode: "native", backend: "pi_rpc", nativeExecutionInput: execution, nativeToolRefreshOnResume: true,
      ...(checkpoint ? { sessionCheckpoint: checkpoint } : {}),
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
  await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "deepseek/fixture" } }).where(eq(agents.id, agentId));
  vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(root, "state"));
  vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
  const pack = await installPeer(target.remoteCwd, sessionId, root);
  const tunnel = await ingress(root);
  try {
    const runnerExecutionTarget: AdapterSandboxExecutionTarget = { ...target,
      effectiveCapabilities: { ...target.effectiveCapabilities!, runnerWebSocketIngress: true },
      runner: { ...target.runner!, async execute(request) {
        const args = request.args ?? [];
        return target.runner!.execute(args[2] === "paperclip-runner-launch" ? { ...request,
          args: args.map((value, i) => args[i - 1] === "--listen-port" ? String(tunnel.runnerPort) : value) } : request);
      } },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: leaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    expect(await executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId: input.runnerInstanceId,
      runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
      runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget, turnTimeoutMs: 30_000, toolRefreshOnResume: true }))
      .toMatchObject({ exitCode: 0, timedOut: false });
    if (monitor) {
      // The check came due while finalization waited. No successor has taken it.
      const [scheduled] = await db.select().from(issues).where(eq(issues.id, issueId));
      await db.update(issues).set(buildIssueMonitorTriggeredPatch({ issue: scheduled,
        policy: normalizeIssueExecutionPolicy(scheduled.executionPolicy), triggeredAt: scheduled.monitorNextCheckAt! }))
        .where(eq(issues.id, issueId));
    }
  } finally {
    try {
      expect(await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "end turn", db })).toMatchObject({ failed: 0 });
    } finally {
      await tunnel.close();
      // Unseal only this fixture's own materialized instructions for cleanup.
      for (const item of await readdir(target.remoteCwd, { recursive: true, withFileTypes: true })) {
        if (item.isDirectory() && item.name === "instructions") await chmod(join(item.parentPath, item.name), 0o700);
      }
    }
  }
  return (await readFile(join(root, "calls.ndjson"), "utf8")).trim().split("\n").map(s => JSON.parse(s))
    .filter(f => ["thread/start", "thread/resume", "turn/start"].includes(f.method))
    .map(f => ({ method: f.method, thread: f.params.threadId ?? null }));
}
