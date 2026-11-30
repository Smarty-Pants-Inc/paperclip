import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, companies, completionContracts, createDb, environmentLeases,
  heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { type PersistedNativeSession } from "@paperclipai/paperclip-runner";
import { FakeCodexTransport, WORKSPACE } from "../../../../packages/paperclip-runner/dist/drivers/codex/codex-app-server-driver.test-support.js";
import { waitForRunnerCommand } from "../../../../packages/paperclip-runner/dist/live/runnerd-codex-transport.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

// Only the provider transport is controlled. Runtime recovery, replacement /
// on-disk archive, server failure classification and PostgreSQL are real.
const boundary = vi.hoisted(() => ({ next: undefined as unknown }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>(),
  createRunnerdCodexTransport: vi.fn(() => ({ transport: boundary.next })),
}));
// No HTTP server is started: tool callback origin is inert in these rows.
vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(), resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100",
}));
import { createRunnerdBackend, executePaperclipNativeSession, nativeSessionFailureSourceCode,
  nativeSessionFailureDisposition, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { QUALIFIED_ACPX_PROFILES, QUALIFIED_ACPX_VERSION } from "../../vendor/paperclip-runner/index.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { buildNativeExecutionWithCheckpoint, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

describe("BUGS-114 continuous Pi transport recovery", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  let priorState: string | undefined;
  const companyId = randomUUID();
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "bug114-"));
    priorState = process.env.PAPERCLIP_RUNNER_STATE_DIR;
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(root, "controller");
    temporary = await startEmbeddedPostgresTestDatabase("bug114-resume-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Resume transport", issuePrefix: "B114" });
  });
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    if (priorState === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
    else process.env.PAPERCLIP_RUNNER_STATE_DIR = priorState;
    if (root) await rm(root, { recursive: true, force: true });
  });

  async function fixture() {
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Continuous Pi", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "fixture/model", sessionContinuity: "continuous" } });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Continue the kept conversation",
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: "board-user", conversationState: "active" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId }, startedAt: new Date() }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId,
      provider: "fixture", providerLeaseId: `kept-box-${runId}`, status: "retained", metadata: {} }).returning();
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: lease.id });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle.rootPath = WORKSPACE;
    await writeFile(join(WORKSPACE, "AGENTS.md"), "Continue the existing conversation.\n");
    const remoteCwd = join(root, runId, "remote");
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, issue, provider: "pi_rpc", model: "fixture/model",
      conversationMode: true, taskPrompt: "Remember our previous conversation and continue.", normalizedSessionId: native.normalizedSessionId,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      workspace: { id: runId, cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
      runtimeContext,
      wakePayload: await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot: { issueId } }),
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue, { revision: contract.revision }) } });
    expect(execution.provider).toMatchObject({ kind: "pi_rpc", conversationMode: true });
    const sessionId = execution.session.normalizedSessionId!;
    const remoteSession = join(remoteCwd, ".paperclip-runtime/paperclip-runner/sessions", createHash("sha256").update(sessionId).digest("hex"));
    await mkdir(join(remoteSession, "runner"), { recursive: true });
    const piSessionRoot = join(remoteSession, "runner/pi-sessions", createHash("sha256").update(sessionId).digest("hex"));
    await mkdir(piSessionRoot, { recursive: true });
    const conversationPath = join(piSessionRoot, "session.jsonl");
    const conversation = Buffer.from('{"type":"session","id":"kept-pi-conversation"}\n{"role":"user","content":"Keep these exact bytes: café π"}\n');
    await writeFile(conversationPath, conversation);
    await writeFile(join(remoteSession, "runner/runner-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.state.v1",
      runId, normalizedSessionId: sessionId, runnerInstanceId: native.runnerInstanceId, lifecycle: "suspended", nextSourceSeq: 1,
      ackedSourceSeq: 0, outbox: [], pendingTerminalDelivery: null }));
    const sha = `sha256:${"a".repeat(64)}`;
    const artifacts = Object.fromEntries(Object.entries({ grokLauncher: "dist/providers/grok/launcher.cjs", nodeCommand: "node_modules/node/bin/node",
      productionLock: "pnpm-lock.yaml", opencodeCommand: "node_modules/.bin/opencode", opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs" })
      .map(([name, path]) => [name, { path, sha256: sha }]));
    const payload = { compatibility: { opencode: 1, acpx: 1, pi_rpc: 1 }, contractDigest: sha,
      target: { platform: "linux", architecture: "x64" }, runnerSourceRevision: "a".repeat(40),
      pins: { nodeMinimum: "24.11.0", codex: QUALIFIED_ACPX_PROFILES.codex.agentRuntimeVersion, opencode: "1.18.34", acpx: QUALIFIED_ACPX_VERSION,
        grok: QUALIFIED_ACPX_PROFILES.grok.agentRuntimeVersion, claudeAcp: QUALIFIED_ACPX_PROFILES.claude.agentServerVersion,
        codexAcp: QUALIFIED_ACPX_PROFILES.codex.agentServerVersion },
      acpxProfileDigests: Object.fromEntries(["grok", "claude", "codex"].map(agent => [agent, QUALIFIED_ACPX_PROFILES[agent as "grok" | "claude" | "codex"].commandDigest])),
      artifacts, distDigest: sha, bridgeDigest: `sha256:${createHash("sha256").update(`${sha}\n${sha}\n${sha}`).digest("hex")}` };
    const pack = { schema: "paperclip-runner/remote-provider-pack/v1", payload,
      digest: `sha256:${createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex")}` };
    const packRoot = join(root, runId, "pack");
    await mkdir(packRoot, { recursive: true });
    await writeFile(join(packRoot, "provider-pack.json"), JSON.stringify(pack));
    const binary = join(root, runId, "runnerd");
    const elf = Buffer.alloc(64); elf.set([0x7f, 0x45, 0x4c, 0x46, 2, 1]); elf.writeUInt16LE(62, 18);
    await writeFile(binary, elf);
    const commands: string[] = [];
    const runner = { async execute(command: { command: string; args?: string[] }) {
      commands.push([command.command, ...command.args ?? []].join(" "));
      if (command.args?.[0] === "--build-metadata") return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
        schema: "paperclip-runner/runnerd-build-metadata/v1", binaryName: "paperclip-runnerd", packageName: "@paperclipai/paperclip-runner",
        binaryContractVersion: 2, durableSessionCapabilities: ["unlimited_runtime", "connection_lease_renewal"], prpTransportModes: ["listen_ws"],
        providerPacks: [{ root: "/opt/paperclip-runner/provider-pack", manifest: pack, immutable: true }] }) };
      return { exitCode: 0, timedOut: false, stderr: "", stdout: execFileSync(command.command, command.args ?? [], { encoding: "utf8" }) };
    } };
    const target = { kind: "remote", transport: "sandbox", remoteCwd, environmentId: randomUUID(), leaseId: lease.id,
      providerKey: "fixture", effectiveCapabilities: { runnerWebSocketIngress: true }, runner,
      sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: lease.providerLeaseId } };
    const backend = await createRunnerdBackend({ db, execution, runnerInstanceId: native.runnerInstanceId, sessionContinuity: "continuous",
      runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: packRoot, runnerIngressAuthorized: true,
      runnerExecutionTarget: target as never });
    const identity = { companyId, agentId, issueId, runId, sessionId };
    const resumedBytes: Buffer[] = [];
    function transport() {
      const facade = new FakeCodexTransport("kept-pi-conversation", "kept-pi-provider-session");
      const request = facade.request.bind(facade);
      vi.spyOn(facade, "request").mockImplementation(async (method, params) => {
        const result = await request(method, params);
        if (method === "thread/resume") resumedBytes.push(await readFile(conversationPath));
        if (result.thread) (result.thread as Record<string, unknown>).cwd = remoteCwd;
        if (result.cwd) result.cwd = remoteCwd;
        return result;
      });
      return facade;
    }
    boundary.next = transport();
    const original = await backend.openSession({ identity, workingDirectory: remoteCwd });
    const checkpoint: PersistedNativeSession = { ...await original.snapshot(), providerRecoveryPolicy: "allow_replacement_after_resume_failure", activeTurnId: null };
    await original.close({ reason: "parked continuous Pi conversation" });
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract.id,
      completionContractSha256: contract.canonicalSha256, sourceInstanceId: native.runnerInstanceId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId: native.runnerInstanceId });
    await port.checkpointSession(checkpoint);
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: checkpoint,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, runId));
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionDisplayId: checkpoint.providerSessionId, sessionParamsJson: { sessionId, cwd: remoteCwd }, lastRunId: runId });
    const readSaved = async () => (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId)))[0];
    return { backend, checkpoint, execution, port, native, lease, runId, remoteSession, conversationPath, conversation, commands,
      saved: await readSaved(), readSaved, controllerRoot: scopedRunnerdStateRoot(execution), target, transport, resumedBytes, remoteCwd };
  }

  async function attachFailure() {
    const result = { commandType: "run.attach", status: "failed", result: { code: "command_execution_failed", message: "Provider request failed" } };
    return await waitForRunnerCommand({ type: "run.attach", deadline: Date.now() + 1_000, abortOnClose: false, isClosed: () => false,
      throwIfFailed() {}, command: () => ({ status: "failed", result }), runnerHasExited: async () => false, failureCode: () => "runner_ingress_unavailable" })
      .then(() => { throw new Error("expected failed command"); }, (error: Error) => error);
  }

  for (const fault of ["Boat unavailable timeout", "run.attach command_execution_failed"] as const) {
    it(`${fault}: fails without replacement, then resumes the same conversation by bytes`, async () => {
      const f = await fixture();
      const error = fault === "Boat unavailable timeout"
        ? new Error("runner_ingress_unavailable: runnerd process failed: Boat API call failed (unavailable) (timeout)") : await attachFailure();
      const failed = f.transport();
      failed.rejectMethods.set("thread/read", error);
      // A regression reaches the fresh turn after the real archive. Bound the
      // RED row at that provider request instead of waiting for a model reply.
      failed.rejectMethods.set("turn/start", new Error("unexpected replacement turn reached"));
      const detach = vi.fn(async () => {});
      Object.assign(failed, { detachControllerForRestart: detach });
      boundary.next = failed;
      const failure = await executePaperclipNativeSession({ db, execution: f.execution, runnerInstanceId: f.native.runnerInstanceId,
        backend: f.backend }).then(() => null, (error: unknown) => error);
      process.stdout.write(JSON.stringify({ observed: fault, runId: f.runId,
        failureCode: nativeSessionFailureSourceCode(failure),
        archiveDirectories: (await readdir(join(f.remoteSession, ".."))).filter(name => name.includes("continuity-break")),
        newSession: failed.calls.some(call => call.method === "thread/start"),
        savedSessionPresent: Boolean(await f.readSaved()) }) + "\n");
      expect(nativeSessionFailureSourceCode(failure)).toBe("provider_transport_failed");
      expect(nativeSessionFailureDisposition(1, new Date(), nativeSessionFailureSourceCode(failure)).phase).toBe("retryable_failure");
      expect(detach).toHaveBeenCalledOnce();
      expect(await f.readSaved()).toEqual(f.saved);
      expect(await readFile(f.conversationPath)).toEqual(f.conversation);
      expect((await readdir(join(f.remoteSession, ".."))).filter(name => name.includes("continuity-break"))).toEqual([]);
      expect(f.commands.some(command => command.includes("continuity-break"))).toBe(false);
      expect(failed.calls.some(call => ["thread/start", "turn/start"].includes(call.method))).toBe(false);
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
      expect(coordinator.phase).toBe("retryable_failure");
      const [leaseAfter] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
      expect(leaseAfter).toEqual(f.lease);
      // The ordinary next-run admission rebinds the retained checkpoint; it
      // must not rotate the normalized session after this retryable failure.
      const retryRunId = randomUUID();
      const [previousRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const [retryRun] = await db.insert(heartbeatRuns).values({ id: retryRunId, companyId,
        agentId: f.execution.binding.agentId, status: "running", runtimeMode: "native", nativeIssueId: f.execution.binding.issueId,
        invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: f.execution.binding.issueId }, startedAt: new Date() }).returning();
      const [retryIssue] = await db.select().from(issues).where(eq(issues.id, f.execution.binding.issueId!));
      const retryNative = await prepareNativeHeartbeatRun({ db, run: retryRun, issue: retryIssue, environmentLeaseId: f.lease.id });
      const admission = buildNativeExecutionWithCheckpoint({ previousRun,
        normalizedSessionId: f.checkpoint.identity.sessionId, sessionContinuity: "continuous", executionTargetKind: "remote",
        buildExecution: ({ normalizedSessionId }) => ({ ...f.execution,
          binding: { ...f.execution.binding, runId: retryRunId, executionWorkspaceId: retryRunId },
          session: { ...f.execution.session, normalizedSessionId } }) });
      expect(admission.checkpoint).not.toBeNull();
      expect(admission.normalizedSessionId).toBe(f.checkpoint.identity.sessionId);
      expect(admission.checkpoint!.identity.runId).toBe(retryRunId);
      expect(retryNative.environmentLeaseId).toBe(f.lease.id);
      expect(retryNative.normalizedSessionId).toBeTruthy();
      const healthy = f.transport();
      healthy.readResponse = { thread: { id: "kept-pi-conversation", sessionId: "kept-pi-provider-session", cwd: f.remoteCwd, turns: [] } };
      boundary.next = healthy;
      const recovered = await f.backend.recoverSession!(admission.checkpoint!, { signal: new AbortController().signal });
      expect(recovered.recovered).toBe(true);
      expect(f.resumedBytes.at(-1)).toEqual(f.conversation);
      expect((await recovered.session!.snapshot()).providerSessionId).toBe(f.checkpoint.providerSessionId);
      expect((await recovered.session!.snapshot()).identity.runId).toBe(retryRunId);
      expect(await readFile(f.conversationPath)).toEqual(f.conversation);
      expect(await f.readSaved()).toEqual(f.saved);
      expect(healthy.calls.some(call => call.method === "thread/start")).toBe(false);
      await recovered.session!.close({ reason: "proof complete" });
      process.stdout.write(JSON.stringify({ cell: fault, runId: f.runId, leaseId: f.lease.id, providerLeaseId: f.lease.providerLeaseId,
        failureCode: nativeSessionFailureSourceCode(failure), phase: coordinator.phase, savedRowUnchanged: true,
        archived: false, newSession: false, retryRunId, retryProviderSessionId: f.checkpoint.providerSessionId,
        conversationSha256: createHash("sha256").update(f.conversation).digest("hex") }) + "\n");
    }, 120_000);
  }
});
