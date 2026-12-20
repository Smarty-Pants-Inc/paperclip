import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { beforeAll, expect } from "vitest";
import { agents, completionContracts, createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { executePaperclipNativeSession, nativeProviderCrashOnResume } from "./native-session-executor.js";
import { nativeRunnerCheckpointRegistration } from "./native-runner-checkpoint.js";
import { nativeCheckpointRefusalInRecovery, NativeCheckpointResumeRefusedError } from "./native-checkpoint-resume-stop.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

// Synthetic data. A Pi conversation's saved session is resumed, and Pi's history restore refuses
// before Pi starts. The Pi driver's restorePiHistorySession turns a refused restore POST into
// PiHistoryRestoreError('response_403') (pi-history-restore.ts:140). PiRpcDriver.recoverSession returns it untyped
// (pi-rpc-driver.ts:659-660). The proxy rethrows only PiNativeCheckpointRefusal/PiHistoryStop (pi-app-server-proxy.ts:103).
// So it answers thread/resume with the generic startup refusal and no providerCode (:363-384). A PiHistoryStop answers
// with providerCode. The stand-in proxy below answers in exactly those two shapes; the real Runner and runtime decide.
// The question: does the run then open a NEW Pi conversation (thread/start) on the same box?
describeEmbeddedPostgres("a refused Pi history restore on resume", () => {
  const environment = nativeRestartFixture();
  const piAgentId = randomUUID();
  beforeAll(async () => {
    const db = createDb(environment.current.temporary.connectionString);
    await db.insert(agents).values({ id: piAgentId, companyId: environment.current.companyId, name: "Pi agent",
      role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model-a" }, runtimeConfig: {}, permissions: {} });
    await db.$client.end();
  });

  type Refusal = "restore_refused" | "history_stop" | "history_resume_refused" | "hydration_pending" | "startup_timeout";
  async function resumeWithRefusedRestore(label: string, refusal: Refusal, options: { crashedBefore?: boolean } = {}) {
    const fixture = await environment.seedRun(label, undefined, { agentId: piAgentId });
    const { db, issueId, native } = fixture;
    const { companyId } = environment.current;
    const root = await mkdtemp(join(tmpdir(), "pi-restore-refusal-"));
    const workspace = join(root, "workspace");
    await mkdir(workspace, { recursive: true });
    const refuse = join(root, "refuse-resume"), methods = join(root, "methods.log");
    const reason = refusal === "restore_refused" ? "pi_startup_refused: pi_history_restore_response_403"
      : refusal === "history_resume_refused" ? "pi_startup_refused: pi_history_resume_refused: this conversation's resume was refused; not replaced by a new conversation"
      // The driver's refusal while /home is still Boat's lazy layer, which the proxy classes as a startup timeout
      // (paperclip-pi-driver pi-provider-failure.ts); and, for control, a startup timeout of any other cause.
      : refusal === "hydration_pending" ? "pi_startup_refused: pi_history_restore_hydration_pending"
      : refusal === "startup_timeout" ? "pi_startup_refused: Pi did not answer within its startup deadline"
      : "pi_startup_refused: pi_history_checkpoint_missing: session not resumed";
    const providerFailure = refusal === "restore_refused"
      ? { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "unknown", message: reason, retryability: "unknown" }
      : refusal === "hydration_pending" || refusal === "startup_timeout"
      ? { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "timeout", message: reason, retryability: "transient" }
      : { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "invalid_request", message: reason,
        retryability: "requires_action", providerCode: refusal === "history_resume_refused" ? "pi_history_resume_refused" : "pi_history_checkpoint_missing" };
    const proxyScript = join(root, "pi-proxy.mjs");
    await writeFile(proxyScript, `
import { spawn } from "node:child_process";
import { appendFileSync, existsSync } from "node:fs";
import { createInterface } from "node:readline";
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", ${JSON.stringify(join(root, "provider-state.json"))},
  "--terminal-result-file", ${JSON.stringify(join(root, "reply.json"))}], { stdio: ["pipe", "pipe", "inherit"] });
createInterface({ input: child.stdout }).on("line", line => process.stdout.write(line + "\\n"));
createInterface({ input: process.stdin }).on("line", line => {
  let message; try { message = JSON.parse(line); } catch { child.stdin.write(line + "\\n"); return; }
  if (typeof message.method === "string") appendFileSync(${JSON.stringify(methods)}, message.method + "\\n");
  if (message.method === "thread/resume" && existsSync(${JSON.stringify(refuse)})) {
    process.stdout.write(JSON.stringify({ id: message.id, error: { code: -32000, message: ${JSON.stringify(reason)},
      data: { providerFailure: ${JSON.stringify(providerFailure)} } } }) + "\\n");
    return;
  }
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
    const piProxyPath = join(root, "pi-proxy");
    await writeFile(piProxyPath, `#!/bin/sh\nexec '${process.execPath}' '${proxyScript}'\n`, { mode: 0o700 });
    const executionFor = async (runId: string): Promise<NativeExecutionInputV1> => {
      const [bound] = await db.select({ id: heartbeatRuns.completionContractId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contracts = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const contract = contracts.find(row => row.id === bound?.id) ?? contracts[0]!;
      return {
        schema: "paperclip.native-execution-input.v1",
        binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
        provider: { kind: "pi_rpc", model: "example/model-a" },
        task: { identifier: issueId, title: "Kept conversation", description: null, prompt: "Continue.", workMode: "standard" },
        workspace: { cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
    };
    const runnerFor = (runId: string, ids: { turnId: string; itemId: string }) => createRunnerdCodexTransport({
      provider: "pi_rpc", piProxyPath, piRpcModel: "example/model-a", runnerBinary: defaultCapabilityRunnerdBinary(),
      codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory: join(root, "session"),
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      prpIdentity: { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId, runId,
        normalizedSessionId: native.normalizedSessionId, ...ids },
      controlPlaneRegistration: async authority => {
        const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        if (owner?.controllerBootId) await nativeRunnerCheckpointRegistration({ db, binding: { companyId, issueId, runId },
          bootId: owner.controllerBootId })(authority);
        await authority.start();
        return { release: () => undefined };
      },
    });
    // Run A: the conversation's first turn on the real Runner; its saved session is the one to resume.
    const executionA = await executionFor(fixture.runId);
    await writeFile(join(root, "reply.json"), JSON.stringify({ reportedWorkDisposition: "needs_review", summary: "FIRST",
      completionClaim: { contractRevision: executionA.completionContract.contract.revision, objectiveSatisfied: false,
        criteria: executionA.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "unknown", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [] }));
    const runnerA = runnerFor(fixture.runId, { turnId: native.turnId, itemId: native.itemId });
    const backendA = createNativeSessionBackend(executionA, { codexTransportFactory: () => runnerA.transport });
    const sessionA = await backendA.openSession({ identity: { companyId, issueId, runId: fixture.runId, agentId: piAgentId,
      sessionId: native.normalizedSessionId }, workingDirectory: workspace });
    await sessionA.startTurn({ message: { role: "user", text: "Reply with exactly FIRST." } });
    for await (const event of sessionA.events()) if (["turn.completed", "turn.failed"].includes(event.eventType)) break;
    const savedA = await sessionA.snapshot();
    await sessionA.close({ reason: "turn finished" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runnerProfileJson: { ...fixture.preparedProfile,
      nativeExecutionInput: executionA, nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"),
      sessionCheckpoint: savedA } }).where(eq(heartbeatRuns.id, fixture.runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, fixture.runId));
    // An earlier resume of this session already failed to start the provider (a crash in this same, local, place).
    if (options.crashedBefore) {
      await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId, agentId: piAgentId, status: "failed", runtimeMode: "native",
        nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "manual", contextSnapshot: { issueId },
        nativeSessionId: native.normalizedSessionId, errorCode: "native_provider_process_crashed",
        resultJson: { providerCrash: { providerLeaseId: null, kind: "timeout" } }, finishedAt: new Date() });
    }
    // Run B: the next wake resumes that saved session; Pi's history restore refuses before Pi starts.
    const runId = randomUUID();
    const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: `person-${label}`,
      body: "Continue." }).returning();
    const [inserted] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: piAgentId, status: "running",
      runtimeMode: "native", nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "manual",
      contextSnapshot: { issueId, wakeCommentId: question.id }, nativeSessionId: native.normalizedSessionId,
      runnerInstanceId: native.runnerInstanceId }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const nativeB = await prepareNativeHeartbeatRun({ db, run: inserted, issue: { id: issueId, title: "Kept conversation",
      description: null, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const [rowB] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId: piAgentId, issueId, currentRunId: runId,
      normalizedSessionId: native.normalizedSessionId, beforeCreatedAt: rowB.createdAt });
    const executionB = await executionFor(runId);
    const admission = buildNativeExecutionWithCheckpoint({ previousRun: selected, normalizedSessionId: native.normalizedSessionId,
      executionTargetKind: "local", buildExecution: () => executionB });
    expect(admission.checkpoint, "run B resumes run A's saved session").not.toBeNull();
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...rowB.runnerProfileJson, nativeExecutionInput: admission.execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"), sessionCheckpoint: admission.checkpoint } })
      .where(eq(heartbeatRuns.id, runId));
    await writeFile(refuse, "1");
    await writeFile(methods, "");
    // Like the executor, every session open (the resume, then any replacement) gets its own Runner transport.
    const runnersB: Array<ReturnType<typeof runnerFor>> = [];
    const backendB = createNativeSessionBackend(admission.execution, { codexTransportFactory: () => {
      const runner = runnerFor(runId, { turnId: nativeB.turnId, itemId: nativeB.itemId });
      runnersB.push(runner);
      return runner.transport;
    } });
    // The runtime's decision after the refused resume is the question, so record any request for a new conversation
    // (openSession / openReplacementSession) and stop there; the resume itself stays real. An explicit backend skips the
    // executor's managed wrapper, so apply its typed-stop guard exactly as it does (native-session-executor.ts:25829-25832
    // on 1a8d3270, :23485-23488 on a56c8b3c): the real nativeCheckpointRefusalInRecovery on the real recovery result.
    const freshRequests: string[] = [];
    const observedBackend = new Proxy(backendB, { get(target, key, receiver) {
      if (key === "openSession" || key === "openReplacementSession") {
        return async () => { freshRequests.push(String(key)); throw new Error("fixture_stop_at_new_conversation"); };
      }
      if (key === "recoverSession") {
        return async (...args: Parameters<NonNullable<typeof target.recoverSession>>) => {
          const recovery = await target.recoverSession!(...args);
          const checkpointRefusal = nativeCheckpointRefusalInRecovery(recovery as Parameters<typeof nativeCheckpointRefusalInRecovery>[0]);
          if (checkpointRefusal) throw checkpointRefusal;
          // The wrapper's provider-crash decision, the real exported function on the real recovery result.
          const crash = await nativeProviderCrashOnResume({ db, execution: admission.execution, runnerExecutionTarget: null }, args[0], recovery);
          if (crash?.repeated) return { ...recovery, repeatedProviderCrash: true as const };
          return recovery;
        };
      }
      const value = Reflect.get(target, key, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    } });
    const result = await executePaperclipNativeSession({ db, execution: admission.execution,
      runnerInstanceId: native.runnerInstanceId, backend: observedBackend }).then(value => value, (error: unknown) => error);
    for (const runner of runnersB) await runner.transport.close().catch(() => undefined);
    const calls = existsSync(methods) ? (await readFile(methods, "utf8")).split("\n").filter(Boolean) : [];
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return { root, policy: admission.checkpoint?.providerRecoveryPolicy, calls, coordinator, result, transports: runnersB.length, freshRequests };
  }

  realProcessIt.each([
    ["restore_refused", "the proxy's answer for a refused history restore (PiHistoryRestoreError)"],
    ["history_stop", "control: the proxy's answer for a typed PiHistoryStop"],
    // The type a refused restore now takes: PiHistoryStop('pi_history_resume_refused').
    ["history_resume_refused", "the proxy's answer for PiHistoryStop('pi_history_resume_refused')"],
  ] as const)("a refused restore on resume does not open a new Pi conversation: %s (%s)", async (refusal, _description) => {
    const outcome = await resumeWithRefusedRestore(`PI-RESTORE-${refusal}`, refusal);
    try {
      const resumeAt = outcome.calls.indexOf("thread/resume");
      console.log(`[refused-restore ${refusal}] policy=${outcome.policy} transports=${outcome.transports} freshRequests=${JSON.stringify(outcome.freshRequests)} calls=${JSON.stringify(outcome.calls)} `
        + `failureCode=${outcome.coordinator?.failureCode ?? null} result=${JSON.stringify(
          outcome.result instanceof Error ? { error: outcome.result.message } : { exitCode: (outcome.result as { exitCode?: unknown })?.exitCode,
            errorCode: (outcome.result as { errorCode?: unknown })?.errorCode }).slice(0, 300)}`);
      expect(resumeAt, "the run tried to resume the saved conversation").toBeGreaterThanOrEqual(0);
      expect(outcome.calls.slice(resumeAt + 1), "no new Pi conversation after the refused resume").not.toContain("thread/start");
      expect(outcome.freshRequests, "the runtime asked for no new conversation after the refused resume").toEqual([]);
    } finally { await rm(outcome.root, { recursive: true, force: true }); }
  }, 120_000);

  // A Pi box still on Boat's lazy layer refuses its history restore at once (hydration_pending), and the proxy classes it
  // as a startup timeout: a provider crash. Below the crash count the run fails with the session kept, and the next
  // attempt self-heals once the restored disk is in place. At the count the runtime may replace a crashed session, which
  // for this one would be a NEW conversation: it must instead be the held stop pi_history_resume_refused. A crash of any
  // other cause at the count is replaced, as before.
  realProcessIt.each([
    ["hydration_pending", false, "a first hydration_pending crash: the session is kept, no new conversation"],
    ["hydration_pending", true, "hydration_pending at the crash count: the held stop, no new conversation"],
    ["startup_timeout", true, "control: another startup crash at the count is still replaced"],
  ] as const)("a Pi start failure on resume: %s, after an earlier crash=%s (%s)", async (refusal, crashedBefore, _description) => {
    const outcome = await resumeWithRefusedRestore(`PI-RESTORE-${refusal}-${crashedBefore}`, refusal, { crashedBefore });
    try {
      console.log(`[hydration ${refusal} crashedBefore=${crashedBefore}] freshRequests=${JSON.stringify(outcome.freshRequests)} `
        + `calls=${JSON.stringify(outcome.calls)} failureCode=${outcome.coordinator?.failureCode ?? null} result=${JSON.stringify(
          outcome.result instanceof Error ? { error: outcome.result.message } : { errorCode: (outcome.result as { errorCode?: unknown })?.errorCode }).slice(0, 300)}`);
      expect(outcome.calls, "the run tried to resume the saved conversation").toContain("thread/resume");
      if (refusal === "startup_timeout") {
        expect(outcome.freshRequests, "a repeated crash of another cause is replaced, as before").toEqual(["openReplacementSession"]);
        return;
      }
      expect(outcome.freshRequests, "no new conversation").toEqual([]);
      if (crashedBefore) {
        expect(outcome.result, "the held stop").toBeInstanceOf(NativeCheckpointResumeRefusedError);
        expect((outcome.result as NativeCheckpointResumeRefusedError).reason).toBe("pi_history_resume_refused");
        expect((outcome.result as Error).message).toMatch(/pi_history_restore_hydration_pending/);
      }
    } finally { await rm(outcome.root, { recursive: true, force: true }); }
  }, 120_000);
});
