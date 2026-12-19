import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentWakeupRequests, completionContracts, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { continuationCauseIsSystemOwned } from "../continuation-cause.js";
import { nativeReplacementPending } from "./native-safe-replacement.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

const code = "tool_output_custody_write_failed";

// An error on the real Runner's Pi protocol boundary, not a message substring.
// The installed producer and remote box are exercised separately on the test stack.
describeEmbeddedPostgres("Pi output custody failure", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each([true, false])("does not repeat an unrecorded operation; typed failure = %s", async typed => {
    const first = await fixture.seedRun(typed ? "OUTPUT" : "CONTROL");
    const { db, issueId, runId, native } = first;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const root = join(runtimeRoot, runId);
    await mkdir(root);
    const model = "example/model";
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model } }).where(eq(agents.id, agentId));
    const proxy = join(root, "pi-proxy"), state = join(root, "provider.json"), calls = join(root, "calls");
    const result = join(root, "result.json"), script = join(root, "inject.mjs");
    // Preserve the fixture's real thread, provider events and durable turn ids. On the
    // failing turn only, supply the two closed error fields in its terminal frame.
    await writeFile(script, `
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
const result = ${JSON.stringify(result)};
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", ${JSON.stringify(state)}, "--call-log", ${JSON.stringify(calls)},
  "--durable-turn-ids", ...(existsSync(result) ? ["--terminal-result-file", result] : ["--fail-turn-immediately"])], { stdio: ["inherit", "pipe", "inherit"] });
createInterface({ input: child.stdout }).on("line", line => {
  const event = JSON.parse(line);
  if (event.method === "turn/completed" && event.params.turn.status === "failed") {
    event.params.turn.error = { code: "${typed ? code : "provider_turn_failed"}", recoverable: false, message: "${code}",
      providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
        providerCode: "${typed ? code : "provider_turn_failed"}", message: "${code}", retryability: "requires_action" } };
  }
  process.stdout.write(JSON.stringify(event) + "\\n");
});
child.on("exit", value => { process.exitCode = value ?? 1; });
`);
    await writeFile(proxy, `#!/bin/sh\nexec '${process.execPath}' '${script}'\n`, { mode: 0o700 });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const executionFor = (id: string): NativeExecutionInputV1 => ({
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: id, executionWorkspaceId: id },
      provider: { kind: "pi_rpc", model },
      task: { identifier: issueId, title: "Review", description: null, prompt: "Read the task.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    });
    const successorId = randomUUID();
    const reuse: unknown[] = [];
    const execute = async (execution: ReturnType<typeof buildNativeExecutionWithCheckpoint>["execution"], ids: typeof native,
      sessionCheckpoint: ReturnType<typeof buildNativeExecutionWithCheckpoint>["checkpoint"] = null) => {
      const id = execution.binding.runId;
      const options = fixture.transportOptions({ ...first, runId: id === runId ? runId : successorId, native: ids }, join(root, "session"));
      const runner = createRunnerdCodexTransport({ ...options, provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model,
        lifecyclePolicy: execution.session.lifecyclePolicy });
      const backend = createNativeSessionBackend(execution, { runnerInstanceId: ids.runnerInstanceId, codexTransportFactory: () => runner.transport });
      const [prepared] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...prepared!.runnerProfileJson,
        nativeExecutionInput: execution, nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"),
        sessionCheckpoint } }).where(eq(heartbeatRuns.id, id));
      try {
        return await executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: ids.runnerInstanceId, turnTimeoutMs: 15_000,
          onEvent: async event => { if (event.eventType === "run.startup.reuse" && event.payload?.layer === "provider_session") reuse.push(event.payload); } });
      } finally { await runner.transport.close().catch(() => undefined); }
    };
    const resultA = await execute(executionFor(runId), native);
    expect(resultA.exitCode).toBe(1);
    expect(resultA.nativeFinalization?.terminal.runTerminalState).toBe("failed");
    const finalized = await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(finalized.phase).toBe("committed");
    const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const turns = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.failed")));
    expect(turns).toHaveLength(1);
    expect(turns[0]?.payload).toMatchObject({ prpEvent: { payload: { error: { code: typed ? code : "provider_turn_failed" } } } });
    const replacement = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
      .where(and(eq(heartbeatRuns.id, runId), nativeReplacementPending()));
    expect.soft(resultA.errorCode).toBe(typed ? code : undefined);
    expect.soft(failed).toMatchObject({ status: "failed", errorCode: typed ? code : "native_run_failed" });
    expect.soft(owner).toMatchObject({ phase: "committed", nextAttemptAt: null });
    expect.soft(replacement).toHaveLength(0);
    const successors = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
    const retries = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, `native-status:${owner!.decisionId}:retry`)));
    expect.soft(retries).toHaveLength(typed ? 0 : 1);
    expect.soft(failed!.resultJson?.finalizationReasonCode).toBe(typed ? code : "run_failed_partial_evidence_preserved");
    expect.soft(continuationCauseIsSystemOwned(failed!)).toBe(!typed);
    if (!typed) return;
    expect.soft(successors).toHaveLength(0);
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringContaining(code) } });
    expect.soft(failed!.error).toContain(code);
    const [newRun] = await db.insert(heartbeatRuns).values({ id: successorId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId,
      completionContractId: contract!.id, invocationSource: "on_demand", contextSnapshot: { issueId } }).returning();
    await db.update(issues).set({ executionRunId: successorId }).where(eq(issues.id, issueId));
    const next = await prepareNativeHeartbeatRun({ db, run: newRun!, issue: { id: issueId, title: "Review", description: null,
      reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
    await db.insert(nativeRunFinalizations).values({ runId: successorId, companyId, issueId, phase: "observed" });
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, currentRunId: successorId,
      normalizedSessionId: native.normalizedSessionId, beforeCreatedAt: newRun!.createdAt });
    expect(selected?.id).toBe(runId);
    const admission = buildNativeExecutionWithCheckpoint({ previousRun: selected, normalizedSessionId: native.normalizedSessionId,
      executionTargetKind: "local", buildExecution: () => executionFor(successorId) });
    const prior = failed!.runnerProfileJson?.sessionCheckpoint as { providerSessionId: string };
    expect(prior.providerSessionId).toBeTruthy();
    expect(admission.checkpoint?.providerSessionId).toBe(prior.providerSessionId);
    await writeFile(result, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: String(contract!.revision), objectiveSatisfied: true,
        criteria: admission.execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    expect((await execute(admission.execution, next, admission.checkpoint)).exitCode).toBe(0);
    expect(reuse).toMatchObject([{ state: "fresh" }, { state: "reused", reason: "verified_reuse" }]);
    expect((await readFile(calls, "utf8")).split("\n").filter(s => s === "thread/start" || s === "thread/resume")).toEqual(["thread/start", "thread/resume"]);
  }, 60_000);
});
