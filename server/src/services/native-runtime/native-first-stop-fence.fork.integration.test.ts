import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Exercise the last turn reservation, AFTER session publication. The companion
// blocked-notification test proves this intermediate state with the board Stop.
describeEmbeddedPostgres("first Stop fence during a warm Codex launch", () => {
  const environment = nativeRestartFixture();
  realProcessIt.each([false, true])("reserves a first turn only without a revocation, stopped = %s", async stopped => {
    const fixture = await environment.seedRun(`FIRST-STOP-${stopped}`);
    const { db, issueId, runId, native } = fixture;
    const { companyId, agentId, runtimeRoot } = environment.current;
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const root = join(runtimeRoot, runId), home = join(runtimeRoot, `home-${runId}`);
    await mkdir(root);
    await mkdir(home);
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const lifecyclePolicy = { mode: "warm" as const, idleTimeoutMs: 60_000 };
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Respond to the notice.", workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy,
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution },
      usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
    const report = join(root, "result.json"), calls = join(root, "calls.log");
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const env = { CODEX_HOME: home, PATH: process.env.PATH };
    const runner = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, join(runtimeRoot, `session-${runId}`)),
      codexArgs: ["--state-file", join(root, "state.json"), "--terminal-result-file", report, "--call-log", calls, "--durable-turn-ids"],
      runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: home, environment: env, closeGraceMs: 1_000 });
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId,
      environment: env, codexTransportFactory: () => runner.transport });
    let openings = 0;
    try {
      const outcome = executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId,
        turnTimeoutMs: 15_000, getFreshSessionHandoff: async () => {
          openings++;
          if (stopped) await db.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user",
            executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
          return null;
        } });
      if (stopped) await expect.soft(outcome).rejects.toThrow("native_cancellation_pending_recovery");
      else await expect(outcome).resolves.toMatchObject({ exitCode: 0 });
      expect(openings).toBe(1);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect.soft(run!.resultJson?.firstTurnDispatchCommitted === true).toBe(!stopped);
      const requests = (await readFile(calls, "utf8")).split("\n");
      expect(requests.filter(method => method === "turn/start")).toHaveLength(stopped ? 0 : 1);
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  });
});
