import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { afterAll, expect, vi } from "vitest";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// The executor resolves the Codex command itself; point it at the fake app-server through a wrapper.
const codex = vi.hoisted(() => ({ command: "" }));
vi.mock("../../../../packages/paperclip-runner/src/drivers/codex/codex-command.ts", () => ({
  resolveCodexCommand: () => codex.command,
}));

const TASK_BYTES = 200_000;
const TOOL_CALLS = 3;

describeEmbeddedPostgres("a finished run parked in a warm session", () => {
  const environment = nativeRestartFixture();
  afterAll(async () => {
    await closeIdleWarmNativeSessionsForRestart();
    vi.unstubAllEnvs();
  });

  realProcessIt("does not keep its settled tool answers in the control plane for the idle window", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(runtimeRoot, "parked-state"));
    const fixture = await environment.seedRun(`PARKED-${randomUUID().slice(0, 6)}`);
    const { db, issueId } = fixture;
    // Each get_task_context answer carries the whole task description.
    await db.update(issues).set({ description: `Large task body: ${"x".repeat(TASK_BYTES)}` }).where(eq(issues.id, issueId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const workspace = join(runtimeRoot, `parked-workspace-${fixture.runId}`);
    await mkdir(workspace, { recursive: true });
    const wrapper = join(runtimeRoot, `parked-codex-${fixture.runId}.sh`);
    await writeFile(wrapper, `#!/bin/sh\nexec ${fakeCodexAppServer} --state-file "$PWD/.provider.json" `
      + `--terminal-result-file "$PWD/result.json" --durable-turn-ids --tool-burst-count ${TOOL_CALLS} `
      + `--finish-after-tool-burst "$@"\n`);
    await chmod(wrapper, 0o755);
    codex.command = wrapper;
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({
      companyId, agentId, runId: fixture.runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: issue!.description, workMode: "standard" },
      taskPrompt: "Read your task and finish.",
      workspace: { id: fixture.runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
    });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "done", summary: "Parked run completed.", completionClaim: {
        contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({
          criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, fixture.runId));

    try {
      expect(await executePaperclipNativeSession({ db, execution, useRunnerd: true,
        runnerInstanceId: fixture.native.runnerInstanceId, turnTimeoutMs: 30_000 }))
        .toMatchObject({ exitCode: 0, timedOut: false });

      // The run is finished and its session waits, warm, for the next turn. Its journal is what its
      // control plane holds in memory for that whole window.
      const journal = await readFile(join(scopedRunnerdStateRoot(execution), "control-plane", "control-plane-state.json"), "utf8");
      const state = JSON.parse(journal) as { commands: Array<{ type: string; status: string; payload: { operationId?: string } }> };
      const answers = state.commands.filter(command => command.type === "semantic_tool.result");
      expect(answers.map(command => command.payload.operationId)).toContain("paperclip_finish");
      expect(answers.filter(command => command.payload.operationId === "get_task_context")).toEqual([]);
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await rm(workspace, { recursive: true, force: true });
    }
  }, 120_000);
});
