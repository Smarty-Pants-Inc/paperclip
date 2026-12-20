import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { expect, vi } from "vitest";
import { createNativeSessionBackend, createRunnerdCodexTransport, canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { renderMaskedGitHubReviewOpening } from "../chat-channels/github/review-opening-context.js";
import { providerInputRedactor } from "../provider-input-redaction.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const SECTION = "## GitHub pull request, read when this run started (untrusted provider data)";

/**
 * A GitHub review's opening (the PR's first reads, masked and bounded at run preparation) as the provider receives it:
 * the real runner (paperclip-runnerd) dispatches the run's native input to the repository's Codex protocol fixture,
 * which records each request it is sent. The submitted fresh turn carries the masked section in its task prompt.
 * A compact resumed turn is not dispatched here: the runner resumes only a checkpoint that runtime selection and a warm
 * session supervisor build, which this harness does not stand up; its prompt is covered from the saved wake.
 */
describeEmbeddedPostgres("a GitHub review's opening on the turns the runner submits", () => {
  const environment = nativeRestartFixture();

  realProcessIt("reaches the provider masked on a submitted fresh turn", async () => {
    const fixture = await environment.seedRun("GH-OPENING");
    const { db, issueId } = fixture;
    const { companyId, agentId, runtimeRoot } = environment.current;
    const stateBase = join(runtimeRoot, `gh-opening-state-${fixture.runId}`);
    const sandbox = join(runtimeRoot, `gh-opening-workspace-${fixture.runId}`);
    const codexHome = join(runtimeRoot, `gh-opening-codex-home-${fixture.runId}`);
    await mkdir(sandbox, { recursive: true });
    await mkdir(codexHome, { recursive: true });
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", stateBase);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);

    // The opening as run preparation renders it: a value registered for the run, quoted in a PR comment, is masked.
    const registered = `registered-${"g".repeat(30)}`;
    await createRunOutputSecretStore(db).registerAll(companyId, fixture.runId, [registered]);
    const mask = await providerInputRedactor(db, { companyId, runId: fixture.runId, issueId });
    const opening = renderMaskedGitHubReviewOpening({
      pull: { number: 418, title: "Carry the first reads", state: "open", merged: false, draft: true, body: "Body.",
        head: { sha: "b".repeat(40), ref: "feature", repo: { id: 1, full_name: "paperclipai/paperclip" } },
        base: { sha: "a".repeat(40), ref: "master", repo: { id: 1, full_name: "paperclipai/paperclip" } },
        user: { login: "octocat", type: "User" }, labels: [], changed_files: 1, additions: 2, deletions: 1, commits: 1, comments: 1 },
      files: [{ filename: "src/a.ts", status: "modified", additions: 2, deletions: 1 }], filesHasMore: false,
      comments: [{ id: 9001, body: `A note quoting ${registered} by mistake.`, user: { login: "octocat", type: "User" },
        created_at: "2026-12-18T20:01:00Z", updated_at: "2026-12-18T20:01:30Z" }],
    }, [mask], new Date())!;
    expect(opening).toContain(SECTION);
    expect(opening).not.toContain(registered);

    const execution = buildNativeExecutionInput({
      companyId, agentId, runId: fixture.runId, provider: "codex",
      issue: { id: issueId, identifier: "NRR-GH", title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Review the pull request once.",
      wakePayload: { githubReviewOpening: opening, reason: "issue_assigned", issue: { id: issueId } },
      workspace: { id: fixture.runId, cwd: sandbox, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
    });
    const resultFile = join(sandbox, "fixture-result.json");
    const requests = join(sandbox, "provider-requests.log");
    await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Reviewed.", completionClaim: { contractRevision: execution.completionContract.contract.revision,
        objectiveSatisfied: true, criteria: execution.completionContract.contract.criteria.map(criterion => ({
          criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, fixture.runId));

    const bundles: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const root = scopedRunnerdStateRoot(execution);
    const { runnerInstanceId, environmentLeaseId, normalizedSessionId, turnId, itemId } = fixture.native;
    const backend = createNativeSessionBackend(execution, { runnerInstanceId,
      environment: { CODEX_HOME: codexHome, PATH: process.env.PATH },
      codexTransportFactory: () => {
        const bundle = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, root),
          codexArgs: ["--state-file", join(sandbox, "provider.json"), "--terminal-result-file", resultFile, "--request-log", requests],
          runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: codexHome,
          environment: { CODEX_HOME: codexHome, PATH: process.env.PATH }, closeGraceMs: 1_000,
          prpIdentity: { runnerInstanceId, environmentLeaseId, runId: fixture.runId, normalizedSessionId, turnId, itemId },
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } });
        bundles.push(bundle);
        return bundle.transport;
      } });
    try {
      await expect(executePaperclipNativeSession({ db, execution, backend, useRunnerd: true, runnerInstanceId, turnTimeoutMs: 15_000 }))
        .resolves.toMatchObject({ exitCode: 0, timedOut: false });
      // What the provider was sent to start the turn, as it recorded it.
      const turnStarts = (await readFile(requests, "utf8")).split("\n").filter(Boolean)
        .map(line => JSON.parse(line) as { method?: string; params?: { input?: Array<{ text?: string }> } })
        .filter(message => message.method === "turn/start");
      expect(turnStarts).toHaveLength(1);
      const submitted = (turnStarts[0]!.params?.input ?? []).map(item => item.text ?? "").join("\n");
      expect(JSON.parse(submitted).task.prompt).toContain(opening);
      expect(submitted).not.toContain(registered);
    } finally {
      for (const bundle of bundles) await bundle.transport.close().catch(() => undefined);
      vi.unstubAllEnvs();
      await rm(stateBase, { recursive: true, force: true });
    }
  }, 120_000);
});
