import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { completionContracts, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { expect, vi } from "vitest";
import { createNativeSessionBackend, createRunnerdCodexTransport, canonicalNativeRuntimeContextDigest, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { renderMaskedGitHubReviewOpening } from "../chat-channels/github/review-opening-context.js";
import { providerInputRedactor } from "../provider-input-redaction.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { closeIdleWarmNativeSessionsForRestart, detachNativeSessionsForRestart, executePaperclipNativeSession, NativeControllerDetachedForRestartError,
  scopedRunnerdStateRoot } from "./native-session-executor.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const SECTION = "## GitHub pull request, read when this run started (untrusted provider data)";

type ProviderRequest = { method?: string; params?: { input?: Array<{ text?: string }> } };
const submittedText = (request: ProviderRequest) => (request.params?.input ?? []).map(item => item.text ?? "").join("\n");

/**
 * A GitHub review's opening (the PR's first reads, masked and bounded at run preparation) as the provider receives it:
 * the real runner (paperclip-runnerd) dispatches each run's native input to the repository's Codex protocol fixture,
 * which records every request it is sent. The review's first run submits a fresh turn; the next run on the same
 * conversation reuses the warm session and submits the compact continuation. Both carry the masked section.
 */
describeEmbeddedPostgres("a GitHub review's opening on the turns the runner submits", () => {
  const environment = nativeRestartFixture();

  realProcessIt("reaches the provider masked on a submitted fresh turn and on the compact resumed turn after it", async () => {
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

    // A warm session, so the next run on the conversation resumes the provider's thread.
    const lifecyclePolicy = { mode: "warm" as const, idleTimeoutMs: 60_000 };
    const issueRef = { id: issueId, identifier: "NRR-GH", title: issue!.title, description: null, workMode: "standard" };
    const completionContract = { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1" as const,
      contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) };
    const first = buildNativeExecutionInput({
      companyId, agentId, runId: fixture.runId, provider: "codex", issue: issueRef,
      taskPrompt: "Review the pull request once.",
      wakePayload: { githubReviewOpening: opening, reason: "issue_assigned", issue: { id: issueId } },
      workspace: { id: fixture.runId, cwd: sandbox, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext, lifecyclePolicy, completionContract,
    });
    const resultFile = join(sandbox, "fixture-result.json");
    const requests = join(sandbox, "provider-requests.log");
    await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Reviewed.", completionClaim: { contractRevision: first.completionContract.contract.revision,
        objectiveSatisfied: true, criteria: first.completionContract.contract.criteria.map(criterion => ({
          criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: first } })
      .where(eq(heartbeatRuns.id, fixture.runId));

    const bundles: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const runTurn = (execution: typeof first, native: typeof fixture.native) => {
      const root = scopedRunnerdStateRoot(execution);
      const { runnerInstanceId, environmentLeaseId, normalizedSessionId, turnId, itemId } = native;
      const runId = execution.binding.runId;
      const backend = createNativeSessionBackend(execution, { runnerInstanceId,
        environment: { CODEX_HOME: codexHome, PATH: process.env.PATH },
        codexTransportFactory: () => {
          const bundle = createRunnerdCodexTransport({ ...environment.transportOptions({ ...fixture, runId: runId as typeof fixture.runId, native }, root),
            codexArgs: ["--state-file", join(sandbox, "provider.json"), "--terminal-result-file", resultFile, "--request-log", requests],
            runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: codexHome,
            environment: { CODEX_HOME: codexHome, PATH: process.env.PATH }, closeGraceMs: 1_000,
            prpIdentity: { runnerInstanceId, environmentLeaseId, runId, normalizedSessionId, turnId, itemId }, lifecyclePolicy,
            // The warm runner registers each run it attaches, as the server's executor does.
            controlPlaneRegistration: (authority: Parameters<typeof registerRunnerPrpAuthority>[0]["authority"], identity?: { runId: string }) =>
              registerRunnerPrpAuthority({ companyId, runId: identity?.runId ?? runId, authority }) });
          bundles.push(bundle);
          return bundle.transport;
        } });
      return executePaperclipNativeSession({ db, execution, backend, useRunnerd: true, runnerInstanceId, turnTimeoutMs: 15_000 });
    };
    // What the provider was sent, as it recorded it.
    const providerRequests = async () => (await readFile(requests, "utf8")).split("\n").filter(Boolean)
      .map(line => JSON.parse(line) as ProviderRequest);
    try {
      // The review's first run: a fresh turn, its task prompt carries the section.
      await expect(runTurn(first, fixture.native)).resolves.toMatchObject({ exitCode: 0, timedOut: false });
      const freshStarts = (await providerRequests()).filter(message => message.method === "turn/start");
      expect(freshStarts).toHaveLength(1);
      const fresh = submittedText(freshStarts[0]!);
      expect(JSON.parse(fresh).task.prompt).toContain(opening);
      expect(fresh).not.toContain(registered);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));

      // The next run on the same conversation: a new comment on the pull request, the same provider session.
      const nextRunId = randomUUID();
      const [nextRun] = await db.insert(heartbeatRuns).values({ id: nextRunId, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
        nativeSessionId: fixture.native.normalizedSessionId, runnerInstanceId: fixture.native.runnerInstanceId }).returning();
      await db.update(issues).set({ executionRunId: nextRunId }).where(eq(issues.id, issueId));
      const nextNative = await prepareNativeHeartbeatRun({ db, run: nextRun!,
        issue: { id: issueId, title: issue!.title, description: null, reviewPolicy: null }, environmentLeaseId: fixture.native.environmentLeaseId });
      await db.insert(nativeRunFinalizations).values({ runId: nextRunId, companyId, issueId, phase: "observed" });
      const message = { id: "comment-2", body: "Please look again at the new head.", authorType: "user", authorId: "owner-user",
        createdByRunId: null, createdAt: "2026-12-18T21:00:00.000Z", updatedAt: "2026-12-18T21:00:00.000Z", deleted: false, sourceTrust: null };
      const resumed = buildNativeExecutionInput({
        companyId, agentId, runId: nextRunId, provider: "codex", issue: issueRef,
        taskPrompt: "Review the pull request again.", resumedSession: true,
        previousTurn: { runId: fixture.runId, task: issueRef, nativeExecutionInput: first },
        wakePayload: { githubReviewOpening: opening, reason: "External chat message received", externalChatProvider: "github",
          checkedOutByHarness: true, issue: issueRef, comments: [{ ...message, author: { type: "user", id: "owner-user" } }],
          commentIds: [message.id], latestCommentId: message.id, commentWindow: { requestedCount: 1, includedCount: 1, missingCount: 0 },
          executionContinuation: { version: 1, companyId, issueId, objective: message.body,
            trigger: { reason: "External chat message received", interactionId: null, sourceRunId: null },
            originCommentIds: [], messages: [message], resumeDelta: { baseRunId: fixture.runId, messages: [message] },
            interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
            coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null } } },
        workspace: { id: nextRunId, cwd: sandbox, repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext, lifecyclePolicy, completionContract,
      });
      const [nextProfile] = await db.select({ runnerProfileJson: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, nextRunId));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...nextProfile!.runnerProfileJson, nativeExecutionInput: resumed } })
        .where(eq(heartbeatRuns.id, nextRunId));
      await expect(runTurn(resumed, nextNative)).resolves.toMatchObject({ exitCode: 0, timedOut: false });
      const all = await providerRequests();
      // One provider thread for both runs: the second turn went to the resumed session.
      expect(all.filter(request => request.method === "thread/start")).toHaveLength(1);
      const starts = all.filter(request => request.method === "turn/start");
      expect(starts).toHaveLength(2);
      const compact = submittedText(starts[1]!);
      const envelope = JSON.parse(compact) as { schema: string; events: string };
      expect(envelope.schema).toBe("paperclip.native-continuation.v1");
      // The compact continuation, not the bootstrap prompt, carries the section.
      expect(JSON.parse(envelope.events).pullRequest).toBe(opening);
      expect(compact).not.toContain("## Paperclip Wake Payload");
      expect(compact).not.toContain(registered);
    } finally {
      // The warm session this case left idle is closed with its runner.
      await closeIdleWarmNativeSessionsForRestart().catch(() => undefined);
      for (const bundle of bundles) await bundle.transport.close().catch(() => undefined);
      vi.unstubAllEnvs();
      await rm(stateBase, { recursive: true, force: true });
    }
  }, 120_000);
  realProcessIt("keeps the submitted turn the only one the provider gets when the controller dies after submitting it", async () => {
    const fixture = await environment.seedRun("GH-OPENING-RESTART");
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
    const registered = `registered-${"k".repeat(30)}`;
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
    expect(opening).not.toContain(registered);
    const lifecyclePolicy = { mode: "per_turn" as const, idleTimeoutMs: null };
    const execution = buildNativeExecutionInput({
      companyId, agentId, runId: fixture.runId, provider: "codex",
      issue: { id: issueId, identifier: "NRR-GH", title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Review the pull request once.",
      wakePayload: { githubReviewOpening: opening, reason: "issue_assigned", issue: { id: issueId } },
      workspace: { id: fixture.runId, cwd: sandbox, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: fixture.native.normalizedSessionId, runtimeContext, lifecyclePolicy,
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
    });
    const requests = join(sandbox, "provider-requests.log");
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, fixture.runId));
    const bundles: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const root = scopedRunnerdStateRoot(execution);
    // The provider keeps the submitted turn open; the second runner resumes the same provider thread.
    const backend = (resuming: boolean) => {
      const { runnerInstanceId, environmentLeaseId, normalizedSessionId, turnId, itemId } = fixture.native;
      return createNativeSessionBackend(execution, { runnerInstanceId,
        environment: { CODEX_HOME: codexHome, PATH: process.env.PATH },
        codexTransportFactory: () => {
          const bundle = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, root),
            codexArgs: ["--state-file", join(sandbox, "provider.json"), "--request-log", requests,
              ...(resuming ? [] : ["--linger-after-turn-start"])],
            runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: codexHome,
            environment: { CODEX_HOME: codexHome, PATH: process.env.PATH }, closeGraceMs: 1_000,
            prpIdentity: { runnerInstanceId, environmentLeaseId, runId: fixture.runId, normalizedSessionId, turnId, itemId }, lifecyclePolicy,
            ...(resuming ? { resumeDynamicTools: [] } : {}) });
          bundles.push(bundle);
          return bundle.transport;
        } });
    };
    const providerRequests = async () => (await readFile(requests, "utf8").catch(() => "")).split("\n").filter(Boolean)
      .map(line => JSON.parse(line) as ProviderRequest);
    try {
      // The run submits its turn: the provider accepts it and keeps it open.
      const first = executePaperclipNativeSession({ db, execution, backend: backend(false), useRunnerd: true,
        runnerInstanceId: fixture.native.runnerInstanceId, turnTimeoutMs: 60_000 }).then(() => null, (error: unknown) => error);
      await waitForCondition("the provider to receive the submitted turn",
        async () => (await providerRequests()).some(request => request.method === "turn/start"), 30_000);
      const submittedStarts = (await providerRequests()).filter(request => request.method === "turn/start");
      expect(submittedStarts).toHaveLength(1);
      const submitted = submittedStarts.map(submittedText).join("\n");
      expect(JSON.parse(submitted).task.prompt).toContain(opening);
      expect(submitted).not.toContain(registered);
      // The controller dies with the turn in flight: its execution is detached, its runner is killed, and its boot ends.
      expect((await detachNativeSessionsForRestart([fixture.runId])).detachedRunIds).toEqual([fixture.runId]);
      await stopOwnedProcessGroup(bundles[0]!.evidence().runnerPid, root);
      expect(await first).toBeInstanceOf(NativeControllerDetachedForRestartError);
      await db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerPid: 2_000_000_001 })
        .where(eq(nativeRunFinalizations.runId, fixture.runId));
      const [interrupted] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
      const traceBefore = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, fixture.runId)).orderBy(heartbeatRunEvents.seq);
      expect(traceBefore.length).toBeGreaterThan(0);
      const requestsBefore = (await providerRequests()).length;
      // The successor claims the same run as a dead runner after provider work, and resumes it with its stored input.
      const [claim] = await claimNativeRestartRecoveries({ db, controller: await currentNativeControllerIdentity(),
        restartKind: "hard", runIds: [fixture.runId] });
      expect(claim).toMatchObject({ kind: "resume_dead_runner", runId: fixture.runId });
      const resumedInput = parseNativeExecutionInput((interrupted.runnerProfileJson as Record<string, unknown>).nativeExecutionInput);
      expect(resumedInput).toEqual(execution);
      // The resumed runner waits on the turn already in flight, which the provider never finishes here, so the run ends
      // at its turn timeout and at nothing else: any other failure after the resume request fails this case.
      await expect(executePaperclipNativeSession({ db, execution: resumedInput, backend: backend(true), useRunnerd: true,
        runnerInstanceId: fixture.native.runnerInstanceId, turnTimeoutMs: 3_000,
        leaseOwner: (claim as { leaseOwner: string }).leaseOwner, restartRecovery: claim as never }))
        .rejects.toThrow(new Error("native session timed out after 3000ms"));
      // The resumed runner reopened the same provider thread and sent no new turn: the turn submitted before the restart,
      // with its masked section, stays the only one the provider got for this run.
      const resumed = (await providerRequests()).slice(requestsBefore).map(request => request.method);
      expect(resumed).toContain("thread/resume");
      expect(resumed).not.toContain("thread/start");
      expect(resumed).not.toContain("turn/start");
      expect((await providerRequests()).filter(request => request.method === "turn/start")).toHaveLength(1);
      // The run record keeps the stored input and the trace from before the restart.
      const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
      expect((after.runnerProfileJson as Record<string, unknown>).nativeExecutionInput).toEqual(
        (interrupted.runnerProfileJson as Record<string, unknown>).nativeExecutionInput);
      const traceAfter = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, fixture.runId)).orderBy(heartbeatRunEvents.seq);
      expect(traceAfter.slice(0, traceBefore.length)).toEqual(traceBefore);
      expect(JSON.stringify(traceAfter)).not.toContain(registered);
    } finally {
      for (const bundle of bundles) await bundle.transport.close().catch(() => undefined);
      for (const bundle of bundles) await stopOwnedProcessGroup(bundle.evidence().runnerPid, root).catch(() => undefined);
      vi.unstubAllEnvs();
      await rm(stateBase, { recursive: true, force: true });
    }
  }, 120_000);
});
