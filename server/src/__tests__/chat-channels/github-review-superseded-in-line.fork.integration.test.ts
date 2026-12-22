import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, completionContracts, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults,
  workspaceOperations } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { recordRequiredWorkspaceRestoreFailure } from "../../services/legacy-execution-recovery.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../../services/native-runtime/completion-contracts.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { createSystemRecovery } from "../../services/system-recovery-state.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A newer push arrives while the older review request still waits in the line. The older run then starts in its remote
// environment, its first read is refused, and the system stops it. The newer request must start by itself, once.
// Webhooks, inbound admission, the refusal, the Stop, the release and every recovery pass are the real ones. The remote
// provider is not: its stop receipt, the run's committed cancellation and its saved files are written here.
describeEmbeddedPostgres("a newer push behind a review request that still waits in the line", () => {
  const h = createChatChannelHarness();
  const github = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, github);

  type Form = "the hold stays active" | "the hold is closed at once";

  async function supersededInLine(options: { form: Form; pushes: number; files: boolean }) {
    const db = h.db;
    resetBacklogContinuationPacingForTests(db);
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    const heartbeat = heartbeatService(db);
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(async () => { await heartbeat.drainActiveRunExecutions(); vi.unstubAllEnvs(); });
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    // The agent is busy, so the older request waits in the line. It stays busy: what is admitted later stays queued.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() });
    f.wakeup.mockImplementation((id, options) => heartbeat.wakeup(id, { ...options, allowRunCoalescing: false }));
    let head = "e".repeat(40);
    const pull = () => ({ number: 418, title: "Review", body: "", state: "open", draft: false,
      base: { sha: "a".repeat(40), ref: "master" }, head: { sha: head }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
    f.setSupplementalProviderFetch(async input => String(input).endsWith("/pulls/418") ? Response.json(pull()) : undefined);
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)).orderBy(agentWakeupRequests.requestedAt);
    const deliver = async (action: "opened" | "synchronize", sha: string) => {
      const known = new Set((await wakes()).map(wake => wake.id));
      head = sha;
      expect((await f.service.handleWebhook(f.endpoint.publicId, "github", github.signedGitHubWebhookRequest({ event: "pull_request",
        delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: { action, installation: { id: 2468 },
          sender: { id: 42, login: "octocat" }, pull_request: pull(), repository: { id: 97531, full_name: "paperclipai/paperclip",
            name: "paperclip", owner: { id: 1357, login: "paperclipai" } } } }))).status).toBe(202);
      await expect.poll(async () => (await wakes()).filter(wake => !known.has(wake.id)), { timeout: 10_000 }).toHaveLength(1);
      const wake = (await wakes()).find(row => !known.has(row.id))!;
      await expect.poll(async () => (await h.readChatActionsById(wake.id))[0]?.status, { timeout: 10_000 }).toBe("processed");
      return wake.id;
    };
    const olderId = await deliver("opened", head);
    const older = (await wakes()).find(wake => wake.id === olderId)!;
    const runId = older.runId!;
    expect((await h.readHeartbeatRunsById(runId))[0]).toMatchObject({ status: "queued" });
    const pushes: string[] = [];
    for (let i = 0; i < options.pushes; i += 1) pushes.push(await deliver("synchronize", String(i + 1).repeat(40)));
    const newestId = pushes.at(-1)!;
    const issueId = (await h.readChatConversationsByEndpointId(f.endpoint.id))[0]!.issueId!;

    // The older request comes to its turn: its run starts in a remote environment.
    const workspaceId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID(), environmentId = randomUUID();
    const remoteCwd = `/sandbox/.paperclip-workspaces/${workspaceId}`;
    const remote = { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId, providerLeaseId, remoteCwd, epoch: 1 };
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" }).returning();
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.insert(environments).values({ id: environmentId, name: `Review ${environmentId}`, driver: "sandbox" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "remote", name: "Review", providerType: "remote", providerRef: remoteCwd,
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId, leaseId, providerLeaseId, remoteCwd }, writerRunId: runId, dirty: true } } });
    const lease = { id: leaseId, companyId, issueId, heartbeatRunId: runId, provider: "fake", providerLeaseId };
    const [leased] = await db.insert(environmentLeases).values({ ...lease, environmentId, executionWorkspaceId: workspaceId, status: "active",
      leasePolicy: "ephemeral", metadata: { remoteCwd, driver: "sandbox" } }).returning();
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, issueId, startedAt: new Date(),
      runtimeModeResolvedAt: new Date(), completionContractId: contract!.id, runnerProfileJson: { ...source!.runnerProfileJson,
        ...(options.files ? { remoteWorkspace: { ...remote, state: "prepared", snapshotId: null } } : {}) } }).where(eq(heartbeatRuns.id, runId));
    await db.update(agentWakeupRequests).set({ status: "claimed" }).where(eq(agentWakeupRequests.id, olderId));
    await db.update(issues).set({ executionWorkspaceId: workspaceId, status: "in_progress", executionRunId: runId, checkoutRunId: runId,
      executionAgentNameKey: "maya", executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    /** The finalizer accepts and commits the cancellation. It gives the task no new direction. */
    const cancellationResult = async () => (await db.insert(nativeRunResults).values({ companyId, issueId, runId,
      completionContractId: contract!.id, serverFingerprint: runId, schemaStatus: "accepted", canonicalSha256: randomUUID(),
      resultJson: { terminal: { runTerminalState: "cancelled", turnTerminalState: "cancelled" } } }).returning())[0]!.id;
    const accepted = options.form === "the hold stays active" ? await cancellationResult() : null;
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: accepted ? "workspace_finalizing" : "observed", resultId: accepted });

    // Its first read is refused, and the system stops it.
    const review = githubChatReviewService(db, f.providerFetch, id => heartbeat.cancelRun(id,
      "A replacement GitHub review is queued for the current head",
      { expectedStatus: "running", errorCode: "github_review_superseded", suppressImmediateRecovery: true }));
    await expect(review.execute({ companyId, issueId, agentId, runId }, "read_pull_request", { section: "metadata" }))
      .rejects.toMatchObject({ details: { reasonCode: "github_review_superseded", newerReviewQueued: true } });
    const [stopped] = await h.readHeartbeatRunsById(runId);
    expect(stopped).toMatchObject({ status: "cancelled", errorCode: "github_review_superseded" });
    if (options.files) await recordRequiredWorkspaceRestoreFailure(db, stopped!, { workspaceRestoreFailure: "restore_failed" }, leased!);
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const continuation = async () => (await holds()).find(row => row.fingerprint === `native-continuation:${runId}`);
    // The recovery pass runs within seconds, before or after the finalizer commits.
    await settleUnrecoverableExecutions(db);
    expect((await continuation())?.status).toBe(accepted ? "active" : "resolved");
    await db.update(nativeRunFinalizations).set({ phase: "committed", resultId: accepted ?? await cancellationResult(), leaseOwner: null })
      .where(eq(nativeRunFinalizations.runId, runId));
    const pass = async () => {
      await settleUnrecoverableExecutions(db);
      await continueHeldExecutions(db);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    };
    await pass();
    const started = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.issueId, issueId)))).filter(run => run.id !== runId);
    // The old environment has no stop receipt yet: nothing starts beside it.
    expect(await started()).toEqual([]);

    const resume = async () => heartbeat.resumeRemoteStopComments((await h.readHeartbeatRunsById(runId))[0]!);
    const environmentStops = async () => {
      await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(), metadata: { remoteCwd,
        driver: "sandbox", remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId, state: "destroyed" }) } })
        .where(eq(environmentLeases.id, leaseId));
      await resume();
    };
    /** Recovery has saved the files that the old run left. */
    const filesSaved = async () => {
      const snapshotId = randomUUID(), sha256 = "c".repeat(64);
      const files = (await holds()).find(row => row.fingerprint === `native-workspace:${runId}`)!;
      expect(files).toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" } } });
      await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(), sourceRunId: runId, generation: 1, epoch: 1, status: "committed", sha256 });
      await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1,
        snapshotId, source: { kind: "empty" }, location: null, writerRunId: null, dirty: false } } }).where(eq(executionWorkspaces.id, workspaceId));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...source!.runnerProfileJson,
        remoteWorkspace: { ...remote, state: "saved", snapshotId } } }).where(eq(heartbeatRuns.id, runId));
      const [saved] = await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
        phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(), metadata: { recoveryActionId: files.id, leaseId,
          providerLeaseId, snapshotId, generation: 1, sha256, storage: "remote_workspace", epoch: 1 } }).returning();
      await db.update(issueRecoveryActions).set({ evidence: { ...files.evidence, systemRecovery: { ...createSystemRecovery(runId),
        state: "complete", phase: "reconcile_effects", attempts: 1, preservationOperationIds: [saved!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1,
        attemptLimit: 6, retryable: true, requestIds: [] } } }).where(eq(issueRecoveryActions.id, files.id));
      await resume();
    };
    return { db, issueId, newestId, pushes, started, wakes, holds, pass, environmentStops, filesSaved,
      task: async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!,
      blockedChanges: async () => (await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
        eq(activityLog.action, "issue.updated")))).filter(row => row.details?.status === "blocked") };
  }

  it.each((["the hold is closed at once", "the hold stays active"] as const).flatMap(form => [
    { form, pushes: 1, files: true }, { form, pushes: 2, files: true }, { form, pushes: 1, files: false },
  ]))("starts the newest parked request by itself, once ($form, newer pushes: $pushes, files to save: $files)", async options => {
    const f = await supersededInLine(options);
    await f.environmentStops();
    await f.pass();
    if (options.files) {
      // Stopped, but its files are still being saved: they keep their hold, and nothing starts on their workspace.
      expect(await f.started()).toEqual([]);
      await f.filesSaved();
      await f.pass();
    }
    await f.pass();
    expect((await f.started()).map(run => [run.wakeupRequestId, run.status])).toEqual([[f.newestId, "queued"]]);
    expect((await f.task()).status).not.toBe("blocked");
    expect(await f.blockedChanges()).toEqual([]);
    expect((await f.holds()).filter(row => ["active", "escalated"].includes(row.status))).toEqual([]);
  }, 60_000);
});
