// Fork suite. A run never reached its computer: the computer's connection endpoint answered HTTP 500 three times.
// The server proves that the task's saved files are unchanged, so it records no save of its own. The hold it leaves is
// still the system's while the fresh continuation can act, and goes to the board once when that is refused or spent.
// Real PostgreSQL, the real executor, Runner execution driver and controller checkpoint; the endpoint is a real HTTP server.
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { environmentRunnerIngressErrorData, JsonRpcCallError, PluginEnvironmentRunnerIngressError } from "@paperclipai/plugin-sdk";
import {
  activityLog, agents, approvals, authUsers, companies, companyMemberships, completionContracts, environmentLeases, environments,
  executionWorkspaces, heartbeatRuns, issueApprovals, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { createLocalEncryptedCipher } from "../secrets/local-encrypted-provider.js";
import { attentionService } from "../services/attention.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { createNativeRunnerExecutionDriver } from "../services/native-runtime/native-runner-execution-driver.js";
import { executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/continuation-ledger.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");

describeAttentionEmbeddedPostgres("the hold of a run that never reached its computer", () => {
  const h = createAttentionServiceHarness();
  let endpoint: Server, root = "", requests = 0;
  beforeAll(async () => {
    root = mkdtempSync(resolve(tmpdir(), "unreached-computer-"));
    endpoint = createServer((_request, response) => { requests += 1; response.writeHead(500).end(); });
    await new Promise<void>(done => endpoint.listen(0, "127.0.0.1", done));
  });
  afterAll(async () => {
    await new Promise(done => endpoint.close(done));
    rmSync(root, { recursive: true, force: true });
  });

  /** Three attempts, each refused by the endpoint. `workspace`: the task's files have a saved version, or it has none. */
  async function neverReached(workspace: "saved version" | "no workspace") {
    const db = h.db;
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), runId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Notes", issuePrefix: `U${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Prepare the notes", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId }).returning();
    const issueId = issue!.id;
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId } }).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const leaseId = randomUUID(), providerLeaseId = randomUUID(), workspaceId = randomUUID(), snapshotId = randomUUID();
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: leaseId });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: workspaceId },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Prepare the notes.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    const [environment] = await db.insert(environments).values({ name: `Computer ${runId}`, driver: "sandbox" }).returning();
    if (workspace === "saved version") await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
      mode: "isolated_workspace", strategyType: "git_worktree", name: "Task workspace", status: "active", providerType: "cloud_sandbox",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId,
          source: { kind: "git", repoUrl: "https://example.invalid/notes", ref: null },
          location: { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd: "/work" }, writerRunId: runId, dirty: true },
        remoteWorkspaceUnchangedBaseline: { schema: "paperclip.remote-workspace-unchanged-baseline.v1", epoch: 1, runId, snapshotId } } });
    await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId, heartbeatRunId: runId,
      ...(workspace === "saved version" ? { executionWorkspaceId: workspaceId } : {}), provider: "daytona", providerLeaseId,
      status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution, ...(workspace === "saved version" ? {
      remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", state: "prepared", workspaceId, epoch: 1, leaseId, providerLeaseId,
        remoteCwd: "/work", snapshotId } } : {}) } }).where(eq(heartbeatRuns.id, runId));

    // The controller's own checkpoint of a Runner that never connected: both start commands are still waiting.
    const identity = { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: workspaceId, runId,
      normalizedSessionId: native.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` };
    const control = new DurablePrpControlPlane({ stateDirectory: resolve(root, runId), identity,
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    let captured!: Parameters<Parameters<typeof control.setCheckpointPersistence>[0]>[0];
    control.setCheckpointPersistence(async checkpoint => { captured = checkpoint; });
    const template = { provider: { kind: "codex", command: "codex", instructions: "fixture" }, authorizedTools: {} };
    control.persistRunAttachTemplate(template);
    control.queueCommand("run.prepare", template);
    control.queueCommand("session.open", { reuse: "same_session" });
    await control.flushCheckpoint();
    const cipher = createLocalEncryptedCipher("write");
    await db.insert(nativeRunnerCheckpoints).values([...captured.records].map(([part, contents]) => ({ companyId, issueId, runId, part,
      material: cipher.encrypt(JSON.stringify({ companyId, issueId, runId, part, contents })) })));

    // The computer's provider asks its endpoint and reports the refusal the way a provider plug-in does.
    const target = { kind: "remote", transport: "sandbox", remoteCwd: "/work", leaseId, providerKey: "daytona",
      effectiveCapabilities: { runnerWebSocketIngress: true },
      getRunnerIngressEndpoint: async () => {
        const response = await fetch(`http://127.0.0.1:${(endpoint.address() as AddressInfo).port}/`);
        throw new JsonRpcCallError({ code: -32000, message: "endpoint refused", data: environmentRunnerIngressErrorData(
          new PluginEnvironmentRunnerIngressError({ phase: "private_preview", httpStatus: response.status })) });
      } } as unknown as AdapterExecutionTarget;
    const driver = createNativeRunnerExecutionDriver({ target, binding: { companyId, issueId, agentId, runId }, runnerIngressAuthorized: true,
      prepareRemote: async () => {} });
    const connect = async () => { await driver.controlPlaneRegistration!(control as never, identity as never); throw new Error("unreachable"); };
    const coordinator = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    let leaseOwner: string | undefined;
    const before = requests;
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      await expect(executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, leaseOwner, useRunnerd: true,
        runnerExecutionTarget: target, backend: { descriptor: connect, openSession: connect } as never })).rejects.toThrow("HTTP 500");
      if (attempt === 3) break;
      const retry = await coordinator();
      expect(retry).toMatchObject({ phase: "retryable_failure", failureDetail: { recoveryMode: "bootstrap_retry" } });
      leaseOwner = (await claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: native.runnerInstanceId,
        now: retry.nextAttemptAt!, onError: error => { throw error; } }))[0]!.leaseOwner;
    }
    await control.stop();
    expect(requests - before, "each attempt asked the endpoint").toBeGreaterThanOrEqual(3);
    expect(await coordinator()).toMatchObject({ phase: "terminal_failure", failureCode: "native_session_retry_exhausted",
      failureDetail: { originalFailureCode: "runner_ingress_acquisition_failed" } });
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const hold = async () => (await holds()).find(row => row.cause === "native_session_retry_exhausted")!;
    expect((await holds()).filter(row => row.fingerprint === `native-workspace:${runId}`), "no save of its own").toEqual([]);
    /** What a person is shown about this task, in their own view and in the company's, each thing once. */
    const cards = async () => [...new Set((await Promise.all((["mine", "company"] as const).map(async view =>
      (await attentionService(db).list(companyId, { userId, view })).items
        .filter(item => item.subject.id === issueId || item.relatedIssue?.id === issueId).map(item => item.sourceKind)))).flat())];
    const handOffs = async () => (await db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off")))).map(row => row.details?.reason);
    const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status;
    /** The pass reads the real clock too, so time goes on by moving everything recorded about the task into the past. */
    const moveBack = async (minutes: number) => {
      const by = Math.round(minutes * 60_000), earlier = sql.raw(`interval '${by} milliseconds'`);
      await db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - ${earlier}` }).where(eq(activityLog.entityId, issueId));
      await db.update(heartbeatRuns).set({ createdAt: sql`${heartbeatRuns.createdAt} - ${earlier}`, startedAt: sql`${heartbeatRuns.startedAt} - ${earlier}`,
        finishedAt: sql`${heartbeatRuns.finishedAt} - ${earlier}` }).where(eq(heartbeatRuns.id, runId));
      for (const row of await holds()) {
        const check = row.evidence.freshContinuationCheck as { checkedAt: number; nextCheckAt: number | null } | undefined;
        await db.update(issueRecoveryActions).set({ createdAt: sql`${issueRecoveryActions.createdAt} - ${earlier}`,
          ...(check ? { evidence: { ...row.evidence, freshContinuationCheck: { ...check, checkedAt: check.checkedAt - by,
            nextCheckAt: check.nextCheckAt === null ? null : check.nextCheckAt - by } } } : {}) }).where(eq(issueRecoveryActions.id, row.id));
      }
    };
    return { companyId, issueId, runId, leaseId, coordinator, holds, hold, cards, handOffs, status, moveBack };
  }

  it("stays the system's, asks nobody, and the fresh continuation goes on with the task", async () => {
    const f = await neverReached("saved version");
    expect.soft(await f.cards(), "cards while the system can still act").toEqual([]);
    expect.soft(await f.hold()).toMatchObject({ status: "active", ownerType: "system" });
    expect.soft((await f.coordinator()).failureDetail?.recoveryOwner).toEqual({ kind: "system" });
    await settleUnrecoverableExecutions(h.db);
    expect(await f.hold()).toMatchObject({ status: "resolved", outcome: "restored", ownerType: "system",
      evidence: { freshContinuation: { sourceRunId: f.runId } } });
    expect(await f.status()).toBe("todo");
    expect(await f.cards()).toEqual([]);
    expect(await f.handOffs()).toEqual([]);
  }, 60_000);

  // The task used its automatic continuations of this hour. The system books its next look for when the oldest of them
  // leaves the hour: 57 minutes on, past the 30-minute bound of a hold, or 28.5 minutes on, before it.
  it.each([57, 28.5])("asks nobody while its own next look is booked %s minutes on, and goes on with the task then", async minutes => {
    const f = await neverReached("saved version");
    const made = (await f.hold()).createdAt.getTime();
    await h.db.insert(activityLog).values(Array.from({ length: 6 }, (_, index) => ({ companyId: f.companyId, actorType: "system" as const,
      actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: f.issueId, details: { outcome: "queued" },
      createdAt: new Date(made + (index ? 59 : minutes) * 60_000 - 60 * 60_000) })));
    await settleUnrecoverableExecutions(h.db);
    expect.soft((await f.hold()).evidence.freshContinuationCheck).toMatchObject({ kind: "backoff", nextCheckAt: made + minutes * 60_000 });
    let minute = 0;
    for (const at of [10, 29, 30, 31, minutes - 1, minutes].filter(at => at <= minutes).sort((a, b) => a - b)) {
      await f.moveBack(at - minute);
      minute = at;
      await settleUnrecoverableExecutions(h.db);
      expect.soft(await f.cards(), `cards ${at} minutes after the hold`).toEqual([]);
    }
    expect(await f.hold()).toMatchObject({ status: "resolved", outcome: "restored", ownerType: "system",
      evidence: { freshContinuation: { sourceRunId: f.runId } } });
    expect(await f.status()).toBe("todo");
    expect(await f.handOffs()).toEqual([]);
  }, 60_000);

  it("goes to the board once when the continuation is refused", async () => {
    const f = await neverReached("saved version");
    const [approval] = await h.db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval", status: "pending", payload: {} }).returning();
    await h.db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    await settleUnrecoverableExecutions(h.db);
    await settleUnrecoverableExecutions(h.db);
    expect(await f.hold()).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    expect(await f.handOffs()).toEqual(["recovery_refused"]);
    expect(await f.cards(), "one card: the task is blocked and needs its person").toHaveLength(1);
  }, 60_000);

  it("goes to the board once when the continuation is spent", async () => {
    const f = await neverReached("saved version");
    // The task used all its automatic continuations of this hour, and of the next one, so the system can only wait.
    const minutes = (count: number) => new Date(Date.now() + count * 60_000);
    await h.db.insert(activityLog).values([0, 50].flatMap(at => Array.from({ length: 6 }, () => ({ companyId: f.companyId, actorType: "system" as const,
      actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: f.issueId, details: { outcome: "queued" },
      createdAt: minutes(at) }))));
    await settleUnrecoverableExecutions(h.db);
    const waiting = await f.hold();
    expect(waiting).toMatchObject({ status: "active", ownerType: "system", evidence: { freshContinuationCheck: { kind: "backoff" } } });
    expect(await f.cards()).toEqual([]);
    // Past the 30 minutes, and past the system's own next check.
    const { nextCheckAt } = waiting.evidence.freshContinuationCheck as { nextCheckAt: number };
    for (const seconds of [1, 150, 151]) await settleUnrecoverableExecutions(h.db, new Date(nextCheckAt + seconds * 1_000));
    expect(await f.hold()).toMatchObject({ status: "active", ownerType: "board" });
    expect(await f.handOffs()).toEqual(["recovery_time_bound"]);
    expect(await f.cards()).toEqual(["recovery_action"]);
  }, 60_000);

  it("control: without a proof of unchanged files and without a save the hold stays the board's", async () => {
    const f = await neverReached("no workspace");
    expect(await f.hold()).toMatchObject({ status: "active", ownerType: "board" });
    expect(await f.cards()).toEqual(["recovery_action"]);
  }, 60_000);
});
