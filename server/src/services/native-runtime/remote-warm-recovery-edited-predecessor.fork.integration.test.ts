import { createHash, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, companies, completionContracts, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { matchesRemoteWarmExecution } from "./native-session-executor.js";
import { inspectRemoteWarmSessionRecovery } from "./remote-warm-session-recovery.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Fork (pi_rpc): the warm recovery of a remote conversation now admits a predecessor whose instructions were edited, under the selection's own
// authorization, and the executor then closes it (saving its last turn) and resumes the conversation cold. This is the admission itself, over
// a real database: base (no authorization) refuses and head (the authorization) admits; what the admission reads is the predecessor's own run,
// result, finalization and completed-turn events, and none of them (nor the successor's events) is rewritten, deleted or attributed to
// another run; a predecessor of another agent or task is never admitted, authorization or not.
describeEmbeddedPostgres("warm recovery of a predecessor whose instructions were edited (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID(), environmentId = randomUUID();
  const THREAD = "provider-thread-123";

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("remote-warm-edited-predecessor-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Warm edited predecessor", issuePrefix: "WEP" });
    await db.insert(agents).values([agentId, otherAgentId].map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner" })));
    await db.insert(environments).values({ id: environmentId, name: "Remote", driver: "sandbox" });
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A Pi execution of `runId` whose instructions bundle digests to `instructions`. */
  function piExecution(input: { runId: string; issueId: string; agentId: string; sessionId: string; instructions: string }) {
    const value = buildNativeExecutionInput({
      companyId, runId: input.runId, issue: { id: input.issueId, identifier: "WEP-1", title: "Follow up", description: null, workMode: "standard" },
      taskPrompt: "Only the current turn", agentId: input.agentId,
      workspace: { id: input.runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: input.sessionId, provider: "codex",
      completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    value.provider = { kind: "pi_rpc", model: "fixture/model" };
    value.session.driverKind = "pi_rpc";
    const context = nativeRuntimeContextFixture();
    value.runtimeContext = { ...context, instructions: { ...context.instructions,
      bundle: { ...context.instructions.bundle, digest: createHash("sha256").update(input.instructions).digest("hex") } } };
    value.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(value.runtimeContext);
    return value;
  }

  const events = (runId: string) => db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq);
  const snapshot = async (runId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return JSON.stringify({
      run: { status: run!.status, resultJson: run!.resultJson, profile: run!.runnerProfileJson, nativeSessionId: run!.nativeSessionId },
      results: await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId)),
      finalizations: (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))
        .map(({ updatedAt: _updated, ...rest }) => rest),
      events: await events(runId),
    });
  };

  async function fixture(options: { predecessorAgent?: string } = {}) {
    const issueId = randomUUID(), priorRunId = randomUUID(), runId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const sessionId = randomUUID();
    const identity = { runId: priorRunId, normalizedSessionId: sessionId, runnerInstanceId: randomUUID(), environmentLeaseId: randomUUID(), turnId: "turn", itemId: "item" };
    const controller = await currentNativeControllerIdentity();
    const prior = piExecution({ runId: priorRunId, issueId, agentId: options.predecessorAgent ?? agentId, sessionId, instructions: "one" });
    const current = piExecution({ runId, issueId, agentId, sessionId, instructions: "two" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Follow up", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values([
      { id: priorRunId, companyId, agentId: options.predecessorAgent ?? agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        finishedAt: new Date(0), nativeSessionId: sessionId, runnerProfileJson: { nativeExecutionInput: prior } },
      { id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId }]);
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract/v1",
      policyVersion: "v1", risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {},
      canonicalSha256: "a".repeat(64), createdByActorType: "system", createdByActorId: "test" }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, priorRunId));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId: priorRunId, completionContractId: contract!.id,
      serverFingerprint: priorRunId, schemaStatus: "accepted", resultJson: { terminalState: "succeeded", summary: "the completed turn" }, canonicalSha256: "b".repeat(64) }).returning();
    await db.insert(nativeRunFinalizations).values([
      { runId: priorRunId, companyId, issueId, phase: "committed", resultId: result!.id, controllerBootId: randomUUID(), controllerPid: 2 ** 22 + 1,
        controllerHostHash: controller.hostHash, controllerProcessStartedAt: new Date(0) },
      { runId, companyId, issueId, phase: "observed", leaseOwner: "owner", leaseExpiresAt: new Date(Date.now() + 60_000),
        controllerBootId: controller.bootId, controllerPid: controller.pid }]);
    await db.insert(environmentLeases).values([
      { id: identity.environmentLeaseId, heartbeatRunId: priorRunId, status: "expired" },
      { id: leaseId, heartbeatRunId: runId, status: "active" }].map(lease => ({ ...lease, companyId, environmentId, issueId, provider: "remote",
      providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd: "." } })));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    // The completed turn of the predecessor and one event of the successor, as the run record holds them.
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId: priorRunId, agentId: options.predecessorAgent ?? agentId, seq: 1, eventType: "item.completed", stream: "system", level: "info", message: "the completed turn" },
      { companyId, runId: priorRunId, agentId: options.predecessorAgent ?? agentId, seq: 2, eventType: "run.terminal", stream: "system", level: "info", message: "done" },
      { companyId, runId, agentId, seq: 1, eventType: "native.runtime_selected", stream: "system", level: "info", message: "successor trace" }]);
    const target = { kind: "remote", transport: "sandbox", leaseId, environmentId, providerKey: "remote", remoteCwd: ".",
      sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId } } as never;
    const inspect = (allowPiInstructionChange: boolean | undefined) => inspectRemoteWarmSessionRecovery({
      db, identity, target, execution: current,
      matchesExecution: previous => matchesRemoteWarmExecution(previous, current, { codeModeEnabled: false, allowPiInstructionChange }),
      canReuseProcess: previous => "runtimeContext" in previous && previous.runtimeContext.aggregateDigest === current.runtimeContext.aggregateDigest,
      readControlState: () => ({ identity, commands: [], committedEvents: [{ eventType: "run.terminal", envelope: identity }] }),
      loadCheckpoint: () => ({ identity: { runId: priorRunId, companyId, issueId, agentId: options.predecessorAgent ?? agentId, sessionId },
        driverKind: "pi_rpc", providerSessionId: THREAD, activeTurnId: null, pendingRuntimeRequests: [] }) as never,
    });
    return { priorRunId, runId, inspect };
  }

  it("base refuses the edited predecessor; with the selection's authorization it is admitted as the predecessor's own record", async () => {
    const f = await fixture();
    await expect(f.inspect(undefined)).rejects.toThrow("warm_recovery_refused=execution_mismatch");
    const recovery = await f.inspect(true);
    expect(recovery).not.toBeNull();
    // The predecessor's own execution and checkpoint are what the close saves and the resume continues from; its process is not reused.
    expect(recovery!.previousExecution.binding.runId).toBe(f.priorRunId);
    expect(recovery!.checkpoint.identity.runId).toBe(f.priorRunId);
    expect(recovery!.checkpoint.providerSessionId).toBe(THREAD);
    expect(recovery!.reuseProcess).toBe(false);
    expect(recovery!.identity.runId).toBe(f.priorRunId);
  });

  it("admission and its revalidation keep the predecessor's completed turn, result and finalization, and the successor's trace, as they were", async () => {
    const f = await fixture();
    const before = { prior: await snapshot(f.priorRunId), successor: await snapshot(f.runId) };
    expect(JSON.parse(before.prior).events).toHaveLength(2);
    expect(JSON.parse(before.prior).results).toHaveLength(1);
    const recovery = await f.inspect(true);
    await recovery!.revalidate("owner");
    expect({ prior: await snapshot(f.priorRunId), successor: await snapshot(f.runId) }).toEqual(before);
    // And a refused admission (no authorization) touches nothing either.
    const g = await fixture();
    const untouched = { prior: await snapshot(g.priorRunId), successor: await snapshot(g.runId) };
    await expect(g.inspect(undefined)).rejects.toThrow("warm_recovery_refused=execution_mismatch");
    expect({ prior: await snapshot(g.priorRunId), successor: await snapshot(g.runId) }).toEqual(untouched);
  });

  it("a predecessor of another agent is never admitted, authorization or not", async () => {
    const f = await fixture({ predecessorAgent: otherAgentId });
    await expect(f.inspect(true)).rejects.toThrow("warm_recovery_refused=owner_unsettled");
    await expect(f.inspect(undefined)).rejects.toThrow("warm_recovery_refused=owner_unsettled");
    const [events_] = [await events(f.priorRunId)];
    expect(events_).toHaveLength(2);
    expect(await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(eq(nativeRunResults.runId, f.priorRunId)))).toHaveLength(1);
  });
});
