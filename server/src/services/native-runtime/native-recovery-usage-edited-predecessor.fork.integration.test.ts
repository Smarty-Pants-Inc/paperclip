import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, companies, completionContracts, costEvents, createDb, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, runUsageReceipts,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { accountRunCost } from "../run-cost-accounting.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { createNativeRecoveryUsageDelivery } from "./native-recovery-usage-delivery.js";
import { createNativeUsageDelivery } from "./native-usage-delivery.js";
import { matchesRemoteWarmExecution } from "./native-session-executor.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Fork (pi_rpc): the warm recovery of an edited predecessor now also lets the successor drain the predecessor's usage (the recovery's
// accounting uses the same matcher). Over a real database and the real delivery: the predecessor's usage is charged exactly once however often
// the Runner replays it, and a source that is not the admitted predecessor (another agent's run, an event of another run, the current run
// itself) is refused. Without the selection's authorization the edited predecessor's usage is refused (base).
describeEmbeddedPostgres("recovery usage of a predecessor whose instructions were edited (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
  const provider = { kind: "pi_rpc" as const, model: "fixture/model" };
  const billing = { provider: "openai", biller: "openai", billingType: "metered_api" as const };

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("native-recovery-usage-edited-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Recovery usage", issuePrefix: "RUE" });
    await db.insert(agents).values([agentId, otherAgentId].map(id => ({ id, companyId, name: id, adapterType: "paperclip_runner" })));
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  function piExecution(input: { runId: string; issueId: string; sessionId: string; instructions: string }) {
    const value = buildNativeExecutionInput({
      companyId, runId: input.runId, issue: { id: input.issueId, identifier: "RUE-1", title: "Follow up", description: null, workMode: "standard" },
      taskPrompt: "Only the current turn", agentId,
      workspace: { id: input.runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: input.sessionId, provider: "codex",
      completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    value.provider = provider;
    value.session.driverKind = "pi_rpc";
    const context = nativeRuntimeContextFixture();
    value.runtimeContext = { ...context, instructions: { ...context.instructions,
      bundle: { ...context.instructions.bundle, digest: createHash("sha256").update(input.instructions).digest("hex") } } };
    value.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(value.runtimeContext);
    return value;
  }

  const event = (source: { runId: string; runnerInstanceId: string; sessionId: string }, sequence: number, type: string): PrpEvent => ({
    schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: source.runnerInstanceId,
    sourceEventId: `usage-${sequence}`, sourceSeq: sequence, priority: 0, runId: source.runId,
    normalizedSessionId: source.sessionId, turnId: "turn-1", emittedAt: new Date().toISOString(), eventType: type,
    payload: type === "usage.reported" ? { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: { inputTokens: 120, outputTokens: 10, providerCostUsd: 0.25 } } : {},
  } as PrpEvent);

  /** A finished predecessor (instructions "one") that charged one report and its terminal, and the current run (instructions "two"). */
  async function fixture() {
    const issueId = randomUUID(), priorRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID();
    const prior = piExecution({ runId: priorRunId, issueId, sessionId, instructions: "one" });
    const current = piExecution({ runId, issueId, sessionId, instructions: "two" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Follow up", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values([
      { id: priorRunId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId,
        runnerInstanceId, costAccountingPending: true, runnerProfileJson: { nativeExecutionInput: prior } },
      { id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId }]);
    const source = { runId: priorRunId, runnerInstanceId, sessionId };
    const owner = await createNativeUsageDelivery(db, { companyId, runId: priorRunId, runnerInstanceId, provider, billing });
    const report = event(source, 1, "usage.reported"), done = event(source, 2, "turn.completed");
    await owner.capture(report);
    await owner.capture(done);
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract/v1",
      policyVersion: "v1", risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {},
      canonicalSha256: "a".repeat(64), createdByActorType: "system", createdByActorId: "test" }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, priorRunId));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId: priorRunId, completionContractId: contract!.id,
      serverFingerprint: priorRunId, schemaStatus: "accepted", resultJson: { terminalState: "succeeded" }, canonicalSha256: "b".repeat(64) }).returning();
    await db.insert(nativeRunFinalizations).values({ runId: priorRunId, companyId, issueId, phase: "committed", resultId: result!.id,
      controllerBootId: randomUUID(), controllerPid: 2 ** 22 + 1, controllerHostHash: "h", controllerProcessStartedAt: new Date(0) });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, priorRunId));
    expect(await accountRunCost(db, priorRunId)).toBe(true);
    const identity = { runId: priorRunId, runnerInstanceId, environmentLeaseId: randomUUID(), normalizedSessionId: sessionId, turnId: "turn", itemId: "item" };
    const recovery = (allow: boolean | undefined, over: { execution?: typeof current; sourceIdentity?: Record<string, unknown> } = {}) =>
      createNativeRecoveryUsageDelivery({ db, execution: over.execution ?? current, sourceIdentity: over.sourceIdentity ?? identity,
        matchesExecution: previous => matchesRemoteWarmExecution(previous, over.execution ?? current, {
          codeModeEnabled: false, allowPiInstructionChange: allow,
        }) });
    return { priorRunId, runId, source, identity, recovery, report, done };
  }
  const charges = (runId: string) => db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, runId));
  const receipts = (runId: string) => db.select().from(runUsageReceipts).where(eq(runUsageReceipts.runId, runId));

  it("the edited predecessor's usage is charged exactly once, however often the Runner replays it; base refuses it", async () => {
    const f = await fixture();
    expect(await charges(f.priorRunId)).toHaveLength(1);
    const before = { charges: await charges(f.priorRunId), receipts: await receipts(f.priorRunId) };
    // Base (no authorization): the edited predecessor is not a proven source.
    await expect(f.recovery(undefined)(f.report, f.identity as never)).rejects.toThrow("native_recovery_usage_source_unproven");
    // Head: the Runner replays the report and its terminal, twice over.
    const deliver = f.recovery(true);
    for (let replay = 0; replay < 2; replay++) {
      await deliver(f.report, f.identity as never);
      await deliver(f.done, f.identity as never);
    }
    expect(await accountRunCost(db, f.priorRunId)).toBeDefined();
    expect(await charges(f.priorRunId)).toEqual(before.charges);
    expect((await receipts(f.priorRunId)).map(row => row.id)).toEqual(before.receipts.map(row => row.id));
    expect(await charges(f.runId)).toHaveLength(0); // nothing is charged to the successor for the predecessor's work
  });

  it("a source that is not the admitted predecessor is refused, authorization or not, and nothing is charged", async () => {
    const f = await fixture();
    const deliver = f.recovery(true);
    // an event of another run, under the predecessor's identity
    await expect(deliver({ ...event(f.source, 1, "usage.reported"), runId: randomUUID() } as PrpEvent, f.identity as never)).rejects.toThrow("native_recovery_usage_source_unproven");
    // the current run itself as the source
    await expect(deliver({ ...f.report, runId: f.runId } as PrpEvent, { ...f.identity, runId: f.runId } as never)).rejects.toThrow("native_recovery_usage_source_unproven");
    // an identity that is not the one the recovery was admitted for
    await expect(deliver(f.report, { ...f.identity, turnId: "another-turn" } as never)).rejects.toThrow("native_recovery_usage_source_unproven");
    // a predecessor of another agent
    await db.update(heartbeatRuns).set({ agentId: otherAgentId }).where(eq(heartbeatRuns.id, f.priorRunId));
    await expect(f.recovery(true)(f.report, f.identity as never)).rejects.toThrow("native_recovery_usage_source_unproven");
    expect(await charges(f.runId)).toHaveLength(0);
    expect(await charges(f.priorRunId)).toHaveLength(1);
  });
});
