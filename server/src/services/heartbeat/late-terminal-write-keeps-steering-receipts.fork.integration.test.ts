import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, companies, completionContracts, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations, nativeRunResults, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { redactNativeResultText } from "../../redaction.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../native-runtime/completion-contracts.js";
import { issueService } from "../issues.js";
import { recoveryService } from "../recovery/service.js";
import { companySkillService } from "../company-skills.js";
import { budgetService } from "../budgets.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type HeartbeatRunCompletionDependencies } from "./run-completion.js";

const support = await getEmbeddedPostgresTestSupport();

// Native reconciliation can commit a run's terminal status (and its steered-message receipts) between live completion's read of
// the run and its own terminal write. Live completion then writes its late metadata over the winner's row. That write must keep
// the receipts the winner committed: replacing them with completion's earlier copy would reopen a decided steered message (or drop
// its release marker, so the release gives its wake back a second time).
describe.skipIf(!support.supported)("live completion's late write after a reconciler won", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("late-terminal-write-receipts");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  function completion(afterSnapshot: () => Promise<void>) {
    const wakes: unknown[] = [];
    const enqueueWakeup = (async (...args: unknown[]) => { wakes.push(args); return null; }) as HeartbeatLifecycleDependencies["enqueueWakeup"];
    const issuesSvc = issueService(db);
    const recovery = recoveryService(db, { enqueueWakeup });
    const state = createHeartbeatRunState(db);
    const getCurrentUserRedactionOptions = async () => ({ enabled: false });
    const lifecycle = createHeartbeatLifecycle(db, {
      ...state, ...createHeartbeatRunPreparation(db),
      issuesSvc, recovery, companySkills: companySkillService(db), budgets: budgetService(db),
      treeControlSvc: issueTreeControlService(db), enqueueWakeup, getCurrentUserRedactionOptions,
      getAgentInvokability: async () => ({ invokable: true }), emitTerminalAgentTaskRun: () => {}, budgetHooks: {},
    });
    let raced = false;
    // Completion's full read of the run is its snapshot; the reconciler commits right after it.
    const getRun: typeof state.getRun = async (...args) => {
      const row = await state.getRun(...args);
      if (!raced && args[1]?.unsafeFullResultJson) { raced = true; await afterSnapshot(); }
      return row;
    };
    const deps: HeartbeatRunCompletionDependencies = {
      ...state, ...lifecycle, getRun, issuesSvc, recovery, enqueueWakeup, getCurrentUserRedactionOptions, budgetHooks: {},
      scheduleBoundedRetryForRun: async () => ({ outcome: "not_scheduled", reason: "test", issueId: null }),
      scheduleInteractionContinuationInfrastructureRetryIfEligible: async () => null,
      timerClaimWasFirstHeartbeat: () => undefined,
      releaseIssueExecutionAndPromote: async () => undefined,
      finalizeAgentStatus: async () => undefined,
      runLogStore: { finalize: async () => ({ bytes: 0, sha256: "empty", compressed: false }) },
      traceStore: { finalize: async () => null },
      processRunCancellationSettlements: new Map(),
      failedProcessRunCancellations: new Map(),
    };
    return createHeartbeatRunCompletion(db, deps);
  }

  it("keeps the steered-message receipts the reconciler committed", async () => {
    const [company] = await db.insert(companies).values({ name: "Late write", issuePrefix: `L${randomUUID().slice(0, 6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Worker", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Chat", status: "in_progress",
      assigneeAgentId: agent.id }).returning();
    const [contract] = await db.insert(completionContracts).values({ companyId: company.id, issueId: issue.id, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand",
      status: "claimed" }).returning();
    const messageId = randomUUID(), steeredWakeId = randomUUID(), at = new Date().toISOString();
    const acknowledgements = { [messageId]: { status: "acknowledged", queueId: steeredWakeId, turnId: "turn-1", acknowledgedAt: at, afterEventSeq: 3 } };
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, wakeupRequestId: wake.id,
      status: "running", runtimeMode: "native", nativeIssueId: issue.id, contextSnapshot: { issueId: issue.id },
      completionContractId: contract.id, resultJson: { queuedSteeringAcknowledgements: acknowledgements } }).returning();
    const result = { ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), summary: "Done.",
      completionClaim: { contractRevision: "test", objectiveSatisfied: true, criteria: [], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] };
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL };
    const [accepted] = await db.insert(nativeRunResults).values({ companyId: company.id, issueId: issue.id, runId: run.id,
      completionContractId: contract.id, turnId: "turn-1", serverFingerprint: "test", canonicalSha256: "test", schemaStatus: "accepted",
      resultJson: { result, terminal } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: company.id, issueId: issue.id, runId: run.id,
      phase: "committed", resultId: accepted.id });

    // What the winner committed: the run's end, the message's release marker and the run's decision about it.
    const committed = { steeredWakeReleases: { [messageId]: { wakeId: steeredWakeId, at } }, steeredWakeReviewed: at };
    const reconcilerWins = async () => {
      await db.update(heartbeatRuns).set({ status: terminal.runTerminalState === "succeeded" ? "succeeded" : "failed", finishedAt: new Date(),
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(committed)}::jsonb` })
        .where(eq(heartbeatRuns.id, run.id));
    };

    const input = {
      run, agent, issueId: issue.id, issueRef: issue, signal: new AbortController().signal,
      output: { handle: null, outputProgressState: { pending: null }, flushOutputProgress: async () => {}, stdoutExcerpt: "", stderrExcerpt: "" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: null,
        configuredModel: "test-model", sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType,
          effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null,
          environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }) },
      readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 0, signal: null, timedOut: false,
        resultJson: { nativeResult: redactNativeResultText(result), nativeTerminal: terminal },
        nativeFinalization: { schema: "paperclip.native-finalization.v1", runtimeMode: "native", runId: run.id, issueId: issue.id,
          companyId: company.id, result, terminal, turnId: "turn-1", sourceInstanceId: "runner-1", normalizedSessionId: "session-1",
          providerSessionId: null, driverKind: "pi_rpc", driverVersion: "unknown", nativeEventCount: 0, highestContiguousSourceSeq: 0,
          workspaceFinalizeStatus: "succeeded" } },
      sessionCodec: getAdapterSessionCodec(agent.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null },
      configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false },
      providerTraceCapture: false, onProviderTraceFinalized: () => {},
      issueContext: await createHeartbeatRunPreparation(db).getIssueExecutionContext(company.id, issue.id), onLog: async () => {},
    } as unknown as CompleteHeartbeatRunInput;

    await completion(reconcilerWins).completeRun(input);

    const [stored] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const kept = stored!.resultJson as Record<string, unknown>;
    // The late write did land (its own fields are there), and it kept what the winner committed.
    expect(kept).toHaveProperty("nativeResult");
    expect(kept.steeredWakeReleases, "the release marker").toEqual(committed.steeredWakeReleases);
    expect(kept.steeredWakeReviewed, "the run's decision").toBe(at);
    expect(kept.queuedSteeringAcknowledgements).toEqual(acknowledgements);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
