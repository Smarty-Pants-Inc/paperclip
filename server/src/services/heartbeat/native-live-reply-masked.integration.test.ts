import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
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

// The run keeps a masked copy of its result, bounded to the protocol's 12,000-character summary. Live completion
// chooses its reply from the accepted result as written, as recovery does, so masking growth never cuts its end.
// Completion runs with the real run state, lifecycle and issue service; only the scheduler and storage hooks it
// calls after the reply (wakes, retries, promotion, agent status, run log and trace files) are recorded here.
describe.skipIf(!support.supported)("live completion reply from a masked native result", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("native-live-reply-masked");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  function completion() {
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
    const deps: HeartbeatRunCompletionDependencies = {
      ...state, ...lifecycle, issuesSvc, recovery, enqueueWakeup, getCurrentUserRedactionOptions, budgetHooks: {},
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

  it("posts a continuation's whole summary, masked, while the run's copy stays within the protocol limit", async () => {
    const ending = "Do not ship.";
    const summary = `Set TOKEN=ab before the next step. ${"Checked the migration. ".repeat(600)}`.slice(0, 12_000 - ending.length - 1) + ` ${ending}`;
    expect(summary.length).toBe(12_000);
    const [company] = await db.insert(companies).values({ name: "Live reply", issuePrefix: `L${randomUUID().slice(0, 6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Worker", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Migrate", status: "in_progress",
      assigneeAgentId: agent.id }).returning();
    const [contract] = await db.insert(completionContracts).values({ companyId: company.id, issueId: issue.id, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand",
      status: "claimed" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, wakeupRequestId: wake.id,
      status: "running", runtimeMode: "native", nativeIssueId: issue.id, contextSnapshot: { issueId: issue.id },
      completionContractId: contract.id }).returning();
    const result = { ...structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT), reportedWorkDisposition: "yielded", summary,
      completionClaim: { contractRevision: "test", objectiveSatisfied: true, criteria: [], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [],
      continuation: { kind: "same_agent", summary: "Continue the migration.", idempotencyKey: "live-continuation" } };
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" };
    const [accepted] = await db.insert(nativeRunResults).values({ companyId: company.id, issueId: issue.id, runId: run.id,
      completionContractId: contract.id, turnId: "turn-1", serverFingerprint: "test", canonicalSha256: "test", schemaStatus: "accepted",
      resultJson: { result, terminal } }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: company.id, issueId: issue.id, runId: run.id,
      phase: "committed", resultId: accepted.id });

    const input: CompleteHeartbeatRunInput = {
      run, agent, issueId: issue.id, issueRef: issue, signal: new AbortController().signal,
      output: { handle: null, outputProgressState: { pending: null }, flushOutputProgress: async () => {}, stdoutExcerpt: "", stderrExcerpt: "" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: null,
        configuredModel: "test-model", sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType,
          effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null,
          environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }) },
      readFailureReportSecrets: () => [],
      // The executor's run copy: the result masked, its summary bounded to the protocol limit.
      adapterResult: { exitCode: 0, signal: null, timedOut: false, resultJson: { nativeResult: redactNativeResultText(result),
        nativeTerminal: terminal, finalizationPhase: "committed", finalizationReasonCode: "live_continuation_registered" } },
      sessionCodec: getAdapterSessionCodec(agent.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null },
      configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false },
      providerTraceCapture: false, onProviderTraceFinalized: () => {},
      issueContext: await createHeartbeatRunPreparation(db).getIssueExecutionContext(company.id, issue.id), onLog: async () => {},
    } as CompleteHeartbeatRunInput;

    await completion().completeRun(input);

    const posted = await db.select().from(issueComments).where(eq(issueComments.issueId, issue.id));
    expect(posted).toHaveLength(1);
    expect(posted[0]!.body.endsWith(ending)).toBe(true);
    expect(posted[0]!.body).not.toContain("TOKEN=ab");
    const [stored] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const storedSummary = String((stored!.resultJson as { nativeResult?: { summary?: string } }).nativeResult?.summary);
    expect(Array.from(storedSummary).length).toBeLessThanOrEqual(12_000);
    expect(storedSummary).not.toContain("TOKEN=ab");
    // The run's copy is bounded: it keeps its end and marks what it left out of the middle.
    expect(storedSummary.endsWith(ending)).toBe(true);
    expect(storedSummary).toContain("[content omitted]");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
