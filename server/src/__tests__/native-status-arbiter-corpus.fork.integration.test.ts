import { nativeStatusReassessmentWork } from "../services/native-runtime/native-status-reassessment-work.js";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issueThreadInteractions, issueWorkProducts, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments, workspaceOperations } from "@paperclipai/db";
import type { NativeEvidenceAssessment } from "../services/native-runtime/evidence-classifier.js";
import { NATIVE_STATUS_ARBITER_POLICY_VERSION, type NativeStatusDecision, type NativeStatusEffect } from "../services/native-runtime/status-arbiter.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import { projectNativeTerminalRunStatus } from "../services/native-runtime/native-run-finalizer.js";
import { reconcileNativeFinalizations } from "../services/native-runtime/native-finalization-reconciler.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";

// Fork-only cases moved out of native-status-arbiter-corpus.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.

type Fixture = {
  id: string;
  mode: "native" | "legacy";
  covers: Record<string, string[]>;
  given: Record<string, unknown>;
  expected: {
    statusAction: string;
    runStatus: string;
    reasonCode: string | null;
    requiredEffects: string[];
    forbiddenEffects: string[];
    livePathKind: string | null;
    preserveClaim: boolean;
    nativeRecords: boolean;
    decisionCount: number;
    maxWakeCount: number;
    maxNotificationCount: number;
  };
};

type Corpus = { schema: string; corpusRevision: number; fixtures: Fixture[] };

type PolicyObservation = {
  runStatus: string;
  statusAction: string;
  reasonCode: string | null;
  effects: string[];
  livePathKind: string | null;
  preserveClaim: boolean;
  nativeRecords: boolean;
  decisionCount: number;
  wakeCount: number;
  notificationCount: number;
};

type ConsumerExecution = {
  consumer: string;
  observed: Record<string, unknown>;
};

type FixtureObservation = PolicyObservation & {
  fixtureId: string;
  consumerExecutions: ConsumerExecution[];
  consumerEvidenceByRow: Map<string, string>;
};

type DisabledLiveEntrypoint = "attention" | "cancellation" | "reconciliation" | "rollout";

const corpusPath = fileURLToPath(new URL(
  "../../../packages/paperclip-runner/spec/fixtures/status-authority-sdk.json",
  import.meta.url,
));

const corpus = JSON.parse(readFileSync(corpusPath, "utf8")) as Corpus;

const matrixRowConsumers: Record<string, string> = {
  "SD-01": "native-finalizer-status",
  "SD-02": "native-finalizer-status",
  "SD-03": "native-finalizer-status",
  "SD-04": "native-finalizer-status",
  "SD-05": "native-finalizer-status",
  "SD-06": "native-finalizer-status",
  "SD-07": "native-finalizer-status",
  "SD-08": "native-finalizer-status",
  "SD-09": "native-attention-resolver",
  "SD-10": "native-attention-resolver",
  "SD-11": "native-attention-resolver",
  "SD-12": "native-attention-resolver",
  "SD-13": "native-attention-resolver",
  "SD-14": "native-finalizer-status",
  "SD-15": "native-finalizer-status",
  "SD-16": "native-cancellation-authority",
  "SD-17": "native-cancellation-authority",
  "SD-18": "native-cancellation-authority",
  "SD-19": "native-reconciliation-consumer",
  "TC-01": "native-run-terminal-projection",
  "TC-02": "native-run-terminal-projection",
  "TC-03": "native-run-terminal-projection",
  "TC-04": "native-run-terminal-projection",
  "TC-05": "native-run-terminal-projection",
  "TC-06": "native-run-terminal-projection",
  "TC-07": "native-run-terminal-projection",
  "TC-08": "native-run-terminal-projection",
  "ATT-01": "native-attention-resolver",
  "ATT-02": "native-attention-resolver",
  "ATT-03": "native-attention-resolver",
  "ATT-04": "native-attention-resolver",
  "ATT-05": "native-attention-resolver",
  "ATT-06": "native-attention-resolver",
  "ATT-07": "native-attention-resolver",
  "ATT-08": "native-attention-resolver",
  "ATT-09": "native-attention-resolver",
  "ATT-10": "native-attention-resolver",
  "ATT-11": "native-attention-resolver",
  "ATT-12": "native-attention-resolver",
  "LIVE-01": "status-decision-committer",
  "LIVE-02": "status-decision-committer",
  "LIVE-03": "status-decision-committer",
  "LIVE-04": "status-decision-committer",
  "LIVE-05": "status-decision-committer",
  "LIVE-06": "status-decision-committer",
  "REC-01": "native-reconciliation-consumer",
  "REC-02": "native-reconciliation-consumer",
  "REC-03": "native-reconciliation-consumer",
  "REC-04": "native-reconciliation-consumer",
  "REC-05": "native-reconciliation-consumer",
  "REC-06": "native-reconciliation-consumer",
  "REC-07": "native-reconciliation-consumer",
  "REC-08": "native-reconciliation-consumer",
  "COMP-01": "native-compatibility-read-model",
  "COMP-02": "native-compatibility-status",
  "COMP-03": "native-compatibility-read-model",
  "COMP-04": "native-compatibility-read-model",
  "COMP-05": "native-compatibility-status",
  "COMP-06": "native-compatibility-status",
  "COMP-07": "native-compatibility-read-model",
  "COMP-08": "native-compatibility-status",
  "MIG-01": "native-migration-read-model",
  "MIG-02": "native-migration-read-model",
  "MIG-03": "native-migration-read-model",
  "MIG-04": "native-migration-status",
  "MIG-05": "native-migration-status",
  "MIG-06": "native-migration-status",
  "MIG-07": "native-migration-status",
  "MIG-08": "heartbeat-runtime-selection",
  "MIG-09": "native-migration-read-model",
};

const noNativeRecordStates = new Set([
  "legacy_exit_zero",
  "native_field_only_in_result_json",
  "preexisting_open_issue",
  "production_shaped_upgrade",
  "authorized_status_write",
  "no_native_rows",
  "no_reviewed_adapter_contract_migration",
]);

const completeEvidenceStates = new Set([
  "mechanically_satisfied",
  "low_risk_policy_claim",
  "new_evidence_satisfies_contract",
  "identical_result_before_ack",
  "result_preserved",
  "shadow_application_disabled",
  "mixed_ledger",
  "shadow_compute",
  "cohort_policy_pinned",
]);

const zeroDecisionStates = new Set([
  "safe_partial_parse", "equivalent_attention_family",
  "response_after_supersession", "reused_id_changed_material", "decision_committed_delivery_pending",
]);

const nativeStatusEffectKinds = new Set<NativeStatusEffect["kind"]>([
  "create_interaction", "bind_reviewer", "notify_owner", "enqueue_continuation",
  "bind_blocker", "schedule_retry", "record_finalization_error", "release_run_resources",
  "create_delegated_issue", "accept_replacement_turn", "cancel_continuations",
  "append_superseding_assessment", "dispatch_pending_effect", "increment_status_version",
  "schedule_reconciliation", "record_shadow_decision", "render_four_layers",
  "materialize_contract", "record_mode_labeled_divergence", "record_mode_native",
  "record_policy_version", "finish_as_native",
  "resume_workspace_operation", "record_expiry", "record_stale_response",
  "link_canonical_request", "record_recovery", "release_checkout",
]);

const supersedingDecisionStates = new Set([
  "new_evidence_satisfies_contract", "dependency_now_done", "explicit_resume_capability",
  "board_cancelled_before_cas", "authorized_writer_incremented_version",
]);

const liveReconciliationStates = new Set([
  "board_cancelled_before_cas", "new_evidence_satisfies_contract", "policy_version_changed",
]);

function initialRunStatus(fixture: Fixture) {
  const terminalState = fixture.given.runTerminalState;
  if (["succeeded", "failed", "cancelled", "active"].includes(String(terminalState))) {
    return projectNativeTerminalRunStatus(terminalState as "succeeded" | "failed" | "cancelled" | "active");
  }
  return projectNativeTerminalRunStatus(
    fixture.given.nativeFinalization === "present" ? "succeeded" : "active",
  );
}

function fixtureDisposition(fixture: Fixture): NativeEvidenceAssessment["reportedDisposition"] {
  const value = fixture.given.reportedWorkDisposition;
  return ["done", "blocked", "needs_review", "yielded"].includes(String(value))
    ? value as NativeEvidenceAssessment["reportedDisposition"]
    : "yielded";
}

// A reconciled run can carry these fields at runtime. The reconciler's declared
// result type omits them, because its results array is typed by its other pushes.
type ReconciledRun = Awaited<ReturnType<typeof reconcileNativeFinalizations>>[number] & {
  decisionId?: string | null;
  reconciliationAction?: string | null;
  reconciliationDecision?: NativeStatusDecision;
  workspaceOperationId?: string;
  workspaceFinalizeStatus?: string;
};

describe("P6-31 Section 18.13 executable status-authority corpus", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();
  const delegateAgentId = randomUUID();
  const outsideCompanyId = randomUUID();
  const outsideAgentId = randomUUID();

  beforeAll(async () => {
    const external = resolveExternalTestDatabaseUrl("PAPERCLIP_STATUS_CORPUS_TEST_DATABASE_URL");
    if (!external) temporary = await startEmbeddedPostgresTestDatabase("paperclip-status-corpus-");
    db = createDb(external ?? temporary!.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Status corpus", issuePrefix: `PSC${companyId.replaceAll("-", "").toUpperCase()}` });
    await db.insert(companies).values({ id: outsideCompanyId, name: "Outside corpus", issuePrefix: `OUT${outsideCompanyId.replaceAll("-", "").toUpperCase()}` });
    await db.insert(agents).values([
      {
        id: agentId,
        companyId,
        name: "Status corpus agent",
        adapterType: "codex_local",
        status: "running",
      },
      {
        id: delegateAgentId,
        companyId,
        name: "Eligible status corpus delegate",
        adapterType: "codex_local",
        status: "idle",
        capabilities: "Provide production status-authority expertise",
      },
      {
        id: outsideAgentId,
        companyId: outsideCompanyId,
        name: "Outside-company agent",
        adapterType: "codex_local",
        status: "idle",
      },
    ]);
  }, 30_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function seedFixture(fixture: Fixture, tenant = { companyId, agentId }) {
    const { companyId, agentId } = tenant;
    const issueId = randomUUID();
    const runId = randomUUID();
    const contractId = randomUUID();
    const resultId = randomUUID();
    const assessmentId = randomUUID();
    const workProductId = randomUUID();
    const assessmentCreatedAt = new Date();
    const priorStatus = String(fixture.given.priorIssueStatus ?? "in_progress");
    const completionState = String(fixture.given.completionState ?? "");
    const nativeRecords = fixture.mode === "native" && !noNativeRecordStates.has(completionState);

    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: fixture.id,
      status: priorStatus,
      assigneeAgentId: agentId,
      workMode: "standard",
    });
    if (!nativeRecords) return {
      issueId,
      runId,
      workProductId,
      nativeRecords,
      assessmentId,
      contractId: null,
      resultId: null,
    };

    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: initialRunStatus(fixture),
      runtimeMode: "native",
      runtimeModeResolvedAt: new Date(),
      nativeIssueId: issueId,
      contextSnapshot: { issueId, fixtureId: fixture.id },
      completionContractId: contractId,
      completionContractSha256: `contract:${fixture.id}`,
    });
    await db.insert(completionContracts).values({
      id: contractId,
      companyId,
      issueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "corpus-v1", criteria: [{ id: "objective", requirement: fixture.id }] },
      canonicalSha256: `contract:${fixture.id}`,
      createdByActorType: "system",
      createdByActorId: "status-corpus",
    });
    await db.insert(nativeRunResults).values({
      id: resultId,
      companyId,
      issueId,
      runId,
      completionContractId: contractId,
      serverFingerprint: `fingerprint:${fixture.id}`,
      schemaStatus: "accepted",
      resultJson: {
        fixtureId: fixture.id,
        result: {
          reportedWorkDisposition: fixtureDisposition(fixture),
          summary: fixture.id,
          attentionRequests: ["named_reviewer_required", "review_required"].includes(completionState)
            ? [{ kind: "review", ownerClass: "human", summary: "Review the release before publishing." }] : [],
          completionClaim: {
            contractRevision: "corpus-v1",
            objectiveSatisfied: true,
            criteria: [{
              criterionId: "objective",
              status: "satisfied",
              evidenceRefs: [`work_product:${workProductId}`],
            }],
            remainingWork: [],
          },
          verification: [{
            commandOrCheck: "fixture",
            status: "passed",
            artifactRef: `work_product:${workProductId}`,
          }],
        },
        terminal: {
          runTerminalState: fixture.given.runTerminalState === "failed"
            ? "failed"
            : fixture.given.runTerminalState === "cancelled" ? "cancelled" : "succeeded",
        },
        ...(fixture.given.reportedWorkDisposition === null && fixture.given.nativeFinalization !== "invalid"
          ? {}
          : { completionClaim: { fixtureId: fixture.id, preserved: true } }),
      },
      canonicalSha256: `result:${fixture.id}`,
    });
    await db.insert(issueWorkProducts).values({
      id: workProductId,
      companyId,
      issueId,
      type: "artifact",
      provider: "paperclip",
      title: `${fixture.id} evidence`,
      status: "ready_for_review",
      reviewState: completionState === "new_evidence_satisfies_contract" ? "none" : "approved",
      createdAt: new Date(assessmentCreatedAt.getTime() - 1_000),
      updatedAt: new Date(assessmentCreatedAt.getTime() - 1_000),
    });
    await db.insert(workAssessments).values({
      id: assessmentId,
      companyId,
      issueId,
      runId,
      contractId,
      resultId,
      triggerKind: "native_result",
      triggerActorCompanyId: companyId,
      priorIssueStatus: completionState === "board_cancelled_before_cas" ? "in_progress" : priorStatus,
      priorStatusVersion: 0,
      policyVersion: completionState === "policy_version_changed"
        ? "phase6-v1"
        : NATIVE_STATUS_ARBITER_POLICY_VERSION,
      assessmentJson: {
        fixtureId: fixture.id,
        ...(completionState === "new_evidence_satisfies_contract" ? { allCriteriaSatisfied: false } : {}),
      },
      inputDigest: `assessment:${fixture.id}`,
      createdAt: assessmentCreatedAt,
    });
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId,
      issueId,
      phase: "assessing",
      resultId,
      assessmentId,
    });
    return { issueId, runId, workProductId, nativeRecords, assessmentId, contractId, resultId };
  }

  async function seedPolicyReview(options: { genuine?: boolean; priorStatus?: "in_progress" | "blocked" | "in_review"; commit?: typeof commitNativeStatusDecision } = {}) {
    const template = corpus.fixtures.find((candidate) => candidate.mode === "native")!;
    const priorStatus = options.priorStatus ?? "in_progress";
    const seeded = await seedFixture({
      ...template, id: `policy-review-${randomUUID()}`,
      given: { ...template.given, priorIssueStatus: priorStatus, completionState: "policy_review_cleanup" },
    });
    const [assessment] = await db.select().from(workAssessments).where(eq(workAssessments.id, seeded.assessmentId));
    const previousAssessmentId = randomUUID();
    await db.insert(workAssessments).values({
      ...assessment!, id: previousAssessmentId, policyVersion: "previous-policy",
      inputDigest: `previous-assessment:${seeded.issueId}`,
    });
    await db.update(workAssessments).set({ supersedesAssessmentId: previousAssessmentId })
      .where(eq(workAssessments.id, seeded.assessmentId));
    const committed = await (options.commit ?? commitNativeStatusDecision)({
      db, companyId, issueId: seeded.issueId, runId: seeded.runId,
      assessmentId: seeded.assessmentId, priorStatus, priorStatusVersion: 0, priorDecisionId: null,
      decision: {
        policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION,
        statusAction: "in_review", toStatus: "in_review", reasonCode: "completion_review_required", unblockDescriptor: null,
        effects: options.genuine
          ? [{ kind: "bind_reviewer", prompt: "Review the release before publishing.", ownerUserId: null }]
          : [
            { kind: "bind_reviewer", prompt: "Review the superseding native policy assessment.", ownerUserId: null },
            { kind: "append_superseding_assessment" },
          ],
      },
    });
    const [interaction] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, seeded.issueId));
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.id, committed.decision.id));
    await db.insert(workspaceOperations).values({
      companyId, heartbeatRunId: seeded.runId, issueId: seeded.issueId,
      phase: "workspace_finalize", status: "succeeded", exitCode: 0, cwd: process.cwd(), finishedAt: new Date(),
    });
    return { ...seeded, decision: decision!, interaction: interaction! };
  }

  async function seedAutomaticReview() {
    const seeded = await seedPolicyReview();
    const prompt = "Review the persisted native-run evidence and confirm whether this issue may be completed.";
    await db.update(completionContracts).set({ risk: "low", completionAuthority: "agent_claim_policy" })
      .where(eq(completionContracts.id, seeded.contractId!));
    const [assessment] = await db.select().from(workAssessments).where(eq(workAssessments.id, seeded.assessmentId));
    await db.update(workAssessments).set({ assessmentJson: { ...assessment!.assessmentJson,
      reportedDisposition: "needs_review", attentionRequests: [] } }).where(eq(workAssessments.id, seeded.assessmentId));
    await db.update(statusDecisions).set({ reasonCode: "completion_claim_incomplete", decisionJson: {
      ...seeded.decision.decisionJson, effects: [{ kind: "bind_reviewer", prompt, ownerUserId: null }],
    } }).where(eq(statusDecisions.id, seeded.decision.id));
    await db.update(issueThreadInteractions).set({ title: "Native completion review", payload: {
      ...seeded.interaction.payload, prompt,
    } }).where(eq(issueThreadInteractions.id, seeded.interaction.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, seeded.runId));
    return seeded;
  }

  describe("native status reassessment work", () => {
    it.each([false, true])("settles three historical conversation runs across status-only turns (issue decision=%s)", async stableDecision => {
      const seeded = await seedAutomaticReview(), work = nativeStatusReassessmentWork(db), scope = { companyId, issueId: seeded.issueId };
      const [[run], [result], [assessment]] = await Promise.all([db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId)), db.select().from(nativeRunResults).where(eq(nativeRunResults.id, seeded.resultId!)), db.select().from(workAssessments).where(eq(workAssessments.id, seeded.assessmentId))]);
      for (let index = 1; index < 3; index++) { const runId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
        await db.insert(heartbeatRuns).values({ ...run, id: runId, status: "failed", finishedAt: new Date(Date.now() - 7_200_000) }); await db.insert(nativeRunResults).values({ ...result, id: resultId, runId });
        await db.insert(workAssessments).values({ ...assessment, id: assessmentId, runId, resultId, supersedesAssessmentId: null, inputDigest: assessmentId });
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: seeded.issueId, phase: "assessing", resultId, assessmentId });
      }
      await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: seeded.issueId, conversationState: "waiting", lastStatusDecisionId: stableDecision ? seeded.decision.id : null }).where(eq(issues.id, seeded.issueId));
      for (const version of [2, 3, 4]) {
        await db.update(issues).set({ status: "in_progress", conversationState: "active" }).where(eq(issues.id, seeded.issueId));
        await db.update(issues).set({ status: "in_review", conversationState: "waiting", statusVersion: version }).where(eq(issues.id, seeded.issueId));
        const pending = await work.load(scope); for (const entry of pending) await work.check(entry); await reconcileNativeFinalizations(db, [seeded.runId]);
        expect.soft(await db.select({ count: sql<number>`count(*)::int` }).from(statusDecisions).where(and(eq(statusDecisions.issueId, seeded.issueId), eq(statusDecisions.reasonCode, "prior_status_terminal_preserved"))).groupBy(statusDecisions.runId)).toEqual([{ count: 1 }, { count: 1 }, { count: 1 }]); expect.soft(pending).toHaveLength(version === 2 ? 3 : 0);
      }
      await db.update(issues).set({ statusVersion: 5 }).where(eq(issues.id, seeded.issueId)); await db.update(issueWorkProducts).set({ updatedAt: new Date(Date.now() + 1000) }).where(eq(issueWorkProducts.id, seeded.workProductId));
      const evidence = await work.load(scope); expect(evidence).toHaveLength(3); for (const entry of evidence) await work.check(entry); expect(await db.select({ count: sql<number>`count(*)::int` }).from(statusDecisions).where(and(eq(statusDecisions.issueId, seeded.issueId), eq(statusDecisions.reasonCode, "prior_status_terminal_preserved"))).groupBy(statusDecisions.runId)).toEqual([{ count: 2 }, { count: 2 }, { count: 2 }]);
    });
  });
});
