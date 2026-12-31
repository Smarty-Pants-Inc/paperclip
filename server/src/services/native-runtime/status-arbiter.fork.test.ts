import { describe, expect, it } from "vitest";
import type { NativeEvidenceAssessment } from "./evidence-classifier.js";
import { arbitrateNativeStatus } from "./status-arbiter.js";

// Fork-only cases moved out of status-arbiter.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.

function assessment(
  overrides: Partial<NativeEvidenceAssessment> = {},
): NativeEvidenceAssessment {
  return {
    objectiveClaimSatisfied: true,
    objectiveSatisfied: true,
    allCriteriaSatisfied: true,
    verificationPassed: true,
    hasFailedVerification: false,
    hasBlockingRemainingWork: false,
    reportedDisposition: "done",
    summary: "Complete",
    contractRevisionMatches: true,
    criterionAssessments: [],
    verificationAssessments: [],
    verificationCaveats: [],
    acceptedEvidenceRefs: ["event:2"],
    missingRequirements: [],
    rejectedEvidence: [],
    unverifiableEvidence: [],
    blocker: null,
    continuation: null,
    attentionRequests: [],
    ignoredAttentionRequests: [],
    ...overrides,
  };
}

function arbitrate(
  overrides: Partial<Parameters<typeof arbitrateNativeStatus>[0]> = {},
) {
  return arbitrateNativeStatus({
    assessment: assessment(),
    terminalState: "succeeded",
    workspaceFinalizeStatus: "succeeded",
    agentId: "agent",
    priorIssueStatus: "in_progress",
    ...overrides,
  });
}

describe("native status authority", () => {
  it("continues a system environment blocker, bounded, and never for a paused task or chat", () => {
    const blocked = assessment({ reportedDisposition: "blocked", objectiveSatisfied: false, allCriteriaSatisfied: false,
      blocker: { unblockAction: "Retry the run.", boardOwned: false, ownerKind: "system", scope: "task_wide" } });
    expect(arbitrate({ assessment: blocked, environmentBlocker: true })).toMatchObject({ statusAction: "preserve",
      reasonCode: "native_environment_blocker", effects: [{ kind: "schedule_retry", cause: "native_environment_blocker", summary: "Continue the task.", agentId: "agent" }] });
    expect(arbitrate({ assessment: blocked, environmentBlocker: true, failureRetryCount: 2 })).toMatchObject({ toStatus: "blocked",
      reasonCode: "native_environment_blocker_exhausted", unblockDescriptor: { owner: "board" } });
    for (const held of [{ hasActivePauseHold: true }, { isConversation: true }, { environmentBlocker: false }]) {
      expect(arbitrate({ assessment: blocked, environmentBlocker: true, ...held })).toMatchObject({ reasonCode: "task_wide_blocker_bound" });
    }
  });

  it("asks a person after a refusal, and keeps a block that already does", () => {
    const refused = { providerPolicyRefused: true, terminalState: "failed" as const, priorIssueStatus: "blocked" as const };
    expect(arbitrate({ ...refused, blockNamesNoPerson: true })).toMatchObject({ statusAction: "blocked", reasonCode: "provider_policy_refusal",
      unblockDescriptor: { owner: "board", action: expect.stringContaining("Choose another model for this task") } });
    expect(arbitrate({ ...refused, blockNamesNoPerson: false })).toMatchObject({ statusAction: "preserve", toStatus: "blocked", unblockDescriptor: null });
    expect(arbitrate({ ...refused, blockNamesNoPerson: true, priorIssueStatus: "in_review" })).toMatchObject({ statusAction: "preserve", toStatus: "in_review" });
  });

  it("continues a blocker the agent owns once, then hands it to the board, and never binds it back to the agent", () => {
    const blocked = (ownerKind: "agent" | "external") => assessment({ reportedDisposition: "blocked", objectiveSatisfied: false,
      allCriteriaSatisfied: false, blocker: { unblockAction: "Save the ledger.", boardOwned: false, ownerKind, scope: "task_wide" } });
    expect(arbitrate({ assessment: blocked("agent"), agentBlockerRecoverable: true })).toMatchObject({ statusAction: "preserve",
      reasonCode: "native_agent_blocker_continuation", effects: [{ kind: "schedule_retry", cause: "native_agent_blocker_continuation", summary: "Continue the task once.", agentId: "agent" }] });
    const handoff = { toStatus: "blocked", reasonCode: "native_agent_blocker_needs_person",
      unblockDescriptor: { owner: "board", action: "Save the ledger." },
      effects: [{ kind: "bind_blocker", owner: "board", action: "Save the ledger." }] };
    expect(arbitrate({ assessment: blocked("agent"), agentBlockerRecoverable: true, failureRetryCount: 1 })).toMatchObject(handoff);
    expect(arbitrate({ assessment: blocked("agent"), agentBlockerRecoverable: true, hasActivePauseHold: true })).toMatchObject(handoff);
    expect(arbitrate({ assessment: blocked("external"), agentBlockerRecoverable: true })).toMatchObject(handoff);
    for (const held of [{ isConversation: true }, { agentBlockerRecoverable: false }]) {
      expect(arbitrate({ assessment: blocked("agent"), agentBlockerRecoverable: true, ...held })).toMatchObject({ reasonCode: "task_wide_blocker_bound" });
    }
  });
});
