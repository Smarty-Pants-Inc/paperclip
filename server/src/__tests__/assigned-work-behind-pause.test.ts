import { describe, expect, it } from "vitest";
import {
  evaluateAssignedWork,
  violationBehindPause,
  type AssignedWorkFacts,
} from "../services/recovery/assigned-work-invariant.js";

const now = new Date("2026-12-11T14:00:00Z");

/** A blocked task held by a board-owned recovery, with no run: the shape the
 * report counts as a violation, and as a pause wait while a pause lasts. */
const held: AssignedWorkFacts = {
  issue: { status: "blocked", assigneeAgentId: "agent-1", assigneeUserId: null, hidden: false,
    blockedTransitionAt: new Date("2026-12-11T08:05:21Z"), updatedAt: new Date("2026-12-11T08:05:21Z"),
    createdAt: new Date("2026-12-11T06:00:00Z"), unblockOwner: null, monitorNextCheckAt: null,
    isConversation: false, awaitingFirstMessage: false },
  activeRuns: [],
  latestRun: { id: "run-1", status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted",
    finishedAt: new Date("2026-12-11T07:50:09Z"), settlingUntil: null, operatorStopped: false },
  pendingWakes: 0, nativeRecoveryPending: false, pendingHandoff: false, sessionGoal: null, interruption: null,
  pendingInteractions: 0, pendingApprovals: 0, openBlockers: 0, openChildren: 0, reviewPending: false,
  activeRecoveryAction: { cause: "native_workspace_sync_out_retry_exhausted", ownerType: "board", resumeAt: null, continuedBySweep: false },
  savedWorkRecovery: null, agent: { status: "idle", invokable: true }, companyPaused: false, pauseHold: false,
  budgetStop: false, blockedBy: "system",
};

/** The two counts the report keeps for one task. */
function counted(facts: AssignedWorkFacts) {
  const verdict = evaluateAssignedWork(facts, now);
  const behind = violationBehindPause(facts, verdict, now);
  return {
    verdict,
    violationCount: verdict.kind === "violation" && !verdict.stale ? 1 : 0,
    violationsBehindPause: behind ? 1 : 0,
    behind,
  };
}

describe("violations behind a pause", () => {
  it("counts a held block behind a company pause, an agent pause or a pause hold, and leaves violationCount as it was", () => {
    const cases = {
      "no pause": { facts: held, violationCount: 1, violationsBehindPause: 0 },
      "company paused": { facts: { ...held, companyPaused: true }, violationCount: 0, violationsBehindPause: 1 },
      "agent paused": { facts: { ...held, agent: { status: "paused", invokable: false } }, violationCount: 0, violationsBehindPause: 1 },
      "pause hold": { facts: { ...held, pauseHold: true }, violationCount: 0, violationsBehindPause: 1 },
    };
    for (const [name, expected] of Object.entries(cases)) {
      const result = counted(expected.facts);
      expect({ name, violationCount: result.violationCount, violationsBehindPause: result.violationsBehindPause })
        .toEqual({ name, violationCount: expected.violationCount, violationsBehindPause: expected.violationsBehindPause });
    }
    // The verdicts the sweep acts on do not change: each pause is still a wait.
    expect(counted(cases["company paused"].facts).verdict).toEqual({ kind: "ok", clause: "waiting", reason: "company_paused" });
    expect(counted(cases["agent paused"].facts).verdict).toEqual({ kind: "ok", clause: "waiting", reason: "agent_paused" });
    expect(counted(cases["pause hold"].facts).verdict).toEqual({ kind: "ok", clause: "waiting", reason: "agent_paused" });
    expect(counted(cases["company paused"].facts).behind).toEqual({ pause: "company_paused",
      verdict: { kind: "violation", reason: "recovery_block", stale: false } });
    expect(counted(cases["pause hold"].facts).behind).toMatchObject({ pause: "agent_paused", verdict: { reason: "recovery_block" } });
  });

  it("lifts only the pause: an agent that is gone, terminated or held, a budget stop and a person's move still wait", () => {
    const stillWaiting: AssignedWorkFacts[] = [
      { ...held, companyPaused: true, agent: { status: "terminated", invokable: false } },
      { ...held, companyPaused: true, agent: null },
      { ...held, agent: { status: "paused", invokable: false, invokableUnpaused: false } },
      { ...held, pauseHold: true, agent: { status: "pending_approval", invokable: false } },
      { ...held, agent: { status: "terminated", invokable: false } },
      { ...held, companyPaused: true, budgetStop: true },
      { ...held, companyPaused: true, pendingInteractions: 1 },
      { ...held, companyPaused: true, activeRecoveryAction: { cause: "ownership_owner_unprovable", ownerType: "board", resumeAt: null } },
    ];
    for (const facts of stillWaiting) expect(counted(facts)).toMatchObject({ violationCount: 0, violationsBehindPause: 0 });
  });

  it("counts both pauses once, and a paused agent's open task with nothing pending", () => {
    expect(counted({ ...held, companyPaused: true, pauseHold: true, agent: { status: "paused", invokable: false } }))
      .toMatchObject({ violationCount: 0, violationsBehindPause: 1, behind: { pause: "company_paused" } });
    const todo: AssignedWorkFacts = { ...held, issue: { ...held.issue, status: "todo", blockedTransitionAt: null },
      activeRecoveryAction: null, blockedBy: null, agent: { status: "paused", invokable: false } };
    expect(counted(todo)).toMatchObject({ violationCount: 0, violationsBehindPause: 1,
      behind: { pause: "agent_paused", verdict: { reason: "no_pending_path" } } });
  });

  it("looks behind the Resume a pause shows on the task, with the interruption projected unpaused", () => {
    // On real rows a paused company or agent also turns the task's interruption
    // into a Resume for a person, which the invariant reads as agent_paused.
    const resume = { responsibility: "user" as const, state: "waiting_for_user", userAction: "resume", nextRetryAt: null, canRetry: false };
    const retry = { responsibility: "system" as const, state: "failed", userAction: null, nextRetryAt: null, canRetry: true };
    const shown: AssignedWorkFacts = { ...held, companyPaused: true, interruption: resume };
    const verdict = evaluateAssignedWork(shown, now);
    expect(verdict).toEqual({ kind: "ok", clause: "waiting", reason: "agent_paused" });
    expect(violationBehindPause(shown, verdict, now)).toBeNull();
    expect(violationBehindPause(shown, verdict, now, retry)).toEqual({ pause: "company_paused",
      verdict: { kind: "violation", reason: "recovery_block", stale: false } });
    // Unpaused, the task would still wait on a person: not counted.
    const owner = { ...retry, responsibility: "user" as const, state: "waiting_for_user", userAction: "confirm_owner_stop", canRetry: false };
    expect(violationBehindPause(shown, verdict, now, owner)).toBeNull();
    // A Resume from a paused project alone is not lifted.
    const project: AssignedWorkFacts = { ...held, interruption: resume };
    expect(violationBehindPause(project, evaluateAssignedWork(project, now), now, retry)).toBeNull();
  });

  it("leaves a block past the stale window out, as violationCount does", () => {
    const old = new Date(now.getTime() - 8 * 24 * 60 * 60_000);
    const stale: AssignedWorkFacts = { ...held, issue: { ...held.issue, blockedTransitionAt: old, updatedAt: old } };
    expect(counted(stale)).toMatchObject({ violationCount: 0, violationsBehindPause: 0 });
    expect(counted({ ...stale, companyPaused: true })).toMatchObject({ violationCount: 0, violationsBehindPause: 0 });
  });
});
