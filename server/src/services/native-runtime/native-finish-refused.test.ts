import { describe, expect, it } from "vitest";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { nativeFinishRefusedReplyResult } from "./native-finish-refused.js";
import { arbitrateNativeStatus } from "./status-arbiter.js";
import type { NativeEvidenceAssessment } from "./evidence-classifier.js";

const contract = { revision: 1, criteria: [{ id: "c1" }] } as never;
const binding = { companyId: "company", runId: "run" };
const terminal = (turnId: string) => ({ eventType: "turn.completed", runId: "run", turnId, sourceEventId: `src:${turnId}:end` } as unknown as PrpEvent);
const event = (eventType: string, turnId: string, payload: Record<string, unknown>, seq: number) =>
  ({ eventType, payload: { prpEvent: { runId: "run", turnId, sourceEventId: `src:${turnId}:${seq}`, payload } } });
const waitRefused = (turnId: string, seq: number) => event("harness.diagnostic", turnId, { code: "completion_wait_refused", tool: "paperclip_finish" }, seq);
const finalReply = (turnId: string, text: string, seq: number) => event("item.completed", turnId, { kind: "agentMessage", channel: "final", text }, seq);
const progress = (turnId: string, seq: number) => [
  event("item.started", turnId, { kind: "dynamicToolCall", item: { type: "tool_use", id: `call-${seq}`, name: "report_progress" } }, seq),
  event("item.completed", turnId, { kind: "dynamicToolCall", item: { type: "tool_result", id: `call-${seq}`, result: { disposition: "applied" } } }, seq + 1),
];
/** A database that answers the turn's event read with exactly these rows, as the query's filters would. */
const dbWith = (rows: { eventType: string; payload: unknown }[], turnId: string) => ({
  select: () => ({ from: () => ({ where: () => ({ orderBy: async () => rows.filter(row =>
    (row.payload as { prpEvent: { turnId: string } }).prpEvent.turnId === turnId) }) }) }),
}) as never;

describe("a task turn that replied but had every completion report refused", () => {
  it("settles as ended without an accepted finish when this turn refused a wait and answered", async () => {
    const rows = [...progress("t1", 1), waitRefused("t1", 3), finalReply("t1", "R145 READY", 4)];
    const result = await nativeFinishRefusedReplyResult(dbWith(rows, "t1"), binding, terminal("t1"), contract);
    expect(result).toMatchObject({ reportedWorkDisposition: "yielded",
      continuation: { kind: "response_wake", idempotencyKey: "native-finish-refused:run" }, evidence: [{ ref: "run-event:src:t1:4" }] });
  });

  it("counts a report_progress answer made in this turn when the final message is empty", async () => {
    const rows = [...progress("t1", 1), waitRefused("t1", 3), finalReply("t1", "  ", 4)];
    expect(await nativeFinishRefusedReplyResult(dbWith(rows, "t1"), binding, terminal("t1"), contract))
      .toMatchObject({ evidence: [{ ref: "run-event:src:t1:2" }] });
  });

  // A disposition retry (turn t2) whose finish is refused and which answers nothing must fail visibly: the progress
  // receipt of the earlier turn t1 is not its answer.
  it("does not count an earlier turn's progress receipt for a retry turn that answered nothing", async () => {
    const rows = [...progress("t1", 1), waitRefused("t1", 3), waitRefused("t2", 10), finalReply("t2", "", 11)];
    expect(await nativeFinishRefusedReplyResult(dbWith(rows, "t2"), binding, terminal("t2"), contract)).toBeNull();
  });

  it("keeps the ordinary recovery for a turn that answered but whose reports were never refused as a wait", async () => {
    const rows = [...progress("t1", 1), finalReply("t1", "R145 READY", 4)];
    expect(await nativeFinishRefusedReplyResult(dbWith(rows, "t1"), binding, terminal("t1"), contract)).toBeNull();
  });

  it("refuses a model report that claims the server's key, before any read", async () => {
    const db = { select: () => { throw new Error("no read expected"); } } as never;
    await expect(nativeCompletionFeedback(db, "run", { reportedWorkDisposition: "yielded",
      continuation: { kind: "response_wake", summary: "s", idempotencyKey: "native-finish-refused:run" } } as never))
      .rejects.toThrow(/reserved for Paperclip/);
  });
});

describe("how a turn that ended without an accepted finish settles", () => {
  const refusedFinish = {
    objectiveClaimSatisfied: false, objectiveSatisfied: false, allCriteriaSatisfied: false, verificationPassed: true,
    hasFailedVerification: false, hasBlockingRemainingWork: false, reportedDisposition: "yielded", summary: "s",
    contractRevisionMatches: true, criterionAssessments: [], verificationAssessments: [], verificationCaveats: [],
    acceptedEvidenceRefs: [], missingRequirements: [], rejectedEvidence: [], unverifiableEvidence: [], blocker: null,
    continuation: { kind: "response_wake", summary: "Wait for the next input on this task.", idempotencyKey: "native-finish-refused:run" },
    attentionRequests: [], ignoredAttentionRequests: [],
  } as unknown as NativeEvidenceAssessment;
  const arbitrate = (overrides: Partial<Parameters<typeof arbitrateNativeStatus>[0]>) => arbitrateNativeStatus({
    assessment: refusedFinish, terminalState: "succeeded", workspaceFinalizeStatus: "succeeded", agentId: "agent",
    priorIssueStatus: "in_progress", finishRefusedReply: true, ...overrides });

  it("keeps a worker's task in progress, waiting for the next input, with no retry", () => {
    const decision = arbitrate({});
    expect(decision).toMatchObject({ statusAction: "in_progress", toStatus: "in_progress", reasonCode: "response_wake_waiting_for_input" });
    expect(decision.effects).toEqual([{ kind: "release_checkout" }]);
  });

  it("keeps a reviewer on its unresolved-review recovery", () => {
    const decision = arbitrate({ priorIssueStatus: "in_review", nativeReviewOutcome: "pending" });
    expect(decision).toMatchObject({ statusAction: "preserve", toStatus: "in_review" });
    expect(decision.effects).toContainEqual(expect.objectContaining({ kind: "record_recovery", cause: "native_review_unresolved" }));
  });
});
