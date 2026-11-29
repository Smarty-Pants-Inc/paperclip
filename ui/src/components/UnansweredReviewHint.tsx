import { createContext, useContext, useMemo, type ReactNode } from "react";
import type { ExecutionProjection, IssueThreadInteraction } from "@paperclipai/shared";

type UnansweredDecision = NonNullable<ExecutionProjection["unansweredDecision"]>;
export type ReviewViewer = { board: boolean; agentId?: string | null };
const ReviewContext = createContext<{
  decisions: ReadonlyMap<string, UnansweredDecision>;
  viewer: ReviewViewer;
}>({ decisions: new Map(), viewer: { board: false } });

/** Only current projections are retained; removing the field removes the hint. */
export function UnansweredReviewProvider({ runs, viewer, children }: {
  runs: ReadonlyArray<{ execution?: ExecutionProjection | null }>;
  viewer: ReviewViewer;
  children: ReactNode;
}) {
  const decisions = useMemo(() => {
    const byInteraction = new Map<string, UnansweredDecision>();
    for (const run of runs) {
      const decision = run.execution?.unansweredDecision;
      if (!decision) continue;
      const previous = byInteraction.get(decision.interactionId);
      if (!previous || decision.since > previous.since) byInteraction.set(decision.interactionId, decision);
    }
    return byInteraction;
  }, [runs]);
  return <ReviewContext.Provider value={{ decisions, viewer }}>{children}</ReviewContext.Provider>;
}

// Stored codes only. Never parse or echo diagnostic text, even for unknown codes.
export function reviewRefusalReason(code: string | null): string {
  switch (code) {
    case "native_predecessor_retirement_unproven":
    case "native_session_close_unrecoverable":
      return "its sandbox did not stop cleanly";
    case "runner_harness_state_mismatch":
    case "runner_state_identity_mismatch":
      return "its saved session could not be resumed safely";
    case "provider_transport_failed":
      return "its connection to the runner failed";
    case "native_provider_model_rejected":
      return "its AI model was unavailable";
    default:
      return "its run was refused";
  }
}

export function UnansweredReviewHint({ interaction }: { interaction: IssueThreadInteraction }) {
  const { decisions, viewer } = useContext(ReviewContext);
  const decision = decisions.get(interaction.id);
  if (!decision || interaction.status !== "pending" || interaction.kind !== "request_confirmation"
    || interaction.payload.target?.type !== "custom" || interaction.payload.target.key !== "native_completion_review"
    || !(viewer.board && decision.mayAnswer.board
      || viewer.agentId && decision.mayAnswer.agentIds.includes(viewer.agentId))) return null;
  return <p className="text-xs text-muted-foreground" data-unanswered-review>
    This review is waiting on an agent that could not run ({reviewRefusalReason(decision.refusal)}). A board member can answer it here.
  </p>;
}
