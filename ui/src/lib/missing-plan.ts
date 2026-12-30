import type { AttentionItem, Issue } from "@paperclipai/shared";

const MISSING_PLAN_CAUSE = "plan_mode_plan_not_produced";

/** The Inbox card about an agent that finished twice in Plan mode without a plan. */
export function isMissingPlanCard(item: Pick<AttentionItem, "sourceKind" | "subject">) {
  return item.sourceKind === "recovery_action" && item.subject.metadata?.cause === MISSING_PLAN_CAUSE;
}

/** What the person can do about the missing plan, as the server says it. Null while no plan is missing. */
export function missingPlanNextStep(issue: Pick<Issue, "workMode" | "activeRecoveryAction">): string | null {
  const step = issue.activeRecoveryAction;
  return issue.workMode === "planning" && step?.cause === MISSING_PLAN_CAUSE && step.status === "active" ? step.nextAction : null;
}
