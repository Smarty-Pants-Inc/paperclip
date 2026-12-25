import type { Issue, IssueBlockerAttention } from "@paperclipai/shared";

/** Read-only task evidence. Never use this presentation to admit or stop work. */
export interface TaskStatusPresentationInput {
  status: string;
  id?: string;
  assigneeUserId?: string | null;
  /** True only for an in-review task assigned to a person; never carries the person's id. */
  personReview?: boolean;
  displayStatus?: string | null;
  externalConversationState?: "active" | "waiting" | null;
  blockerAttention?: IssueBlockerAttention | null;
  interruption?: Issue["interruption"];
  /** The server's word on who must act. Absent when a response did not work it out. */
  actionRequired?: unknown;
}

export interface TaskStatusPresentation {
  /** Key into the unified StatusGlyph icon/colour tables. */
  glyphStatus: string;
  label: string;
  /** Full accessible/tooltip copy, including the next action or wait. */
  ariaLabel: string;
}

export function taskStatusLabel(status: string): string {
  return status.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase());
}

function waitingLabel(attention: IssueBlockerAttention | null | undefined): string {
  // Stock wording for covered waits: the count, or the one task when it is known.
  const count = attention?.coveredBlockerCount ?? 0;
  const one = count === 1 ? attention?.sampleBlockerIdentifier : null;
  if (attention?.reason === "active_child") {
    return one ? `Blocked · waiting on active sub-task ${one}` : `Blocked · waiting on ${count} active sub-task${count === 1 ? "" : "s"}`;
  }
  if (attention?.reason === "active_dependency") {
    return one ? `Blocked · covered by active dependency ${one}` : `Blocked · covered by ${count} active ${count === 1 ? "dependency" : "dependencies"}`;
  }
  if (attention?.reason === "stalled_review") return "Blocked · waiting on review";
  // Compact responses can name a blocking task, but not who must act on it.
  const blocker = attention?.terminalBlocker?.identifier
    ?? attention?.sampleBlockerIdentifier ?? attention?.sampleStalledBlockerIdentifier;
  if (blocker) return `Blocked · waiting on ${blocker}`;
  if (attention && attention.unresolvedBlockerCount > 0) {
    return `Blocked · waiting on ${attention.unresolvedBlockerCount} ${attention.unresolvedBlockerCount === 1 ? "task" : "tasks"}`;
  }
  return "Blocked · waiting";
}

/** Only the server says who must act (`actionRequired`); a screen never guesses it. */
function personAction(input: TaskStatusPresentationInput): string | null {
  const required = input.actionRequired;
  if (required === true) return "Take the requested action";
  if (required && typeof required === "object") {
    return "action" in required && typeof required.action === "string" && required.action.trim()
      ? required.action.trim() : "Take the requested action";
  }
  // A review assigned to a person waits for that person's verdict.
  return input.status === "in_review" && (input.personReview || input.assigneeUserId) ? "Decide approval" : null;
}

/**
 * One state → glyph/label rule. A blocked or in-review task is red only when
 * somebody must act on it. These inputs are task read results, not loading state:
 * no action is a wait, never a resting checking sign. Blocker attention names
 * the wait but cannot identify a person. A required action wins over pause
 * evidence; other paused work stays paused.
 */
export function resolveTaskStatusPresentation(input: TaskStatusPresentationInput, context: "task" | "lifecycle" | "summary" = "task"): TaskStatusPresentation {
  const { status, displayStatus, externalConversationState, blockerAttention, interruption } = input;
  const action = personAction(input);
  // Completed/cancelled and optimistic canonical transitions win over stale
  // projections. Resolve task projections before applying lifecycle colour so
  // idle, monitoring and paused never revert to their raw stored status.
  const projectedStatus = status === "in_progress" ? (displayStatus ?? status) : status;
  if (projectedStatus === "in_review" && action && context === "task" && externalConversationState !== "waiting") {
    return { glyphStatus: "blocked", label: `Person: ${action}`, ariaLabel: `Person: ${action}` };
  }
  if (!action && (status === "paused" || (status === "blocked"
      && interruption?.state === "waiting_for_user" && interruption.userAction === "resume"))) {
    return { glyphStatus: "paused", label: "Paused", ariaLabel: "Paused" };
  }
  if (projectedStatus === "blocked" || (projectedStatus === "paused" && action)) {
    // Static lanes/filter/picker options describe a lifecycle, not an emergency.
    if (context === "lifecycle") {
      return { glyphStatus: "blocked_lifecycle", label: "Blocked", ariaLabel: "Blocked" };
    }
    // Summaries use bounded, stable buckets, not one segment per action/child.
    const label = context === "summary"
      ? (action ? "Needs a person" : "Waiting")
      : (action ? `Person: ${action}` : waitingLabel(blockerAttention));
    // Aggregated counts are not emergencies; only the individual task is red.
    const glyphStatus = action ? (context === "summary" ? "blocked_lifecycle" : "blocked") : "in_queue";
    return { glyphStatus, label, ariaLabel: label };
  }
  const visibleStatus = projectedStatus === "in_review" && externalConversationState === "waiting"
    ? "idle"
    : projectedStatus;
  return { glyphStatus: visibleStatus, label: taskStatusLabel(visibleStatus), ariaLabel: taskStatusLabel(visibleStatus) };
}

function hasAssigneeId(value: unknown): boolean {
  return typeof value === "string" && value.length > 0;
}

/** Spread this on every task status surface so no view drops human-wait evidence. */
export function taskStatusIconProps(task: TaskStatusPresentationInput & { metadata?: Record<string, unknown> }): TaskStatusPresentationInput {
  // An explicit assignment (null included) decides; a second projection without one keeps the bit.
  const personReview = task.assigneeUserId !== undefined
    ? hasAssigneeId(task.assigneeUserId)
    : hasAssigneeId(task.metadata?.assigneeUserId) || task.personReview;
  return {
    id: task.id,
    status: task.status,
    ...(task.status === "in_review" && personReview ? { personReview: true } : {}),
    displayStatus: task.displayStatus ?? null,
    externalConversationState: task.externalConversationState ?? null,
    blockerAttention: task.blockerAttention ?? null,
    interruption: task.interruption ?? null,
    ...(Object.hasOwn(task, "actionRequired") ? { actionRequired: task.actionRequired } : {}),
  };
}
