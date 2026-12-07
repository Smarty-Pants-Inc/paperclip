import { describeError } from "../api/errors";
import type { IssueRelationIssueSummary, TaskInterruptionPresentation } from "@paperclipai/shared";
import { AlertCircle } from "lucide-react";
import { Link } from "@/lib/router";
import { createIssueDetailPath } from "../lib/issueDetailBreadcrumb";
import { Button } from "./ui/button";
import { cn } from "../lib/utils";
import { useSecondTick } from "../hooks/useSecondTick";
import { TaskProjectAccessNotice } from "./TaskProjectAccessNotice";
import { ProviderFailureNotice } from "./ProviderFailureNotice";
import { LockedIssueChip, isLockedIssueStub } from "./LockedIssueChip";
import { PreviousServerStopConfirmation } from "./WorkspaceExportRecovery";
import { issuesApi } from "../api/issues";

const recoveryStepText: Record<NonNullable<TaskInterruptionPresentation["recoveryStep"]>, string> = {
  checking_previous_run: "Checking that the previous attempt stopped",
  saving_previous_files: "Saving files from the previous attempt",
  finishing_recovery: "Finishing recovery of saved work",
};

/** A budget hard stop holds saved work. Only a task that already ran has an
 * attempt to report; a task refused before its first run just waits. */
function budgetWaitText(presentation: TaskInterruptionPresentation) {
  const wait = "It is waiting for the budget to allow new work. Raise the budget in Costs.";
  return presentation.observedRunId || presentation.sourceRunIds.length
    ? `Couldn’t finish this attempt. Your message is saved. ${wait}`
    : `This task has not started. ${wait}`;
}
const isBudgetWait = (presentation: TaskInterruptionPresentation | null | undefined) =>
  presentation?.state === "waiting_for_user" && presentation.userAction === "budget";

const blockerAction: Record<string, string> = {
  blocked: "Blocked: open it to Retry",
  cancelled: "Cancelled: remove or replace it",
  done: "Saving its files",
};

/** One ordinary interruption surface. Technical records remain in diagnostics. */
function hasDecisiveStartupFact(presentation?: TaskInterruptionPresentation | null, blocker?: ExecutionBlocker | null,
  wait?: IssueQueuedCommentQueue["executionWait"]) {
  return Boolean(presentation?.projectAccess || presentation?.setupFailure || presentation?.workspaceFailure
    || blocker?.workspaceRepairRequired || wait?.reason === "workspace_repair_required"
    || presentation?.retryWait?.reason === "workspace_repair_required");
}

/** Legacy projections can describe a wait without a workspace status. This is
 * presentation only: neither prose nor tone grants a continuation capability. */
function isWaitingCopy(text: string) {
  return /\bwaiting\b|\bis recovering\b|\bautomatically\b|\bis finishing\b|\bis still shutting down\b/i.test(text)
    && !/\bfailed\b|\brefused\b|\bdenied\b|couldn[’']t|could not|can[’']t/i.test(text);
}

const retryAlternative = "Or press Retry to try again now.";
const hasRetryInstruction = (text: string) => /\bretry\s+to\b|\b(?:press|click|choose|select)\s+retry\b/i.test(text);
const hasOtherContinuation = (text: string) => /\bsend\s+(?:a\s+(?:new\s+)?|your\s+|another\s+|new\s+)(?:chat\s+)?message\b|\/new\b/i.test(text);

function statusCopy(text: string, content: ReactNode) {
  return <TaskStatusCopy text={text}>{content}</TaskStatusCopy>;
}

export function ExecutionBlockerNotice(props: Omit<ComponentProps<typeof ExecutionBlockerNoticeContent>, "heldVisible" | "retainingSlowStatus">) {
  const { heldVisible } = useTaskChatStatus();
  const errorState = useRef<{ error: Error; presentation: string; active: boolean } | null>(null);
  const identity = JSON.stringify([props.presentation, props.blocker]);
  if (!props.error) errorState.current = null;
  else if (errorState.current?.error !== props.error) errorState.current = { error: props.error, presentation: identity, active: true };
  else if (errorState.current.presentation !== identity) errorState.current.active = false;
  const error = errorState.current?.active ? props.error : null;
  const repair = props.blocker?.workspaceRepairRequired || props.queuedMessageWait?.reason === "workspace_repair_required"
    || props.presentation?.retryWait?.reason === "workspace_repair_required";
  const stopped = isPersonStoppedRun({ resultJson: props.observedResultJson, errorCode: props.observedErrorCode });
  const refused = isExecutionRetryRefused(props.presentation, props.observedErrorCode ?? props.blocker?.cause, props.observedResultJson);
  const retainSlowStatus = props.takingLonger && hasDecisiveStartupFact(props.presentation, props.blocker, props.queuedMessageWait)
    && (!stopped || repair && !(props.blocker?.savedMessageCount))
    && !(refused && props.presentation?.state === "failed" && props.presentation.failure);
  const retainSlowRetry = props.presentation?.projectAccess && props.canRetry && !refused
    && (props.presentation.canRetry || props.blocker?.canRetry);
  return <><ExecutionBlockerNoticeContent {...props} error={error} heldVisible={heldVisible} retainingSlowStatus={Boolean(retainSlowStatus)} />
    {retainSlowStatus ? <div role="status" className={cn("flex items-center justify-between gap-2 text-sm text-muted-foreground", props.className)}>
      <span>Taking longer than usual…{retainSlowRetry ? ` ${retryAlternative}` : ""}</span>
      {retainSlowRetry ? <Button variant="outline" size="sm" onClick={props.onRetry} data-testid="task-execution-retry">Retry</Button> : null}
    </div> : null}</>;
}

function ExecutionBlockerNoticeContent({ heldVisible = false, retainingSlowStatus = false, presentation, observedStatus, observedResultJson, observedErrorCode, blocker, canRetry, onRetry, optimistic, takingLonger, error, className, issueId, companyId, agentName, projectName, blockers, savedMessageBlocked = false, conversationMode = false, remedyControls, queuedMessageWait, compact = false, hideQuestionReminder }: {
  presentation: TaskInterruptionPresentation | null | undefined;
  companyId?: string;
  blockers?: IssueRelationIssueSummary[];
  hideQuestionReminder?: boolean;
  canRetry: boolean;
  onRetry: () => void;
  optimistic?: boolean;
  takingLonger?: boolean;
  error?: Error | null;
  className?: string;
  issueId?: string;
  agentName?: string;
  projectName?: string;
}) {
  useSecondTick(presentation?.state === "retry_scheduled");
  if (presentation?.projectAccess && !optimistic && !takingLonger) return <TaskProjectAccessNotice
    access={presentation.projectAccess} issueId={issueId} agentName={agentName} projectName={projectName}
    canRetry={canRetry && presentation.canRetry} onRetry={onRetry} error={error} className={className} />;
  if (error && !optimistic && !takingLonger) return <div role="alert" className={cn("flex items-center justify-between gap-2 text-sm text-destructive", className)}><span>{describeError(error).body}</span>{canRetry && <Button variant="outline" size="sm" onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}</div>;
  if (takingLonger) return <div role="status" className={cn("flex items-center justify-between gap-2 text-sm text-muted-foreground", className)}><span>Taking longer than usual…</span>{canRetry && <Button variant="outline" size="sm" onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}</div>;
  const step = !optimistic && presentation?.responsibility === "system" && presentation.recoveryStep
    && ["working", "retry_scheduled"].includes(presentation.state) ? recoveryStepText[presentation.recoveryStep] : null;
  const retryIn = "Trying again…";
  if (!optimistic && presentation?.state === "waiting_for_user" && presentation.userAction === "question") {
    if (hideQuestionReminder && !(canRetry && presentation.canRetry)) return null;
    return statusCopy(`Respond to the pending question to continue.${canRetry && presentation.canRetry ? ` ${retryAlternative}` : ""}`, <div role="status" data-testid="task-execution-waiting" className={cn(compact
      ? "flex min-w-0 flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground"
      : "flex items-center justify-between gap-2 rounded-lg bg-destructive/10 p-4 text-sm text-foreground", className)}>
      {!compact ? <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" /> : null}
      {!hideQuestionReminder && <span>Respond to the pending question to continue.{canRetry && presentation.canRetry ? ` ${retryAlternative}` : ""}</span>}      {canRetry && presentation.canRetry && <Button variant="outline" size="sm" onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
    </div>);
  }
  if (!optimistic && !presentation?.retryWait && presentation?.providerFailure && ["failed", "retry_scheduled", "waiting_for_user"].includes(presentation.state)) {
    // Saved-work recovery is what the task waits for, so name it over the
    // generic automatic-retry line while keeping the provider explanation.
    return statusCopy(`${providerFailureTitle(presentation.providerFailure)}. ${presentation.providerFailure.message}`, <ProviderFailureNotice failure={presentation.providerFailure} className={className}
      actions={<>
        {presentation.userAction === "provider_billing" && <Button variant="outline" size="sm" asChild><Link to="/apps">Review AI account</Link></Button>}
        {canRetry && presentation.canRetry && <Button variant="outline" size="sm" onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </>}>
      {presentation.state === "retry_scheduled" && <p>{step ? `${step}…` : "Paperclip will retry automatically."}</p>}
      {presentation.userAction === "provider_billing" && <p>Check your provider account’s billing and usage allowance, then retry.</p>}
      {isBudgetWait(presentation) && <p data-testid="task-execution-waiting">It is waiting for the budget to allow new work. Raise the budget in Costs.</p>}
    </ProviderFailureNotice>;
  }
  if (step && presentation?.state === "working") return <div role="status" aria-label="Task status"
    className={cn("text-sm text-muted-foreground", className)}>{`${step}…`}</div>;
  if (!optimistic && presentation?.state === "working" && presentation.retryAction === "move_forward" && presentation.canRetry)
    return <div role="status" aria-label="Task status" className={cn("flex items-center justify-between gap-3 text-sm text-muted-foreground", className)}>
      <span className="min-w-0 flex-1">Waiting for the agent to finish other work. Paperclip continues this task by itself.</span>
      {canRetry && <Button variant="outline" size="sm" className="shrink-0" onClick={onRetry} data-testid="task-execution-move-forward">Move it forward now</Button>}
    </div>;
  // A task that has not started yet names the admission hold it waits for.
  if (!optimistic && presentation?.state === "working" && presentation.retryWait) {
    const dependencies = presentation.retryWait.reason === "dependency_blocked" ? blockers ?? [] : [];
    const unfinished = dependencies.filter(blocker => isLockedIssueStub(blocker) || blocker.status !== "done");
    const waitingOn = unfinished.length ? unfinished : dependencies;
    return <div role="status" aria-label="Task status" className={cn("text-sm text-muted-foreground", className)}>
      <p>{presentation.retryWait.message}</p>
      {waitingOn.length ? <ul className="mt-1 space-y-0.5" data-testid="retry-waiting-on">
        {waitingOn.map(blocker => isLockedIssueStub(blocker)
          ? <li key={blocker.id} className="flex min-w-0 items-center gap-2"><LockedIssueChip identifier={blocker.identifier} /></li>
          : <li key={blocker.id} className="flex min-w-0 items-center gap-2">
          <Link to={createIssueDetailPath(blocker.identifier ?? blocker.id)}
            className="font-mono text-xs text-foreground underline-offset-2 hover:underline">
            {blocker.identifier ?? "Task"}
          </Link>
          <span className="min-w-0 truncate">{blocker.title}</span>
          <span className="shrink-0 text-xs">{blockerAction[blocker.status] ?? blocker.status.replace(/_/g, " ")}</span>
        </li>)}
      </ul> : null}
    </div>;
  }
  if (!optimistic && presentation?.userAction === "confirm_run_stopped" && presentation.observedRunId && issueId && companyId) {
    const runId = presentation.observedRunId;
    return <PreviousServerStopConfirmation key={`${issueId}:${runId}`} runId={runId} formId={runId} issueId={issueId} companyId={companyId}
      className={className} confirmStop={stopEvidence => issuesApi.confirmRunStopped(issueId, { runId, stopEvidence })}
      copy={{ waiting: presentation.retryWait?.message ?? "Paperclip can't confirm that the previous run stopped. Your message is saved.",
        question: "How did you confirm that no agent is still working on this task?",
        placeholder: "For example: no codex or claude process for this task is running on the server host.",
        resuming: "Starting your Retry…", confirm: "Confirm it stopped" }} />;
  }
  // Other person-owned decisions have their own card on the task (approval,
  // project access, ...). A budget hold has none, so name it here and keep the
  // failure visible. The saved attempt starts by itself once the budget allows.
  if (!optimistic && presentation && isBudgetWait(presentation)) return (
    <div className={cn("pt-4", className)}>
      <div role="status" aria-label="Task status" data-testid="task-execution-waiting"
        className="flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground">
        <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
        <span className="min-w-0 flex-1">{budgetWaitText(presentation)}</span>
      </div>
    </div>
  );
  if (!optimistic && presentation?.userAction === "unblock") return (
    <div className={cn("pt-4", className)}>
      <div role="status" aria-label="Task status" data-testid="task-execution-waiting"
        className="flex items-center justify-between gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground">
        <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
        <span className="min-w-0 flex-1">The agent stopped and needs your help to continue. Read its last comment, do what it asks, then Retry.</span>
        {canRetry && presentation.canRetry && <Button variant="outline" size="sm" className="shrink-0" onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </div>
    </div>
  );
  if (optimistic || !presentation || presentation.responsibility !== "system" ||
      !["failed", "retry_scheduled"].includes(presentation.state)) return null;
  return (
    <div className={cn(presentation.state === "failed" && "pt-4", className)}>
      <div role="status" aria-label="Task status" className={cn(
        "flex items-center justify-between gap-3 text-sm",
        presentation.state === "failed" ? "rounded-lg bg-destructive/10 p-4 text-foreground" : "text-muted-foreground",
      )}>
        {presentation.state === "failed" && <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />}
        <span className="min-w-0 flex-1">{presentation.state === "retry_scheduled"
          ? step ? `${step}. ${retryIn}`
            : presentation.setupFailure ? `${presentation.setupFailure.message}. ${retryIn}` : retryIn
          : presentation.retryWait ? presentation.retryWait.message
          : presentation.workspaceFailure
            ? <>Couldn’t prepare the task folders. {presentation.workspaceFailure.message}</>
          : presentation.setupFailure
            ? <>Couldn’t set up the task workspace. {presentation.setupFailure.message}. Fix the command in the project’s workspace settings, then retry.</>
            : "Couldn’t finish this attempt. Your message is saved."}</span>
        {canRetry && presentation.canRetry && <Button variant="outline" size="sm" className="shrink-0" onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </div>
    </div>
  );
}
