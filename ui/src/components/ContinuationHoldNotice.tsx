import { useId, useState } from "react";
import { useMutation } from "@tanstack/react-query";
import { isUuidLike, type ExecutionReconciliation, type Issue } from "@paperclipai/shared";
import { describeError } from "@/api/errors";
import { issuesApi } from "@/api/issues";
import { Link } from "@/lib/router";
import { cn } from "@/lib/utils";
import { Button } from "./ui/button";
import { Checkbox } from "./ui/checkbox";
import { Dialog, DialogClose, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle, DialogTrigger } from "./ui/dialog";
import { Label } from "./ui/label";
import { NativeSelect } from "./ui/select";
import { Textarea } from "./ui/textarea";

export function boardContinuationHold(issue: Issue) {
  const action = issue.activeRecoveryAction;
  if (!action || action.companyId !== issue.companyId || action.sourceIssueId !== issue.id
    || action.kind !== "active_run_watchdog" || action.ownerType !== "board"
    || action.cause !== "native_continuation_requires_reconciliation"
    || !["active", "escalated"].includes(action.status) || ["done", "cancelled"].includes(issue.status)) return null;
  const { evidence } = action;
  const source = evidence.runId ?? evidence.sourceRunId;
  const runId = typeof source === "string" && isUuidLike(source) ? source : null;
  const blocker = issue.executionBlocker;
  const run = blocker?.recoveryActionId === action.id && blocker.runId === runId ? blocker : null;
  const returned = Boolean(run && evidence.replayDisposition && action.returnOwnerAgentId === run.agentId);
  const repair = returned && run?.canRecordWorkspaceRepair === true;
  // IssueDetail shows this notice instead of the Retry control, never both.
  const offersRetry = !issue.interruption?.retryRefusal && (repair
    ? run?.canRetry === true && issue.interruption?.canRetry !== false
    : issue.interruption?.canRetry === true);
  if (evidence.executionReconciliation || evidence.controllerAuthority || evidence.reason === "controller_process_space_unverified"
    || (!repair && (evidence.workspaceRestoreFailure || evidence.workspaceRestoreRecovery || blocker?.workspaceRepairRequired))
    || (returned ? offersRetry : issue.interruption?.retryRefusal)) return null;
  const agentId = run?.agentId ?? action.returnOwnerAgentId;
  const stoppedChannel = issue.originKind === "chat_channel" && (run?.runStatus === "cancelled" || run?.runStatus === "interrupted");
  const canContinue = !stoppedChannel && (issue.status === "blocked" || (returned && ["in_progress", "todo"].includes(issue.status)))
    && !issue.executionRunId && !issue.checkoutRunId
    && !!run?.agentId && run.agentId === issue.assigneeAgentId
    && ["failed", "timed_out", "cancelled", "interrupted"].includes(run.runStatus ?? "");
  return { action, agentId, runId, stoppedChannel, canContinue, repairStatus: repair ? issue.status : null };
}

export function ContinuationHoldNotice({ hold, canResolve, onRecorded, className }: {
  hold: NonNullable<ReturnType<typeof boardContinuationHold>>;
  canResolve: boolean;
  onRecorded: () => void;
  className?: string;
}) {
  const { action, agentId, runId, stoppedChannel, canContinue } = hold;
  return (
    <section aria-label="Board decision needed" className={cn("flex flex-wrap items-center gap-3 rounded-lg bg-muted p-3 text-sm", className)}>
      <div className="min-w-0 flex-1 basis-64 break-words">
        <p className="font-medium">This task needs a board decision</p>
        <p>{hold.repairStatus && canContinue
          ? "Check the stopped run and verify the repaired files before recording the outcome. Recording the repair won’t restart the task."
          : <>{action.nextAction} {stoppedChannel
            ? "A board member must check the run, then close the task or request the remaining work in the original channel."
            : !action.evidence.replayDisposition && "A board member must check what the agent did before work can continue."}</>}</p>
      </div>
      {canResolve && agentId && runId && (
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="outline" size="sm" asChild>
            <Link to={`/agents/${agentId}/runs/${runId}`} target="_blank" rel="noopener noreferrer">Inspect run</Link>
          </Button>
          {canContinue && <ReviewRun key={`${action.id}:${runId}`} issueId={action.sourceIssueId} actionId={action.id}
            runId={runId} repairStatus={hold.repairStatus} onRecorded={onRecorded} />}
        </div>
      )}
    </section>
  );
}

function ReviewRun({ issueId, actionId, runId, repairStatus, onRecorded }: {
  issueId: string; actionId: string; runId: string; repairStatus: Issue["status"] | null; onRecorded: () => void;
}) {
  const id = useId();
  const [stopped, setStopped] = useState(false);
  const [outcome, setOutcome] = useState<ExecutionReconciliation["actionOutcome"] | "">("");
  const [evidence, setEvidence] = useState("");
  const [repair, setRepair] = useState("");
  const missing = !stopped ? "Confirm that the agent and its tools stopped."
    : !outcome ? "Choose which actions the agent completed."
    : evidence.trim().length < 20 ? "Describe what you verified in at least 20 characters."
    : repairStatus && repair.trim().length < 20 ? "Describe the repair in at least 20 characters."
    : null;
  const submit = useMutation({
    mutationFn: () => {
      if (missing || !outcome) throw new Error("Check the run and record its outcome first.");
      return issuesApi.resolveRecoveryAction(issueId, {
        actionId, outcome: "restored", sourceIssueStatus: repairStatus ?? "todo",
        executionReconciliation: { runId, providerStopped: true, actionOutcome: outcome, outcomeEvidence: evidence.trim(),
          ...(repairStatus ? { workspaceRepairEvidence: repair.trim() } : {}) },
      });
    },
    onSuccess: onRecorded,
  });
  if (submit.isSuccess) return <span role="status">Review closed.</span>;
  return (
    <Dialog>
      <DialogTrigger asChild><Button size="sm">Review outcome</Button></DialogTrigger>
      <DialogContent className="max-h-(--sz-85vh) overflow-y-auto">
        <DialogHeader>
          <DialogTitle>Review the stopped run</DialogTitle>
          <DialogDescription>Check the run and any changes it made. If you’re unsure what happened, leave the task on hold.</DialogDescription>
        </DialogHeader>
        <fieldset disabled={submit.isPending} className="grid min-w-0 gap-3">
          <Label className="flex items-center gap-2">
            <Checkbox checked={stopped} onCheckedChange={value => setStopped(value === true)} />
            I verified that the agent and its tools stopped.
          </Label>
          <Label htmlFor={`${id}-outcome`}>Which actions did the agent complete?</Label>
          <NativeSelect id={`${id}-outcome`} value={outcome} className="text-base md:text-sm" onChange={event => {
            const value = event.target.value;
            if (value === "completed" || value === "not_performed" || value === "mixed" || value === "") setOutcome(value);
          }}>
            <option value="">Choose an outcome</option>
            <option value="completed">All actions</option>
            <option value="not_performed">None</option>
            <option value="mixed">Some actions</option>
          </NativeSelect>
          <Label htmlFor={`${id}-evidence`}>What did you verify, and what must not be repeated?</Label>
          <Textarea id={`${id}-evidence`} maxLength={12000} placeholder="Describe the evidence in at least 20 characters"
            value={evidence} onChange={event => setEvidence(event.target.value)} />
          {repairStatus && <>
            <Label htmlFor={`${id}-repair`}>How did you verify the repaired files?</Label>
            <Textarea id={`${id}-repair`} maxLength={12000} placeholder="Describe the repair in at least 20 characters"
              value={repair} onChange={event => setRepair(event.target.value)} />
            <p>Recording the repair won’t restart the task. Send a new message when you’re ready to continue.</p>
          </>}
        </fieldset>
        {missing && <p id={`${id}-missing`} role="status" className="text-sm text-muted-foreground">{missing}</p>}
        {submit.error && <p role="alert" className="text-sm text-destructive">{describeError(submit.error).body}</p>}
        <DialogFooter className="sm:justify-between">
          <DialogClose asChild><Button variant="outline" disabled={submit.isPending}>Keep on hold</Button></DialogClose>
          <Button className="transition-colors" disabled={!!missing || submit.isPending}
            aria-describedby={missing ? `${id}-missing` : undefined} onClick={() => submit.mutate()}>
            {submit.isPending ? "Recording…" : repairStatus ? "Record repair" : "Record and continue"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
