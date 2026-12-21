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
  const personChatHold = action?.ownerType === "user" && issue.conversationAgentId != null
    && action.ownerUserId != null && action.ownerUserId === issue.conversationUserId;
  if (!action || action.companyId !== issue.companyId || action.sourceIssueId !== issue.id
    || action.kind !== "active_run_watchdog" || (action.ownerType !== "board" && !personChatHold)
    || action.cause !== "native_continuation_requires_reconciliation"
    || !["active", "escalated"].includes(action.status) || ["done", "cancelled"].includes(issue.status)) return null;
  const { evidence } = action;
  if (evidence.executionReconciliation || evidence.workspaceRestoreFailure || evidence.workspaceRestoreRecovery
    || evidence.controllerAuthority || evidence.reason === "controller_process_space_unverified"
    || issue.executionBlocker?.workspaceRepairRequired || issue.interruption?.retryRefusal) return null;

  const source = evidence.runId ?? evidence.sourceRunId;
  const runId = typeof source === "string" && isUuidLike(source) ? source : null;
  const blocker = issue.executionBlocker;
  const run = blocker?.recoveryActionId === action.id && blocker.runId === runId ? blocker : null;
  const agentId = run?.agentId ?? action.returnOwnerAgentId;
  const stoppedChannel = issue.originKind === "chat_channel" && (run?.runStatus === "cancelled" || run?.runStatus === "interrupted");
  const canContinue = !stoppedChannel && issue.status === "blocked" && !issue.executionRunId && !issue.checkoutRunId
    && !!run?.agentId && run.agentId === issue.assigneeAgentId
    && ["failed", "timed_out", "cancelled", "interrupted"].includes(run.runStatus ?? "");
  return { action, agentId, runId, stoppedChannel, canContinue };
}

export function ContinuationHoldNotice({ hold, canResolve, onRecorded, className }: {
  hold: NonNullable<ReturnType<typeof boardContinuationHold>>;
  canResolve: boolean;
  onRecorded: () => void;
  className?: string;
}) {
  const { action, agentId, runId, stoppedChannel, canContinue } = hold;
  const personOwned = action.ownerType === "user";
  return (
    <section aria-label={personOwned ? "Task on hold for you" : "Board decision needed"} className={cn("flex flex-wrap items-center gap-3 rounded-lg bg-muted p-3 text-sm", className)}>
      <div className="min-w-0 flex-1 basis-64 break-words">
        <p className="font-medium">{personOwned ? "This task needs your attention" : "This task needs a board decision"}</p>
        <p>{action.nextAction} {personOwned
          ? "Check what the agent did before work can continue."
          : stoppedChannel
            ? "A board member must check the run, then close the task or request the remaining work in the original channel."
            : "A board member must check what the agent did before work can continue."}</p>
      </div>
      {canResolve && agentId && runId && (
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="outline" size="sm" asChild>
            <Link to={`/agents/${agentId}/runs/${runId}`} target="_blank" rel="noopener noreferrer">Inspect run</Link>
          </Button>
          {canContinue && <ReviewRun key={`${action.id}:${runId}`} issueId={action.sourceIssueId} actionId={action.id}
            runId={runId} onRecorded={onRecorded} />}
        </div>
      )}
    </section>
  );
}

function ReviewRun({ issueId, actionId, runId, onRecorded }: {
  issueId: string; actionId: string; runId: string; onRecorded: () => void;
}) {
  const id = useId();
  const [stopped, setStopped] = useState(false);
  const [outcome, setOutcome] = useState<ExecutionReconciliation["actionOutcome"] | "">("");
  const [evidence, setEvidence] = useState("");
  const ready = stopped && outcome !== "" && evidence.trim().length >= 20;
  const submit = useMutation({
    mutationFn: () => {
      if (!ready || !outcome) throw new Error("Check the run and record its outcome first.");
      return issuesApi.resolveRecoveryAction(issueId, {
        actionId, outcome: "restored", sourceIssueStatus: "todo",
        executionReconciliation: { runId, providerStopped: true, actionOutcome: outcome, outcomeEvidence: evidence.trim() },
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
        </fieldset>
        {submit.error && <p role="alert" className="text-sm text-destructive">{describeError(submit.error).body}</p>}
        <DialogFooter className="sm:justify-between">
          <DialogClose asChild><Button variant="outline" disabled={submit.isPending}>Keep on hold</Button></DialogClose>
          <Button disabled={!ready || submit.isPending} onClick={() => submit.mutate()}>
            {submit.isPending ? "Recording…" : "Record and continue"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
