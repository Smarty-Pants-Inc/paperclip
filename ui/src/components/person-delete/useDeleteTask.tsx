import { useCallback, useEffect, useRef, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { describeError } from "@/api/errors";
import { heartbeatsApi } from "@/api/heartbeats";
import { issuesApi } from "@/api/issues";
import { useQueryView } from "@/components/QueryView";
import { Button } from "@/components/ui/button";
import { queryKeys } from "@/lib/queryKeys";
import { DeleteQuestion } from "./DeleteQuestion";

const NOW = { fresh: true, cache: "no-store" } as const;
const MAX_STOPS = 3;

/** The runs at work on the task or waiting in line for it, and the one that waits for its next try. */
async function runsOnTask(issueId: string) {
  const [live, active, task] = await Promise.all([
    heartbeatsApi.liveRunsForIssue(issueId, NOW), heartbeatsApi.activeRunForIssue(issueId, NOW), issuesApi.get(issueId, NOW),
  ]);
  const ids = live.map(run => run.id);
  if (active && (active.status === "running" || active.status === "queued")) ids.push(active.id);
  if (task.scheduledRetry && task.scheduledRetry.status !== "cancelled") ids.push(task.scheduledRetry.runId);
  return [...new Set(ids)];
}

/**
 * Deletes a whole task after one question. A run that loses its task while it works never ends, so the yes first presses the
 * page's ordinary Stop (`stopRun` settles when that run is over) and deletes only then. A refusal at any point leaves the task.
 */
export function useDeleteTask({ issue, pageRef, stopRun, onDeleted, onUnseenFailure }: {
  issue: Pick<Issue, "id"> | null | undefined;
  /** The task in the page's address. Leaving it takes the yes back, as Cancel does. */
  pageRef: string | undefined;
  stopRun: (runId: string) => Promise<unknown>;
  /** `here`: the person still looks at the task that is gone. */
  onDeleted: (here: boolean) => void;
  /** The person has left the task after the delete was sent, and the delete failed. */
  onUnseenFailure: (title: string, body: string) => void;
}) {
  const client = useQueryClient();
  const [asked, setAsked] = useState<{ id: string } | null>(null);
  const [step, setStep] = useState<"checking" | "stopping" | "deleting" | null>(null);
  const [error, setError] = useState<string | null>(null);
  // A Cancel while the agent stops takes the yes back: the wait may go on, the delete does not follow.
  const yes = useRef<object | null>(null);

  // The task lists leave hidden subtasks out. The preview of a pause names every task below this one, and pauses nothing.
  const subtasks = useQuery({
    queryKey: ["issues", "delete-question-subtasks", asked?.id ?? "pending"],
    queryFn: async () => (await issuesApi.previewTreeControl(asked!.id, { mode: "pause" })).issues.filter((task) => task.parentId === asked!.id).length,
    enabled: asked !== null,
    staleTime: 0,
    gcTime: 0,
  });
  const subtasksView = useQueryView(subtasks);
  const count = subtasks.data;

  const cancel = useCallback(() => { yes.current = null; setAsked(null); setStep(null); setError(null); }, []);
  useEffect(() => cancel, [cancel, pageRef]);
  const confirm = async (task: { id: string }) => {
    const own = yes.current = {};
    setError(null);
    setStep("checking");
    let sent = false;
    try {
      for (let stops = 0; ; stops++) {
        const runs = await runsOnTask(task.id);
        if (yes.current !== own) return;
        if (runs.length === 0) break;
        if (stops === MAX_STOPS) throw new Error("An agent keeps starting on this task. Pause the task, then delete it.");
        setStep("stopping");
        await Promise.all(runs.map(stopRun));
      }
      setStep("deleting");
      sent = true;
      await issuesApi.remove(task.id);
    } catch (refusal) {
      if (yes.current !== own) {
        if (sent) onUnseenFailure("Couldn’t delete the task", describeError(refusal).body);
        return;
      }
      setStep(null);
      setError(describeError(refusal).body);
      return;
    }
    onDeleted(yes.current === own);
    // A refused read is how this browser drops what it has saved of a task.
    void client.prefetchQuery({ queryKey: queryKeys.issues.detail(task.id), queryFn: () => issuesApi.get(task.id, NOW), staleTime: 0 });
  };

  return {
    ask: () => { if (issue) { setError(null); setAsked({ id: issue.id }); } },
    /** From the delete call on, a read of this task may say "not found" before the answer is here. */
    deleting: step === "deleting",
    question: (
      <DeleteQuestion
        open={asked !== null}
        title="Delete this task?"
        action="Delete task"
        working={step === "stopping" ? "Stopping the agent. This can take a few minutes." : step ? "Deleting the task…" : null}
        error={error}
        ready={count !== undefined}
        mayCancel={step !== "deleting"}
        onConfirm={() => { if (asked) void confirm(asked); }}
        onCancel={cancel}
      >
        <p>Everything on it goes: its messages, files and documents. If an agent is at work on it, the agent is stopped first.</p>
        {count ? <p>{count === 1 ? "Its subtask stays, as a task of its own." : `Its ${count} subtasks stay, as tasks of their own.`}</p> : null}
        {count !== undefined ? null : subtasksView.kind === "error" ? (
          <p>
            Couldn’t check whether it has subtasks.
            <Button type="button" variant="link" size="xs" onClick={subtasksView.retry}>Try again</Button>
          </p>
        ) : <p>Checking for subtasks…</p>}
      </DeleteQuestion>
    ),
  };
}
