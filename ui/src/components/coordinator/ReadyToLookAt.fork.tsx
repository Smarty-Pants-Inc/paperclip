import { useState } from "react";
import type { Agent } from "@paperclipai/shared";
import type { FinishedTask } from "@/api/attention";
import { AgentAvatar } from "@/components/AgentAvatar";
import { InboxArchiveButton } from "@/components/IssueRow";
import { Button } from "@/components/ui/button";
import { useTaskArchiveAction } from "@/hooks/useTaskArchiveAction";
import { ANALYTICS_WORK_CONTENT_CLASS } from "@/lib/analytics/privacy";
import { timeAgo } from "@/lib/timeAgo";
import { cn, issueUrl } from "@/lib/utils";
import { NeedsYouAnchor } from "./NeedsYouCardKit";

const FIRST_ROWS = 5;

/** Fork: one line per finished task above the cards: what it is, who finished it and when. */
export function ReadyToLookAt({ tasks, companyId, userId, agentMap }: {
  tasks: readonly FinishedTask[] | null; companyId: string; userId: string | null; agentMap: ReadonlyMap<string, Agent>;
}) {
  const [all, setAll] = useState(false);
  const archiveAction = useTaskArchiveAction(companyId, userId);
  if (!tasks?.length) return null;
  return <section aria-label="Ready to look at" className="space-y-2" data-ready-to-look-at>
    <h2 className="text-base font-medium">Ready to look at</h2>
    <ul className="divide-y divide-border">{(all ? tasks : tasks.slice(0, FIRST_ROWS)).map(task => {
      const agent = task.agentId ? agentMap.get(task.agentId) : undefined;
      const archive = archiveAction({ id: task.id, companyId, isArchivedForMe: false });
      return <li key={task.id} className="group flex min-w-0 items-center gap-2 pointer-coarse:[&_button]:size-11">
        <NeedsYouAnchor href={issueUrl(task)} className="flex min-h-11 min-w-0 flex-1 items-center gap-2.5 rounded-md py-2 hover:bg-muted">
          <AgentAvatar agent={agent} name={agent?.name ?? "Agent"} size={24} />
          <span className="flex min-w-0 flex-1 flex-col sm:flex-row sm:items-baseline sm:gap-3">
            <span className={cn("min-w-0 flex-1 truncate text-sm font-medium", ANALYTICS_WORK_CONTENT_CLASS)} title={task.title}>{task.title}</span>
            <span className="truncate text-xs text-muted-foreground">{agent ? `${agent.name} finished this` : "Finished"} · <time dateTime={task.finishedAt}
              title={new Date(task.finishedAt).toLocaleString()}>{timeAgo(task.finishedAt)}</time></span>
          </span>
        </NeedsYouAnchor>
        {archive ? <InboxArchiveButton iconOnly onArchive={archive.onClick} disabled={archive.disabled} /> : null}
      </li>;
    })}</ul>
    {!all && tasks.length > FIRST_ROWS ? <Button variant="ghost" size="sm" onClick={() => setAll(true)}>Show all {tasks.length}</Button> : null}
  </section>;
}
