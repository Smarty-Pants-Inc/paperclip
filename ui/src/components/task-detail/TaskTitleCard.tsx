import { useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { Maximize2 } from "lucide-react";
import type { Agent } from "@paperclipai/shared";
import { AgentAvatar } from "@/components/AgentAvatar";
import { AgentQueueWaitChip } from "@/components/AgentQueueWait";
import { Badge } from "@/components/ui/badge";
import { taskChatScrollEntry } from "@/components/task-chat/scroll-navigation";
import { useDraftOwner } from "@/hooks/useDraftOwner";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { useLocation, useNavigate } from "@/lib/router";
import { uiStyle } from "@/lib/ui-refresh";
import { cn } from "@/lib/utils";
import { useTaskText, type UseTaskTextOptions } from "./useTaskText";
// Imported with the card, not on the click: the page must also open while offline.
import TaskTextPage, { type TaskTextPageProps } from "./TaskTextPage";

/** The router state of the history entry that shows the page: the address stays the task's own. */
const PAGE_STATE = "taskTextPage";

export interface TaskTitleCardProps extends Omit<UseTaskTextOptions, "owner">,
  Pick<TaskTextPageProps, "mentions" | "externalReferences" | "imageUploadHandler" | "onDropFile"> {
  status: ReactNode;
  actions: ReactNode;
  /** The agent working on the task, or waiting to start. */
  agent: Agent | null;
  queued: boolean;
  queue: Parameters<typeof AgentQueueWaitChip>[0]["queue"];
  /** What the model's provider makes it wait for, in words. */
  modelWait: string | null;
  /** Shown under the text on the page. */
  children?: ReactNode;
}

/** The thin pinned line with the task's title. A click opens title and text over the whole page. */
export function TaskTitleCard(props: TaskTitleCardProps) {
  // Another account in this browser never sees or sends the drafts of this one.
  const owner = useDraftOwner();
  const [scope, setScope] = useState({ owner, generation: 0 });
  const generation = scope.generation + (scope.owner !== undefined && scope.owner !== owner ? 1 : 0);
  if (scope.owner !== owner) setScope({ owner, generation });
  return <OwnedTaskTitleCard key={generation} {...props} owner={owner} />;
}

function OwnedTaskTitleCard({
  status, actions, agent, queued, queue, modelWait, children, mentions, externalReferences, imageUploadHandler, onDropFile, owner,
  ...options
}: TaskTitleCardProps & { owner: string | undefined }) {
  const { issue, canEdit } = options;
  const location = useLocation();
  const navigate = useNavigate();
  const state = (location.state ?? {}) as Record<string, unknown>;
  const open = state[PAGE_STATE] === issue.id;
  const text = useTaskText({ ...options, owner });

  // The button, Escape and the browser's or phone's back all leave the history entry.
  const wasOpen = useRef(open);
  const closing = useRef(false);
  // Before the browser paints: the send has started, so a normal save never flashes "Draft".
  useLayoutEffect(() => {
    if (wasOpen.current === open) return;
    wasOpen.current = open;
    closing.current = false;
    if (!open) text.leavePage();
  }, [open]);

  const openPage = () => {
    navigate(
      { pathname: location.pathname, search: location.search, hash: location.hash },
      // The conversation keeps reading the entry it was on, so it does not move.
      { preventScrollReset: true, state: { ...state, taskDocumentScrollEntry: taskChatScrollEntry(location), [PAGE_STATE]: issue.id } },
    );
  };
  const close = () => {
    if (closing.current) return;
    closing.current = true;
    navigate(-1);
  };

  const opener = useRef<HTMLButtonElement>(null);
  const title = text.value("title").trim() || issue.title;
  return (
    <>
      <div data-testid="task-title-card" className="flex h-10 min-w-0 items-center gap-2 max-md:h-11">
        <div className="flex shrink-0 items-center [&>button]:size-6">{status}</div>
        <h2 className={cn("h-full min-w-0 flex-1 text-base font-semibold leading-5 text-foreground", ANALYTICS_MASK_CLASS)}>
          <button ref={opener} type="button" className="block h-full w-full cursor-pointer truncate rounded-sm text-left hover:bg-accent/50 pointer-coarse:min-h-0!" onClick={openPage}>
            {title}
          </button>
        </h2>
        {/* Not until leaving the page has started its send: see the effect above. */}
        {!open && !wasOpen.current && (text.unsent || text.failed || text.uploading || text.uploadError) ? (
          <button type="button" onClick={openPage} className="min-w-0 max-w-2/5 truncate text-xs" title={text.reason ?? text.uploadError ?? text.status ?? undefined}>
            {text.failed || text.conflicts.length ? (
              <span className="text-destructive">
                {text.unsent ? <><span>Draft</span> · </> : null}
                {text.reason?.includes("over the limit") ? "Too long" : text.reason ?? (text.conflicts.length ? "Out of date" : "Not saved")}
              </span>
            ) : text.uploadError ? (
              <span className="text-destructive">{text.uploadError}</span>
            ) : <Badge variant="outline" className="text-(length:--text-nano)">{text.uploading ? "Uploading…" : "Draft"}</Badge>}
          </button>
        ) : null}
        {queued ? (
          <span className={cn(modelWait ? "min-w-0 max-w-2/5 truncate" : "shrink-0")} data-testid="issue-header-waiting"><AgentQueueWaitChip queue={queue} modelWait={modelWait} /></span>
        ) : agent ? (
          <span className="relative inline-flex shrink-0" role="img" aria-label={`${agent.name} is working`} title={`${agent.name} is working`} data-testid="task-title-working">
            <AgentAvatar agent={agent} size={24} />
            <span className={cn("absolute -right-0.5 -bottom-0.5 size-2 animate-pulse rounded-full ring-2 ring-background motion-reduce:animate-none", uiStyle("bg-blue-500", "bg-interactive"))} />
          </span>
        ) : null}
        <button type="button" className="inline-flex h-full shrink-0 cursor-pointer items-center justify-center rounded-sm px-1 text-muted-foreground hover:text-foreground" aria-label="Open title and text" title="Open title and text" onClick={openPage}>
          <Maximize2 className="size-4" aria-hidden="true" />
        </button>
        {actions}
      </div>
      {open ? (
        <TaskTextPage
          text={text}
          canEdit={canEdit}
          workingAgentName={queued ? null : agent?.name ?? null}
          onClose={close}
          onClosed={() => opener.current?.focus({ preventScroll: true })}
          mentions={mentions}
          externalReferences={externalReferences}
          imageUploadHandler={imageUploadHandler}
          onDropFile={onDropFile}
        >
          {children}
        </TaskTextPage>
      ) : null}
    </>
  );
}
