import { Skeleton } from "@/components/ui/skeleton";
import { cn } from "@/lib/utils";
import { TaskChatComposerDock } from "./TaskChatComposerDock";
import { taskChatComposerSurfaceClasses } from "./composer-surface";

export function TaskChatLoadingShell({ mobile, streamlined, status }: {
  mobile: boolean;
  streamlined: boolean;
  status?: string;
}) {
  return <div
    data-testid="task-chat-loading-frame"
    role="status"
    aria-label="Loading conversation"
    className="task-chat-loading-shell relative flex h-full min-h-0 w-full flex-1 flex-col overflow-hidden bg-background"
  >
    <div aria-hidden="true" className={cn(
      "mx-auto flex min-h-0 w-full max-w-(--tc-shell-max-w) flex-1 flex-col gap-6 overflow-hidden px-4 pt-3",
      streamlined && "md:px-0",
    )}>
      <div className="flex shrink-0 flex-col gap-1">
        <div className="flex h-6 items-center gap-1">
          <Skeleton className="size-4 rounded-full" />
          <Skeleton className="h-4 w-12" />
          <Skeleton className="h-4 w-24" />
        </div>
        <div className={cn("flex flex-col justify-center", mobile && "min-h-(--sz-44px)")}>
          <div data-slot="task-loading-title" className="text-base font-semibold leading-5">
            <Skeleton className="h-5 w-4/5" />
          </div>
          <Skeleton className="h-4 w-3/5" />
        </div>
      </div>
      <Skeleton className="h-16 w-3/4 shrink-0" />
      <Skeleton className="h-24 w-4/5 shrink-0 self-end" />
      <Skeleton className="h-16 w-3/4 shrink-0" />
    </div>
    {status && <div className="mx-auto w-full max-w-(--tc-shell-max-w) shrink-0 px-4 py-2 text-sm text-muted-foreground">{status}</div>}
    <TaskChatComposerDock mobile={mobile} streamlined={streamlined} placeholder>
      {mobile ? <div aria-hidden="true" data-composer-layout="phone-row" className={taskChatComposerSurfaceClasses(mobile, streamlined, true)}>
        <div className="task-chat-composer-row min-h-(--sz-44px)">
          <Skeleton className="h-11 w-11 shrink-0 rounded-md" />
          <Skeleton className="my-auto h-4 min-w-0 flex-1" />
          <Skeleton className="h-11 w-11 shrink-0 rounded-md" />
        </div>
      </div> : <div aria-hidden="true" className={taskChatComposerSurfaceClasses(mobile, streamlined)}>
        <div className="flex min-h-(--sz-48px) items-start px-1 py-1">
          <Skeleton className="h-4 w-1/2" />
        </div>
        <div className="mt-2 flex h-8 items-center gap-2">
          <Skeleton className="h-8 w-8 rounded-md" />
          <Skeleton className="h-4 w-24" />
          <Skeleton className="ml-auto h-8 w-8 rounded-md" />
        </div>
      </div>}
    </TaskChatComposerDock>
  </div>;
}
