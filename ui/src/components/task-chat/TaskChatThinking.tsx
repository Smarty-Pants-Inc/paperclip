import { useId, useState, type ReactNode } from "react";
import { MarkdownBody } from "@/components/MarkdownBody";
import { Brain, ChevronRight } from "lucide-react";
import { cn } from "@/lib/utils";
import type { TaskChatThinkingItem } from "./task-chat-model";
import { flattenSelfTalk } from "./transcript-adapter";
import { TaskChatReasoningSummary } from "./TaskChatReasoningSummary";
import { latestReasoningHeadline, reasoningSummarySections } from "./reasoning-summary";
import { useTaskChatShimmer } from "./TaskChatShimmer";
import { useTaskChatSessionRun } from "./TaskChatSessionLog";
import { useTaskChatExpansion } from "./expansion-state";

/** Reasoning that is only provider headlines ("**Reading task documents**") already reads as progress. */
function headlinesOnly(text: string) {
  const sections = reasoningSummarySections(text);
  return sections.length > 0 && sections.every((section) => section.headline && !section.body);
}

/**
 * Reasoning prose is not conversation content: it sits as one line, the model's own
 * headline or "Thinking", and the person opens it to read the authored text.
 */
function InlineReasoningLine({ id, label, active, children }: {
  id: string;
  label: string;
  active: boolean;
  children: ReactNode;
}) {
  const [open, setOpen] = useTaskChatExpansion(`${id}:reasoning`, false);
  const shimmer = useTaskChatShimmer(id);
  const controls = useId();
  return (
    <div className="flex min-w-0 flex-col gap-1" data-testid="task-chat-thinking" data-state={open ? "open" : "collapsed"}>
      <button
        type="button"
        aria-expanded={open}
        aria-controls={open ? controls : undefined}
        onClick={() => setOpen((value) => !value)}
        className="group/thinking flex min-h-8 w-full min-w-0 items-center gap-2 rounded-sm text-left text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <span className="flex h-8 min-w-0 flex-1 items-center gap-2 text-xs">
          <span className="flex size-5 shrink-0 items-center justify-center">
            <Brain className={cn("size-3.5", active && "text-(--status-agent-running)")} aria-hidden data-testid="task-chat-thinking-icon" />
          </span>
          <span className={cn("truncate", active && shimmer && "shimmer-text shimmer-text-muted")} title={label}>{label}</span>
        </span>
        <ChevronRight
          className={cn(
            "tc-hover-disclosure-caret size-3.5 shrink-0 transition-[opacity,transform] duration-(--motion-duration-fast) ease-(--motion-ease-standard) motion-reduce:transition-none",
            "group-hover/thinking:opacity-100 group-focus-visible/thinking:opacity-100",
            open ? "rotate-90 opacity-80" : "opacity-0",
          )}
          aria-hidden
        />
      </button>
      {open ? <div id={controls} className="min-w-0">{children}</div> : null}
    </div>
  );
}

/** Provider-authored reasoning summaries and deltas; never reconstructed hidden reasoning. */
export function TaskChatThinking({
  item,
  defaultOpen,
  inline = false,
  rowClassName,
  active = Boolean(item.streaming),
}: {
  item: TaskChatThinkingItem;
  /** Activity timelines keep reasoning as one compact row until requested. */
  defaultOpen?: boolean;
  /** Plain provider-authored prose at the answer's left edge. */
  inline?: boolean;
  /** Optional alignment override for a containing activity rail. */
  rowClassName?: string;
  /** Whether this reasoning block is the runner's current activity. */
  active?: boolean;
}) {
  const [open, setOpen] = useState(defaultOpen ?? false);
  const shimmer = useTaskChatShimmer(item.id);
  const dockRunId = useTaskChatSessionRun();
  const body = item.lines.join("\n").trim();
  const preview = latestReasoningHeadline(body) ?? flattenSelfTalk(body);
  const baseLabel = item.channel === "detail" ? "Reasoning detail" : "Reasoning";
  const label = active
    ? body ? `${baseLabel}…` : "Thinking…"
    : item.summaryLabel ?? (body ? baseLabel : "Thought");

  // The live Thinking label belongs only to the dock.
  if (dockRunId && active && !body) return null;
  if ((inline || (dockRunId && active)) && body) {
    const prose = <div className="task-chat-reasoning-inline min-w-0 px-1 text-sm italic text-muted-foreground"
      data-testid="task-chat-thinking-inline" data-conversation-text="reasoning">
      <MarkdownBody className="task-chat-reasoning-markdown" softBreaks linkIssueReferences>{body}</MarkdownBody>
    </div>;
    if (headlinesOnly(body)) return prose;
    const headline = latestReasoningHeadline(body);
    // The dock already names current reasoning "Thinking"; the block's own line appears once it settles.
    if (dockRunId && active && !headline) return null;
    return <InlineReasoningLine id={item.id} label={headline ?? "Thinking"} active={active}>
      {prose}
    </InlineReasoningLine>;
  }

  if (body && !active) {
    return (
      <div
        className={cn(
          "flex min-w-0 items-start gap-1.5 px-1 py-0.5 text-xs font-normal text-muted-foreground",
          rowClassName,
        )}
        data-testid="task-chat-thinking"
        data-state="settled"
      >
        <span className="flex w-5 shrink-0 items-center justify-center">
          <Brain
            className="mt-0.5 h-3.5 w-3.5 shrink-0 text-muted-foreground/50"
            aria-hidden
            data-testid="task-chat-thinking-icon"
          />
        </span>
        <div className="min-w-0 flex-1" data-testid="task-chat-thinking-text">
          <TaskChatReasoningSummary text={body} />
        </div>
      </div>
    );
  }

  if (!body) {
    return (
      <div className={cn("-mx-1.5 flex min-w-0 items-center gap-2 px-1.5 py-0.5 text-xs font-normal text-muted-foreground", rowClassName)} data-testid="task-chat-thinking">
        <span className="flex w-5 shrink-0 items-center justify-center">
          <Brain className={cn("h-3.5 w-3.5 shrink-0", active && "text-(--status-agent-running)")} aria-hidden data-testid="task-chat-thinking-icon" />
        </span>
        <span className={cn(active && shimmer && "shimmer-text shimmer-text-muted")}>{label}</span>
      </div>
    );
  }

  return (
    <div className="flex min-w-0 max-w-full flex-col overflow-hidden text-xs font-normal" data-testid="task-chat-thinking">
      <button
        type="button"
        aria-expanded={open}
        aria-label={`${open ? "Collapse" : "Expand"} ${baseLabel.toLowerCase()}: ${preview}`}
        onClick={() => setOpen((value) => !value)}
        className={cn("group/thinking -mx-1.5 flex w-full min-w-0 max-w-full items-center gap-2 overflow-hidden rounded-sm px-1.5 py-0.5 text-left font-normal text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring", rowClassName)}
      >
        <span className="flex w-5 shrink-0 items-center justify-center">
          <Brain className={cn("h-3.5 w-3.5 shrink-0", active && "text-(--status-agent-running)")} aria-hidden data-testid="task-chat-thinking-icon" />
        </span>
        {active ? (
          <span className={cn("shrink-0", shimmer && "shimmer-text shimmer-text-muted")}>{label}</span>
        ) : null}
        {!open ? (
          <span
            className="task-chat-collapsed-line-fade min-w-0 flex-1"
            data-testid="task-chat-thinking-preview"
          >
            {preview}
          </span>
        ) : null}
        <ChevronRight className={cn("tc-hover-disclosure-caret h-3 w-3 shrink-0 transition-[opacity,transform] group-hover/thinking:opacity-80 group-focus-visible/thinking:opacity-80", open ? "rotate-90 opacity-80" : "opacity-0")} aria-hidden />
      </button>
      {open ? (
        <div className="task-chat-expanded-line-wrap ml-2.5 mt-1 min-w-0 max-w-full overflow-hidden border-l-2 border-border pl-2.5 text-xs font-normal text-muted-foreground">
          <TaskChatReasoningSummary text={body} streaming={active} />
        </div>
      ) : null}
    </div>
  );
}
