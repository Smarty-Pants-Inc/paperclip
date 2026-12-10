import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { ChevronDown, ChevronUp, Pencil } from "lucide-react";
import { Button } from "@/components/ui/button";


const hiddenKey = (taskId: string) => `paperclip:task-body-hidden:${taskId}`;

function readHidden(taskId: string) {
  try {
    return localStorage.getItem(hiddenKey(taskId)) === "1";
  } catch {
    return false;
  }
}

export function TaskPinnedBody({ taskId, phone, onEditSubject, children }: {
  taskId: string;
  phone: boolean;
  onEditSubject: () => void;
  /** Renders the description's editor; the number changes when "Edit body" is pressed. */
  children: (editSignal: number) => ReactNode;
}) {
  const ref = useRef<HTMLDivElement>(null);
  const [hidden, setHidden] = useState(() => readHidden(taskId));
  const [threadHeight, setThreadHeight] = useState<number | null>(null);
  const [writingMessage, setWritingMessage] = useState(false);
  const [focus, setFocus] = useState<"read" | "edit" | null>(null);
  const [editSignal, setEditSignal] = useState(0);

  useLayoutEffect(() => {
    const viewport = ref.current?.closest<HTMLElement>(".task-chat-scroll-viewport");
    if (!viewport || typeof ResizeObserver === "undefined") return;
    const measure = () => setThreadHeight(viewport.clientHeight > 0 ? viewport.clientHeight : null);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(viewport);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (!phone) {
      setWritingMessage(false);
      return;
    }
    const read = () => setWritingMessage(Boolean(document.activeElement?.closest(".paperclip-task-chat-composer")));
    read();
    document.addEventListener("focusin", read);
    document.addEventListener("focusout", read);
    return () => {
      document.removeEventListener("focusin", read);
      document.removeEventListener("focusout", read);
    };
  }, [phone]);

  // An edit in progress is never put away from under its author.
  const shown = focus !== null || (!hidden && !writingMessage);
  const compact = phone && (writingMessage || focus === "edit");
  const show = (next: boolean) => {
    setHidden(!next);
    try {
      if (next) localStorage.removeItem(hiddenKey(taskId));
      else localStorage.setItem(hiddenKey(taskId), "1");
    } catch {
      // Without storage the choice lasts for this visit.
    }
  };
  const control = { type: "button", variant: "ghost", size: "sm", className: "h-7 gap-1 px-2 text-xs text-muted-foreground hover:text-foreground max-md:min-h-11" } as const;

  return (
    <div ref={ref} data-testid="task-pinned-body" data-compact={compact ? "" : undefined} className="space-y-1">
      <div hidden={compact} className="-mx-2 flex flex-wrap items-center gap-x-1">
        <Button {...control} onClick={onEditSubject}>
          <Pencil className="h-3.5 w-3.5" aria-hidden />
          Edit subject
        </Button>
        <Button {...control} onClick={() => { show(true); setEditSignal((n) => n + 1); }}>
          <Pencil className="h-3.5 w-3.5" aria-hidden />
          Edit body
        </Button>
        <Button {...control} aria-expanded={shown} onClick={() => show(!shown)}>
          {shown ? <ChevronUp className="h-3.5 w-3.5" aria-hidden /> : <ChevronDown className="h-3.5 w-3.5" aria-hidden />}
          {shown ? "Hide body" : "Show body"}
        </Button>
      </div>
      <div
        hidden={!shown}
        // Reserve room for the title and controls even when the body is expanded.
        className="-mx-1 overflow-y-auto"
        style={{
          maxHeight: threadHeight === null
            ? undefined
            : Math.max(96, Math.min(threadHeight * 0.5, threadHeight - (compact ? 130 : 240))),
        }}
        onFocus={({ target }) => setFocus(target.isContentEditable || target.matches("textarea, input") ? "edit" : "read")}
        onBlur={(event) => {
          if (event.currentTarget.contains(event.relatedTarget as Node | null)) return;
          setFocus(null);
        }}
      >
        {children(editSignal)}
      </div>
    </div>
  );
}
