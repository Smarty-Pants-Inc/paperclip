import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { ChevronDown, ChevronUp, Pencil } from "lucide-react";
import { Button } from "@/components/ui/button";

/** What the title, the task's badges and this block's own buttons take above the description. */
const HEADER_REST_PX = 240;
/** The same on a phone while something is being written: a one-line title and no buttons. */
const COMPACT_REST_PX = 130;
const MIN_BODY_HEIGHT_PX = 96;

const hiddenKey = (taskId: string) => `paperclip:task-body-hidden:${taskId}`;

function readHidden(taskId: string) {
  try {
    return localStorage.getItem(hiddenKey(taskId)) === "1";
  } catch {
    return false;
  }
}

/**
 * The description under the title that the chat-style task page keeps at the
 * top of its thread, with visible buttons to edit the title and the
 * description and to put the description away. The choice is remembered in
 * this browser for the task. On a phone the description and these buttons
 * give way while the message box has focus, so the keyboard leaves room for
 * the newest message; they come back when the message box is left. The
 * buttons also step aside there while the description itself is being edited.
 */
export function TaskPinnedBody({
  taskId,
  phone,
  onEditSubject,
  children,
}: {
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
  const [focusWithin, setFocusWithin] = useState(false);
  const [editing, setEditing] = useState(false);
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
  const shown = focusWithin || (!hidden && !writingMessage);
  // A phone's keyboard leaves little room: while it is up, the block is the title and what is being written.
  const compact = phone && (writingMessage || editing);
  const show = (next: boolean) => {
    setHidden(!next);
    try {
      if (next) localStorage.removeItem(hiddenKey(taskId));
      else localStorage.setItem(hiddenKey(taskId), "1");
    } catch {
      // Without storage the choice lasts for this visit.
    }
  };
  const control = "h-7 gap-1 px-2 text-xs text-muted-foreground hover:text-foreground max-md:min-h-11";

  return (
    <div ref={ref} data-testid="task-pinned-body" data-compact={compact ? "" : undefined} className="space-y-1">
      <div hidden={compact} className="-mx-2 flex flex-wrap items-center gap-x-1">
        <Button type="button" variant="ghost" size="sm" className={control} onClick={onEditSubject}>
          <Pencil className="h-3.5 w-3.5" aria-hidden />
          Edit subject
        </Button>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className={control}
          onClick={() => {
            show(true);
            setEditSignal((n) => n + 1);
          }}
        >
          <Pencil className="h-3.5 w-3.5" aria-hidden />
          Edit body
        </Button>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className={control}
          aria-expanded={shown}
          onClick={() => show(!shown)}
        >
          {shown ? <ChevronUp className="h-3.5 w-3.5" aria-hidden /> : <ChevronDown className="h-3.5 w-3.5" aria-hidden />}
          {shown ? "Hide body" : "Show body"}
        </Button>
      </div>
      <div
        hidden={!shown}
        // A long description scrolls in its own box, so the title, the newest
        // message and the message box stay in view.
        className="-mx-1 overflow-y-auto"
        style={{
          maxHeight: threadHeight === null
            ? undefined
            : Math.max(MIN_BODY_HEIGHT_PX, Math.min(threadHeight * 0.5, threadHeight - (compact ? COMPACT_REST_PX : HEADER_REST_PX))),
        }}
        onFocus={(event) => {
          setFocusWithin(true);
          setEditing(event.target.isContentEditable || event.target.matches("textarea, input"));
        }}
        onBlur={(event) => {
          if (event.currentTarget.contains(event.relatedTarget as Node | null)) return;
          setFocusWithin(false);
          setEditing(false);
        }}
      >
        {children(editSignal)}
      </div>
    </div>
  );
}
