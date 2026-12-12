import { useCallback, useId, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode } from "react";
import { ChevronDown, ChevronUp, Pencil } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { markdownToPlainText } from "@/lib/markdown-plain-text";
import { cn } from "@/lib/utils";

export interface TaskBriefEditor {
  editSignal: number;
  onEditingChange: (editing: boolean) => void;
}

type EditField = "subject" | "body";
type MenuPhase = "closed" | "open" | "closing";

function compactControl(row: HTMLElement, target: EventTarget | null) {
  const control = target instanceof Element && target.closest<HTMLElement>("button:not(:disabled), a[href], [role='button'][tabindex]");
  // React events from the portaled menu also bubble through the compact row.
  return control && row.contains(control) ? control : null;
}

const briefControlClass = "text-muted-foreground hover:text-foreground focus-visible:ring-foreground focus-visible:[--ring:var(--foreground)]";
const briefIconControlClass = cn(briefControlClass, "focus-visible:ring-inset max-md:size-(--sz-44px)");
const briefScrollerClass = "overflow-y-auto rounded-sm focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-foreground";
const briefInsetFocusClass = "focus-visible:outline-solid focus-visible:outline-(length:--focus-ring-stroke-width) focus-visible:outline-foreground focus-visible:-outline-offset-(--focus-ring-stroke-width)";
const editMenuItemClass = cn("max-md:min-h-(--sz-44px)", briefInsetFocusClass);
const editControl = {
  type: "button",
  variant: "ghost",
  size: "sm",
  className: cn(briefControlClass, "h-7 gap-1 px-2 text-xs max-md:min-h-(--sz-44px)"),
} as const;

export function TaskPinnedBody({ title, description, phone, expandedClassName, children }: {
  title: string;
  description: string;
  phone: boolean;
  expandedClassName: string;
  children: (subject: TaskBriefEditor, body: TaskBriefEditor, collapseControl: ReactNode) => { subject: ReactNode; body: ReactNode };
}) {
  const contentId = useId();
  const ref = useRef<HTMLDivElement>(null);
  const expandRef = useRef<HTMLButtonElement>(null);
  const collapseRef = useRef<HTMLButtonElement>(null);
  const focusDisclosure = useRef(false);
  const menuEdit = useRef<EditField | null>(null);
  const [expanded, setExpanded] = useState(false);
  const [composerFocused, setComposerFocused] = useState(false);
  const [menuPhase, setMenuPhase] = useState<MenuPhase>("closed");
  const [threadHeight, setThreadHeight] = useState<number | null>(null);
  const [subjectEditSignal, setSubjectEditSignal] = useState(0);
  const [bodyEditSignal, setBodyEditSignal] = useState(0);
  const [subjectEditing, setSubjectEditing] = useState(false);
  const [bodyEditing, setBodyEditing] = useState(false);
  const hasBody = Boolean(description.trim());
  const preview = useMemo(() => markdownToPlainText(description), [description]);
  const editing = subjectEditing || bodyEditing;
  // Composer focus temporarily folds the phone brief without changing the user's disclosure choice.
  const foldedForComposer = expanded && phone && composerFocused && !editing;
  // The menu keeps its compact anchor through autofocus and focus return.
  const showExpanded = expanded && (!phone || editing || (!composerFocused && menuPhase === "closed"));

  useLayoutEffect(() => {
    const viewport = ref.current?.closest<HTMLElement>(".task-chat-scroll-viewport");
    if (!viewport || typeof ResizeObserver === "undefined") return;
    const measure = () => setThreadHeight(viewport.clientHeight > 0 ? viewport.clientHeight : null);
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(viewport);
    return () => observer.disconnect();
  }, []);

  useLayoutEffect(() => {
    const thread = ref.current?.closest<HTMLElement>('[data-testid="task-chat-thread"]');
    if (!phone || !thread) return;
    const sync = (target: EventTarget | null) => {
      const composer = target instanceof Element && target.closest(".paperclip-task-chat-composer");
      setComposerFocused(Boolean(composer && thread.contains(composer)));
    };
    const onFocusIn = (event: FocusEvent) => sync(event.target);
    const onFocusOut = (event: FocusEvent) => sync(event.relatedTarget);
    sync(thread.ownerDocument.activeElement);
    thread.addEventListener("focusin", onFocusIn);
    thread.addEventListener("focusout", onFocusOut);
    return () => {
      thread.removeEventListener("focusin", onFocusIn);
      thread.removeEventListener("focusout", onFocusOut);
    };
  }, [phone]);

  useLayoutEffect(() => {
    if (!focusDisclosure.current) return;
    focusDisclosure.current = false;
    if (showExpanded) collapseRef.current?.focus({ preventScroll: true });
    else expandRef.current?.focus();
  }, [showExpanded]);

  const onSubjectEditingChange = useCallback((editing: boolean) => {
    setSubjectEditing(editing);
    if (editing) setExpanded(true);
  }, []);
  const onBodyEditingChange = useCallback((editing: boolean) => {
    setBodyEditing(editing);
    if (editing) setExpanded(true);
  }, []);

  const edit = (field: EditField) => {
    setExpanded(true);
    if (field === "subject") setSubjectEditSignal((signal) => signal + 1);
    else {
      // InlineEditor's explicit body open doesn't report true, but it reports exit.
      setBodyEditing(true);
      setBodyEditSignal((signal) => signal + 1);
    }
  };
  // Keep the former FoldCurtain's 100/144px reading budget and 28px buffer,
  // but scroll the full Markdown instead of adding another disclosure.
  const bodyPreviewHeight = phone ? "var(--sz-100px)" : "calc(36 * var(--spacing))";
  const readBodyLimit = `calc(${bodyPreviewHeight} + 7 * var(--spacing))`;
  // Reserve the Collapse and edit rows plus the larger header layout's gaps.
  const fixedHeight = phone
    ? "calc(2 * var(--sz-44px) + 4 * var(--spacing))"
    : "calc(var(--sz-36px) + 11 * var(--spacing))";
  const viewportLimit = threadHeight === null
    ? "var(--sz-50vh)"
    : `${Math.min(threadHeight * 0.5, threadHeight - (phone && bodyEditing ? 130 : 240))}px`;
  const viewportBudget = `max(calc(${fixedHeight} + 4 * var(--spacing)), ${viewportLimit})`;
  const phoneReadingLimit = `calc(var(--sz-72px) + var(--sz-44px) + 4 * var(--spacing) + ${readBodyLimit})`;
  const briefLimit = phone && !editing ? `min(${viewportBudget}, ${phoneReadingLimit})` : viewportBudget;
  const availableForBody = `calc(var(--task-brief-height) - ${fixedHeight})`;

  const { subject, body } = children(
    { editSignal: subjectEditSignal, onEditingChange: onSubjectEditingChange },
    { editSignal: bodyEditSignal, onEditingChange: onBodyEditingChange },
    <Button
      ref={collapseRef}
      type="button"
      variant="ghost"
      size="icon-sm"
      className={cn(briefIconControlClass, "sticky top-0 self-start aria-disabled:[&>svg]:opacity-50")}
      aria-label="Collapse"
      aria-expanded={true}
      aria-controls={contentId}
      aria-disabled={editing || undefined}
      onPointerDown={(event) => {
        // A disabled disclosure must not blur and commit the active editor.
        if (editing) event.preventDefault();
      }}
      onClick={() => {
        if (editing) return;
        focusDisclosure.current = true;
        setExpanded(false);
      }}
    >
      <ChevronUp aria-hidden="true" />
    </Button>,
  );

  return (
    <div ref={ref}>
      {!showExpanded ? (
        <div
          className="flex min-w-0 items-center gap-1"
          onPointerDownCapture={(event) => {
            // Keep composer focus until activation, including for Radix's pointerdown trigger.
            // Canceled presses never reach click and need no focus or disclosure cleanup.
            if (foldedForComposer && event.button === 0 && compactControl(event.currentTarget, event.target)) {
              event.preventDefault();
            }
          }}
          onClick={(event) => {
            if (foldedForComposer && !event.defaultPrevented) {
              compactControl(event.currentTarget, event.target)?.focus({ preventScroll: true });
            }
          }}
          onFocus={(event) => {
            // If Radix returns focus to the disappearing trigger, hand it to the expanded disclosure.
            if (menuPhase === "closing" && phone && expanded && !composerFocused && compactControl(event.currentTarget, event.target)) {
              focusDisclosure.current = true;
            }
          }}
        >
          <div className={cn("min-w-0 flex-1", ANALYTICS_MASK_CLASS)}>
            <h2 className="truncate text-base font-semibold leading-5 text-foreground">
              {/* Opt this single-line title out of the global touch button height floor. */}
              <button
                type="button"
                className={cn("block w-full cursor-pointer truncate bg-transparent text-left pointer-coarse:min-h-0!", briefInsetFocusClass)}
                onClick={() => edit("subject")}
              >
                {title}
              </button>
            </h2>
            {preview ? <p className="truncate text-sm leading-4 text-muted-foreground">{preview}</p> : null}
          </div>
          {!hasBody ? (
            <Button
              {...editControl}
              className={cn(editControl.className, "hover:bg-transparent hover:underline dark:hover:bg-transparent")}
              onClick={() => edit("body")}
            >
              Add body
            </Button>
          ) : null}
          <DropdownMenu
            open={menuPhase === "open"}
            onOpenChange={(open) => setMenuPhase(open ? "open" : "closing")}
          >
            <DropdownMenuTrigger
              asChild
              onClick={(event) => {
                // The row deferred this press; all other presses and keys still use Radix.
                if (foldedForComposer && !event.ctrlKey) setMenuPhase("open");
              }}
            >
              <Button type="button" variant="ghost" size="icon-sm" className={briefIconControlClass} aria-label="Edit task brief">
                <Pencil aria-hidden="true" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent
              align="end"
              // Keep only the border in both default and refreshed flyout appearances.
              className="shadow-none [--shadow-flyout:none]"
              // Open the editor after Radix releases menu focus; don't restore the trigger on selection.
              onCloseAutoFocus={(event) => {
                setMenuPhase("closed");
                const field = menuEdit.current;
                if (!field) return;
                event.preventDefault();
                menuEdit.current = null;
                edit(field);
              }}
            >
              <DropdownMenuItem className={editMenuItemClass} onSelect={() => { menuEdit.current = "subject"; }}>Edit subject</DropdownMenuItem>
              <DropdownMenuItem className={editMenuItemClass} onSelect={() => { menuEdit.current = "body"; }}>Edit body</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
          <Button
            ref={expandRef}
            type="button"
            variant="ghost"
            size="icon-sm"
            className={briefIconControlClass}
            aria-label="Show more"
            aria-expanded={false}
            aria-controls={contentId}
            onClick={() => {
              focusDisclosure.current = true;
              setExpanded(true);
            }}
          >
            <ChevronDown aria-hidden="true" />
          </Button>
        </div>
      ) : null}
      {/* Keep the editors mounted for draft restoration, and laid out so a restored subject can measure its height. */}
      <div id={contentId} aria-hidden={!showExpanded || undefined} inert={!showExpanded} className={showExpanded ? undefined : "invisible h-0 overflow-hidden"}>
        <div
          className={cn(expandedClassName, "flex max-h-(--task-brief-height) flex-col")}
          style={{ "--task-brief-height": briefLimit } as CSSProperties}
        >
          <div
            className={cn(briefScrollerClass, "min-h-(--sz-36px) max-md:min-h-(--sz-44px)")}
            role="group"
            aria-label="Task subject"
            tabIndex={0}
          >
            {subject}
          </div>
          <div className="shrink-0 space-y-1">
            <div className="-ms-2 flex flex-wrap items-center gap-x-1 md:-me-2">
              <Button {...editControl} onClick={() => edit("subject")}>
                <Pencil className="size-3.5" aria-hidden="true" />
                Edit subject
              </Button>
              <Button {...editControl} onClick={() => edit("body")}>
                <Pencil className="size-3.5" aria-hidden="true" />
                Edit body
              </Button>
            </div>
            <div
              data-testid="task-pinned-body"
              className={cn(briefScrollerClass, "max-md:[&>button]:min-h-(--sz-44px)")}
              style={{ maxHeight: bodyEditing ? availableForBody : `min(${availableForBody}, ${readBodyLimit})` }}
              role="group"
              aria-label="Task description"
              tabIndex={0}
              onFocusCapture={({ target }) => {
                // The expanded empty-body shortcut enters edit mode inside InlineEditor.
                if (target.isContentEditable) onBodyEditingChange(true);
              }}
            >
              {body}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
