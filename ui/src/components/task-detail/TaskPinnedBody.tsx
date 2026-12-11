import { useCallback, useId, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react";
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

const compactControlClass = "text-muted-foreground hover:text-foreground max-md:size-(--sz-44px)";
const editControl = {
  type: "button",
  variant: "ghost",
  size: "sm",
  className: "h-7 gap-1 px-2 text-xs text-muted-foreground hover:text-foreground max-md:min-h-(--sz-44px)",
} as const;

export function TaskPinnedBody({ title, description, phone, className, expandedClassName, children }: {
  title: string;
  description: string;
  phone: boolean;
  className?: string;
  expandedClassName: string;
  children: (subject: TaskBriefEditor, body: TaskBriefEditor) => { header: ReactNode; body: ReactNode };
}) {
  const contentId = useId();
  const ref = useRef<HTMLDivElement>(null);
  const expandRef = useRef<HTMLButtonElement>(null);
  const collapseRef = useRef<HTMLButtonElement>(null);
  const focusDisclosure = useRef(false);
  const menuEdit = useRef<EditField | null>(null);
  const [expanded, setExpanded] = useState(false);
  const [threadHeight, setThreadHeight] = useState<number | null>(null);
  const [subjectEditSignal, setSubjectEditSignal] = useState(0);
  const [bodyEditSignal, setBodyEditSignal] = useState(0);
  const [subjectEditing, setSubjectEditing] = useState(false);
  const [bodyEditing, setBodyEditing] = useState(false);
  const hasBody = Boolean(description.trim());
  const preview = useMemo(() => markdownToPlainText(description), [description]);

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
    if (!focusDisclosure.current) return;
    focusDisclosure.current = false;
    if (expanded) collapseRef.current?.focus({ preventScroll: true });
    else expandRef.current?.focus();
  }, [expanded]);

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
  const editing = subjectEditing || bodyEditing;
  const { header, body } = children(
    { editSignal: subjectEditSignal, onEditingChange: onSubjectEditingChange },
    { editSignal: bodyEditSignal, onEditingChange: onBodyEditingChange },
  );

  return (
    <div ref={ref} data-testid="issue-detail-header" className={className}>
      {!expanded ? (
        <div className="flex min-w-0 items-center gap-1">
          <div className={cn("min-w-0 flex-1", ANALYTICS_MASK_CLASS)}>
            <h2 className="truncate text-base font-semibold leading-5 text-foreground">{title}</h2>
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
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button type="button" variant="ghost" size="icon-sm" className={compactControlClass} aria-label="Edit task brief">
                <Pencil aria-hidden="true" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent
              align="end"
              // Open the editor after Radix releases menu focus; don't restore the trigger on selection.
              onCloseAutoFocus={(event) => {
                const field = menuEdit.current;
                if (!field) return;
                event.preventDefault();
                menuEdit.current = null;
                edit(field);
              }}
            >
              <DropdownMenuItem className="max-md:min-h-(--sz-44px)" onSelect={() => { menuEdit.current = "subject"; }}>Edit subject</DropdownMenuItem>
              <DropdownMenuItem className="max-md:min-h-(--sz-44px)" onSelect={() => { menuEdit.current = "body"; }}>Edit body</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
          <Button
            ref={expandRef}
            type="button"
            variant="ghost"
            size="icon-sm"
            className={compactControlClass}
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
      <div id={contentId} aria-hidden={!expanded || undefined} inert={!expanded} className={expanded ? undefined : "invisible h-0 overflow-hidden"}>
        <div className={expandedClassName}>
          {header}
          <div className="space-y-1">
            <div className="-mx-2 flex flex-wrap items-center gap-x-1">
              <Button {...editControl} onClick={() => edit("subject")}>
                <Pencil className="size-3.5" aria-hidden="true" />
                Edit subject
              </Button>
              <Button {...editControl} onClick={() => edit("body")}>
                <Pencil className="size-3.5" aria-hidden="true" />
                Edit body
              </Button>
              <Button
                {...editControl}
                ref={collapseRef}
                className={cn(editControl.className, "aria-disabled:opacity-50")}
                aria-expanded={true}
                aria-controls={contentId}
                aria-disabled={editing || undefined}
                onClick={() => {
                  if (editing) return;
                  focusDisclosure.current = true;
                  setExpanded(false);
                }}
              >
                <ChevronUp className="size-3.5" aria-hidden="true" />
                Collapse
              </Button>
            </div>
            <div
              data-testid="task-pinned-body"
              // The empty thread has no chat viewport to measure.
              className="-mx-1 max-h-(--sz-50vh) overflow-y-auto rounded-sm focus-visible:ring-2 focus-visible:ring-ring max-md:[&>button]:min-h-(--sz-44px)"
              style={{
                maxHeight: threadHeight === null
                  ? undefined
                  : Math.max(96, Math.min(threadHeight * 0.5, threadHeight - (phone && bodyEditing ? 130 : 240))),
              }}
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
