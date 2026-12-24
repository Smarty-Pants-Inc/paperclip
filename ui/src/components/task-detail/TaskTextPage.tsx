import { useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { ChevronLeft, Minimize2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogTitle } from "@/components/ui/dialog";
import { LazyMarkdownEditor, type MarkdownEditorRef, type MentionOption } from "@/components/LazyMarkdownEditor";
import { MarkdownBody, type MarkdownExternalReferenceMap } from "@/components/MarkdownBody";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { uiStyle } from "@/lib/ui-refresh";
import { cn } from "@/lib/utils";
import type { TaskText } from "./useTaskText";

export interface TaskTextPageProps {
  text: TaskText;
  canEdit: boolean;
  /** The agent working on the task right now. */
  workingAgentName: string | null;
  onClose: () => void;
  mentions?: MentionOption[];
  externalReferences?: MarkdownExternalReferenceMap;
  imageUploadHandler?: (file: File) => Promise<string>;
  onDropFile?: (file: File) => Promise<void>;
  /** Shown under the text. */
  children?: ReactNode;
}

/** An open list, menu or link box: Escape closes it first, and only then the page. */
const OPEN_POPUP = '[data-testid="mention-autocomplete-menu"], [data-radix-popper-content-wrapper]:not(:has([role="tooltip"]))';

/** A task's title and text over the whole page. */
export default function TaskTextPage({
  text, canEdit, workingAgentName, onClose, mentions, externalReferences, imageUploadHandler, onDropFile, children,
}: TaskTextPageProps) {
  const contentRef = useRef<HTMLDivElement>(null);
  // State, not a ref: the dialog mounts its content after this component's first effects.
  const [titleField, setTitleField] = useState<HTMLTextAreaElement | null>(null);
  const editorRef = useRef<MarkdownEditorRef>(null);
  const title = text.value("title");
  const description = text.value("description");

  // The editor can rewrite Markdown when it loads it. Only what follows the
  // person's own keys, clicks, pastes or drops is a change.
  const touched = useRef(false);
  const serverDescription = useRef(text.server.description);
  if (serverDescription.current !== text.server.description) {
    serverDescription.current = text.server.description;
    touched.current = false;
  }
  const touch = () => { touched.current = true; };

  const [showRemote, setShowRemote] = useState(true);
  const [reloads, setReloads] = useState(0);

  useLayoutEffect(() => {
    if (!titleField) return;
    const fit = () => {
      titleField.style.height = "auto";
      titleField.style.height = `${titleField.scrollHeight}px`;
    };
    fit();
    // A turned phone or a resized window wraps the title differently.
    const observer = new ResizeObserver(() => {
      if (titleField.scrollHeight !== titleField.clientHeight) fit();
    });
    observer.observe(titleField);
    return () => observer.disconnect();
  }, [titleField, title]);

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent
        ref={contentRef}
        data-testid="task-text-page"
        showCloseButton={false}
        aria-describedby={undefined}
        className="top-0 left-0 flex h-dvh w-screen max-w-none translate-x-0 translate-y-0 flex-col gap-0 rounded-none border-0 p-0 pt-(--sz-safe-top) shadow-none sm:max-w-none md:top-0 md:translate-y-0"
        onOpenAutoFocus={(event) => {
          event.preventDefault();
          // No text yet: the cursor is already there. Otherwise no keyboard pops up.
          if (canEdit && !description.trim()) editorRef.current?.focus();
          else contentRef.current?.focus();
        }}
        onEscapeKeyDown={(event) => {
          // While a Japanese or Chinese word is being composed, Escape is the keyboard's.
          if (event.isComposing || event.keyCode === 229 || document.querySelector(OPEN_POPUP)) event.preventDefault();
        }}
        onInteractOutside={(event) => event.preventDefault()}
      >
        <DialogTitle className="sr-only">Task title and text</DialogTitle>
        <div className="flex shrink-0 items-center justify-between gap-2 px-3 py-2">
          <Button type="button" variant="ghost" size="icon-sm" className="max-md:size-(--sz-44px)" aria-label="Back to task" title="Back to task (Esc)" onClick={onClose}>
            <ChevronLeft className="md:hidden" aria-hidden="true" />
            <Minimize2 className="hidden md:block" aria-hidden="true" />
          </Button>
          <div className="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
            <span role="status" data-testid="task-text-status" className={cn("truncate", text.failed && "text-destructive")}>{canEdit ? text.status : null}</span>
            {text.stalled ? <button type="button" className="shrink-0 text-foreground underline" onClick={text.retry}>Retry saving</button> : null}
          </div>
        </div>
        <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain pb-(--sz-safe-bottom)">
          <div className={cn("mx-auto flex w-full max-w-3xl flex-col gap-4 px-4 pt-2 pb-24", ANALYTICS_MASK_CLASS)}>
            {text.conflicts.length ? (
              <div data-testid="task-text-conflict" className={`rounded-md border ${uiStyle("border-amber-500/30 bg-amber-500/5", "border-warning/30 bg-warning-surface")} px-3 py-3`}>
                <div className="space-y-1">
                  <p className={uiStyle("text-sm font-medium text-amber-800 dark:text-amber-200", "text-sm font-medium text-warning")}>Out of date</p>
                  <p className="text-xs text-muted-foreground">
                    This task changed while you were editing. Your local draft is preserved and autosave is paused.
                  </p>
                </div>
                <div className="mt-2 flex flex-wrap items-center gap-2">
                  <Button type="button" variant="outline" size="sm" onClick={() => setShowRemote((shown) => !shown)}>
                    {showRemote ? "Hide remote" : "Review remote"}
                  </Button>
                  <Button type="button" variant="outline" size="sm" onClick={() => setShowRemote(false)}>Keep my draft</Button>
                  <Button type="button" variant="outline" size="sm" onClick={() => {
                    text.reload();
                    touched.current = false;
                    setReloads((count) => count + 1);
                  }}>Reload remote</Button>
                  <Button type="button" size="sm" onClick={text.overwrite}>Overwrite remote</Button>
                </div>
                {showRemote ? (
                  <div data-testid="task-text-remote" className="mt-3 max-h-(--sz-50vh) overflow-y-auto rounded-md border border-border/70 bg-background/60 p-3">
                    {text.conflicts.includes("title") ? <p className="mb-2 text-sm font-medium wrap-anywhere">{text.server.title}</p> : null}
                    {text.conflicts.includes("description")
                      ? <MarkdownBody className="text-sm leading-7" externalReferences={externalReferences} replayContent="work">{text.server.description || "*No text*"}</MarkdownBody>
                      : null}
                  </div>
                ) : null}
              </div>
            ) : null}
            {canEdit ? (
              <textarea
                ref={setTitleField}
                value={title}
                rows={1}
                aria-label="Task title"
                aria-invalid={text.conflicts.includes("title") || text.failed || undefined}
                placeholder="Title"
                className="w-full resize-none overflow-hidden rounded-sm bg-transparent text-2xl font-semibold leading-tight text-foreground outline-none wrap-anywhere"
                onChange={(event) => text.change("title", event.target.value.replace(/[\r\n]+/g, " "))}
                onKeyDown={(event) => {
                  if (event.key !== "Enter" || event.nativeEvent.isComposing) return;
                  event.preventDefault();
                  editorRef.current?.focus();
                }}
              />
            ) : (
              <h2 className="text-2xl font-semibold leading-tight text-foreground wrap-anywhere">{title}</h2>
            )}
            {!canEdit ? (
              <p className="text-sm text-muted-foreground">You can only read this task.</p>
            ) : workingAgentName ? (
              <p className="text-sm text-muted-foreground">{workingAgentName} is working on this. If your change matters now, send a message too.</p>
            ) : null}
            {canEdit ? (
              <div
                onKeyDownCapture={touch}
                onInputCapture={touch}
                onPointerDownCapture={touch}
                onPasteCapture={touch}
                onCutCapture={touch}
                onDropCapture={touch}
              >
                <LazyMarkdownEditor
                  key={reloads}
                  ref={editorRef}
                  ariaLabel="Task text"
                  value={description}
                  onChange={(value) => {
                    if (touched.current) text.change("description", value);
                    else text.normalized("description", value);
                  }}
                  onNormalize={(value) => text.normalized("description", value)}
                  placeholder="Add a description..."
                  bordered={false}
                  className="bg-transparent"
                  contentClassName="paperclip-edit-in-place-content min-h-(--sz-208px) text-sm leading-7 text-foreground"
                  mentions={mentions}
                  imageUploadHandler={imageUploadHandler}
                  onDropFile={onDropFile}
                />
              </div>
            ) : description.trim() ? (
              <MarkdownBody className="text-sm leading-7 text-foreground" externalReferences={externalReferences} replayContent="work">{description}</MarkdownBody>
            ) : null}
            {children}
          </div>
        </div>
      </DialogContent>
    </Dialog>
  );
}
