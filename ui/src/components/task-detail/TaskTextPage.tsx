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
  /** The page is gone; the focus goes back to where it came from. */
  onClosed: () => void;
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
  text, canEdit, workingAgentName, onClose, onClosed, mentions, externalReferences, imageUploadHandler, onDropFile, children,
}: TaskTextPageProps) {
  const contentRef = useRef<HTMLDivElement>(null);
  const [content, setContent] = useState<HTMLDivElement | null>(null);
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
  useLayoutEffect(() => {
    const field = content?.querySelector("[data-task-editor]");
    // Dictation, replacement text and some touch keyboards have no key.
    // Lexical can consume beforeinput without sending an input event.
    field?.addEventListener("beforeinput", touch, true);
    return () => field?.removeEventListener("beforeinput", touch, true);
  }, [content, canEdit]);

  // Put the previews into the edit at the instant of paste/drop. The owner
  // finishes each one even if this editor has since closed or been replaced.
  const files = (items: File[], inline: boolean) => {
    if (!canEdit) return;
    const urls: string[] = [];
    for (const file of items) {
      if (inline && imageUploadHandler && file.type.startsWith("image/")) {
        const url = URL.createObjectURL(file);
        urls.push(url);
        void text.upload(file, imageUploadHandler, url);
      } else if (onDropFile) void text.upload(file, onDropFile);
    }
    if (!urls.length) return;
    touch();
    if (!editorRef.current?.insertPreviews?.(urls)) {
      editorRef.current?.insertMarkdown(urls.map(url => `![](${url})`).join("\n\n"));
    }
  };
  /** Once the focus has settled. With another window or browser tab in front, the caret stays where it was; the
   * editor's own boxes, as for a link's address, belong to the text. */
  const leave = (name: "title" | "description", field: HTMLElement) => setTimeout(() => {
    const now = document.activeElement;
    if (!field.isConnected || field.contains(now) || (name === "description" && now?.closest(".mdxeditor-popup-container"))) return;
    if (text.leave(name) && name === "description") touched.current = false;
  }, 0);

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
        ref={(element) => { contentRef.current = element; setContent(element); }}
        data-testid="task-text-page"
        showCloseButton={false}
        aria-modal="true" // The app's one-key shortcuts rest while it is open.
        aria-describedby={undefined}
        className="top-0 left-0 flex h-dvh w-screen max-w-none translate-x-0 translate-y-0 flex-col gap-0 rounded-none border-0 p-0 pt-(--sz-safe-top) shadow-none sm:max-w-none md:top-0 md:translate-y-0"
        onOpenAutoFocus={(event) => {
          event.preventDefault();
          // No text yet: the cursor is already there. Otherwise no keyboard pops up.
          if (canEdit && !description.trim()) editorRef.current?.focus();
          else contentRef.current?.focus();
        }}
        onCloseAutoFocus={(event) => {
          event.preventDefault();
          onClosed();
        }}
        onEscapeKeyDown={(event) => {
          // While a Japanese or Chinese word is being composed, Escape is the keyboard's.
          if (event.isComposing || event.keyCode === 229 || document.querySelector(OPEN_POPUP)) event.preventDefault();
        }}
        onInteractOutside={(event) => event.preventDefault()}
        onDragOverCapture={event => {
          if (event.dataTransfer.types.includes("Files")) event.preventDefault();
        }}
        onDropCapture={event => {
          const items = Array.from(event.dataTransfer.files);
          if (!items.length) return;
          event.preventDefault();
          event.stopPropagation();
          files(items, event.target instanceof Element && !!event.target.closest("[data-task-editor]"));
        }}
      >
        <DialogTitle className="sr-only">Task title and text</DialogTitle>
        <div className="flex shrink-0 items-center justify-between gap-2 px-3 py-2">
          <Button type="button" variant="ghost" size="icon-sm" className="max-md:size-(--sz-44px)" aria-label="Back to task" title="Back to task (Esc)" onClick={onClose}>
            <ChevronLeft className="md:hidden" aria-hidden="true" />
            <Minimize2 className="hidden md:block" aria-hidden="true" />
          </Button>
          <div className="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
            <span role="status" data-testid="task-text-status" className={cn("truncate", text.failed && "text-destructive")}>{canEdit || text.failed ? text.status : null}</span>
            {text.stalled ? <button type="button" className="shrink-0 text-foreground underline" onClick={text.retry}>Retry saving</button> : null}
          </div>
        </div>
        <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain pb-(--sz-safe-bottom)">
          <div className={cn("mx-auto flex w-full max-w-3xl flex-col gap-4 px-4 pt-2 pb-24", ANALYTICS_MASK_CLASS)}>
            {[text.reason, text.uploadError].map((why, index) => why ? <p key={index} role="alert" className="text-sm text-destructive">{why}</p> : null)}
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
                onFocus={() => text.enter("title")}
                onBlur={(event) => leave("title", event.currentTarget)}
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
                onKeyDownCapture={event => {
                  touch();
                  // Blank Markdown has no visible character to remove, so a
                  // deletion in that editor need not produce a change event.
                  if (!event.nativeEvent.isComposing && (event.key === "Backspace" || event.key === "Delete") &&
                    event.target instanceof HTMLElement && event.target.isContentEditable &&
                    description && !description.trim()) text.change("description", "");
                }}
                onInputCapture={touch}
                onPointerDownCapture={touch}
                data-task-editor=""
                onPasteCapture={event => {
                  touch();
                  const items = Array.from(event.clipboardData.files);
                  if (!items.length || event.clipboardData.types.includes("text/html")) return;
                  event.preventDefault();
                  event.stopPropagation();
                  files(items, true);
                }}
                onCutCapture={touch}
                onDropCapture={touch}
                onFocusCapture={() => text.enter("description")}
                onBlurCapture={(event) => leave("description", event.currentTarget)}
              >
                <LazyMarkdownEditor
                  key={reloads}
                  ref={editorRef}
                  overlayContainer={content}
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
                  imagePreviews={text.previews}
                  fileDropTarget="parent"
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
