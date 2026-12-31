import { useLayoutEffect, useRef, useState } from "react";
import { useDraftOwner } from "@/hooks/useDraftOwner";
import { ANALYTICS_WORK_CONTENT_CLASS } from "@/lib/analytics/privacy";
import { cn } from "@/lib/utils";
import { useTaskText, type UseTaskTextOptions } from "./useTaskText";

/** The temporary heading has no storage or save path of its own. */
export function TaskLoadingTitle(props: UseTaskTextOptions & { onEditingChange: (editing: boolean) => void }) {
  const owner = useDraftOwner();
  return <LoadingEditor key={owner} {...props} owner={owner} />;
}

function LoadingEditor({ onEditingChange, ...options }: UseTaskTextOptions & { onEditingChange: (editing: boolean) => void }) {
  const text = useTaskText(options);
  const [editing, setEditing] = useState(false);
  const [finishing, setFinishing] = useState(false);
  const field = useRef<HTMLTextAreaElement>(null);
  const value = text.value("title");
  const style = "px-1 -mx-1 text-xl font-semibold leading-normal";
  const close = () => {
    text.leave("title");
    setEditing(false);
    setFinishing(false);
    onEditingChange(false);
  };
  const submit = () => {
    text.leavePage();
    setFinishing(true);
  };
  useLayoutEffect(() => {
    if (finishing && (!text.busy || text.conflicts.length)) close();
  }, [finishing, text.busy, text.conflicts.length]);
  useLayoutEffect(() => {
    if (!editing) return;
    const box = field.current!;
    box.focus();
    box.select();
    // Blur can mean switching windows. Only a click on this page is Back.
    const outside = (event: PointerEvent) => { if (event.target !== box) submit(); };
    document.addEventListener("pointerdown", outside, true);
    return () => document.removeEventListener("pointerdown", outside, true);
  }, [editing, text.leavePage]);
  useLayoutEffect(() => {
    const box = field.current;
    if (!box) return;
    box.style.height = "auto";
    box.style.height = `${box.scrollHeight}px`;
  }, [editing, value]);
  if (!editing) return (
    <h2 className={cn("cursor-pointer rounded hover:bg-accent/50 transition-colors overflow-hidden", style, ANALYTICS_WORK_CONTENT_CLASS)}
      onClick={() => { if (options.canEdit) { setEditing(true); onEditingChange(true); } }}>
      {value}
    </h2>
  );
  return (
    <textarea ref={field} rows={1} value={value} aria-label="Click to edit..."
      aria-invalid={text.failed || undefined} aria-description={text.failed ? text.status ?? undefined : undefined}
      className={cn("w-full bg-transparent rounded outline-none resize-none overflow-hidden", style)}
      onFocus={() => text.enter("title")}
      onChange={event => text.change("title", event.target.value)}
      onKeyDown={event => {
        if (event.nativeEvent.isComposing) return;
        if (event.key === "Enter") { event.preventDefault(); submit(); }
        if (event.key === "Escape") { event.preventDefault(); text.cancelTitle(); close(); }
      }} />
  );
}
