import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Loader2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { cn } from "@/lib/utils";
import type { OpenSmart } from "./open-smart";
import type { View } from "./shell";

let styles: Promise<void> | undefined;
/** The editor's stylesheet, before all others, so that ours goes on top of it. */
function loadStyles(href: string) {
  return styles ??= new Promise<void>((resolve, reject) => {
    const link = Object.assign(document.createElement("link"), { rel: "stylesheet", href });
    link.onload = () => resolve();
    link.onerror = () => { styles = undefined; link.remove(); reject(new Error("The editor’s styles did not load")); };
    document.head.prepend(link);
  });
}
/** The editor is large, so it comes only when somebody opens a document. */
async function loadEditor() {
  const [{ openSmart }, { default: href }] = await Promise.all([import("./open-smart"), import("smarts-editor/css")]);
  await loadStyles(href);
  return openSmart;
}

/**
 * A living document. On the whole screen it covers the app from where it
 * stands: the element stays in its place, so the editor doesn't start again.
 */
export function SmartDocument({ id, view, onView, onClose, onTitle, onEnded }: {
  id: string;
  view: View;
  onView: (view: View) => void;
  onClose: () => void;
  onTitle?: (title: string) => void;
  /** It is over for this person: they lost it, it was deleted, or Smarts were switched off. */
  onEnded?: () => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const opened = useRef<OpenSmart | null>(null);
  const around = useRef({ onView, onClose, onTitle, onEnded });
  const firstView = useRef(view);
  around.current = { onView, onClose, onTitle, onEnded };
  firstView.current = view;
  const [state, setState] = useState<"loading" | "open" | "failed">("loading");
  const [attempt, setAttempt] = useState(0);
  const queries = useQueryClient();

  useEffect(() => {
    let left = false;
    setState("loading");
    // An element of its own: what the editor draws is never React's.
    const root = document.createElement("div");
    host.current!.append(root);
    loadEditor().then(openSmart => {
      if (left) return;
      opened.current = openSmart(root, id, firstView.current, {
        onView: next => around.current.onView(next),
        onClose: () => around.current.onClose(),
        onTitle: title => around.current.onTitle?.(title),
        onEnded: () => around.current.onEnded?.(),
      }, queries);
      setState("open");
    }, () => { if (!left) setState("failed"); });
    return () => {
      left = true;
      opened.current?.close();
      opened.current = null;
      root.remove();
    };
  }, [id, attempt, queries]);

  useLayoutEffect(() => opened.current?.setView(view), [view]);

  return (
    // On the whole screen it covers the app, so the app's own shortcuts rest, as over a dialog.
    <div ref={host} data-smart={id} {...(view === "full" ? { role: "dialog", "aria-modal": true, "aria-label": "Document" } : {})} className={cn("bg-background", view === "full" ? "fixed inset-0 z-50" : "relative h-full min-h-0")}>
      {state === "loading" ? (
        <div className="flex items-center gap-2 p-4 text-sm text-muted-foreground" role="status">
          <Loader2 className="size-4 animate-spin" aria-hidden />
          Opening document…
        </div>
      ) : null}
      {state === "failed" ? (
        <div className="flex flex-col items-start gap-3 p-4 text-sm" role="alert">
          <p>The editor didn’t load. Check your connection and try again.</p>
          <div className="flex gap-2">
            <Button size="sm" onClick={() => setAttempt(n => n + 1)}>Try again</Button>
            <Button size="sm" variant="ghost" onClick={onClose}>Close</Button>
          </div>
        </div>
      ) : null}
    </div>
  );
}
