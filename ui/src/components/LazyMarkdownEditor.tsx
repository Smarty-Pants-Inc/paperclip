import { forwardRef } from "react";
import { MarkdownEditor, type MarkdownEditorProps, type MarkdownEditorRef } from "./MarkdownEditor";

export type { MarkdownEditorProps, MarkdownEditorRef, MentionOption } from "./MarkdownEditor";

export interface LazyMarkdownEditorProps extends MarkdownEditorProps {
  /** Retained for callers that used to choose when the editor loaded. */
  deferLoad?: "immediate" | "idle-or-focus";
}

// A focused textarea cannot hand off keystrokes during the gap between its
// removal and the rich editor gaining focus. Keep one input from first paint.
export const LazyMarkdownEditor = forwardRef<MarkdownEditorRef, LazyMarkdownEditorProps>(
  function LazyMarkdownEditor({ deferLoad: _deferLoad, ...props }, ref) {
    return <MarkdownEditor {...props} ref={ref} />;
  },
);

// Compatibility exports for existing preload callers and tests.
export const AGENT_CHAT_POST_PAINT_IDLE_DELAY_MS = 500;

export function loadMarkdownEditor(): Promise<typeof MarkdownEditor> {
  return Promise.resolve(MarkdownEditor);
}

export function __resetLazyMarkdownEditorForTest() {
  // There is no longer a lazy module cache to reset.
}
