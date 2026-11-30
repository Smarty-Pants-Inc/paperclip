// @vitest-environment jsdom

import { type ComponentProps, type ReactElement } from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { api } from "@/api/client";
import { TaskChatComposer } from "@/components/task-chat/TaskChatComposer";
import type { IssueChatComposerHandle } from "@/components/IssueChatThread";
import type { MarkdownEditor, MarkdownEditorRef } from "@/components/MarkdownEditor";
import { ThemeProvider } from "@/context/ThemeContext";
import { saveDraft } from "@/lib/composer-draft";
import { useWakeIntent } from "./useWakeIntent";

// Keep the real composer and hook; replace only the rich editor's DOM boundary.
vi.mock("@/components/MarkdownEditor", async () => {
  const { forwardRef, useImperativeHandle, useRef } = await import("react");
  return {
    MarkdownEditor: forwardRef<MarkdownEditorRef, ComponentProps<typeof MarkdownEditor>>(
      function Editor({ value, onChange, readOnly }, ref) {
        const node = useRef<HTMLDivElement>(null);
        useImperativeHandle(ref, () => ({
          focus: () => node.current?.focus(),
          clear: () => onChange(""),
          insertMarkdown: (text) => onChange(value + text),
        }));
        return <div ref={node} contentEditable={!readOnly} suppressContentEditableWarning
          onInput={(event) => onChange(event.currentTarget.textContent ?? "")}>{value}</div>;
      },
    ),
  };
});

vi.mock("@/api/auth", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/api/auth")>();
  return { ...actual, authApi: { ...actual.authApi, getSession: () => new Promise(() => {}) } };
});

let container: HTMLDivElement;
let root: Root;

beforeEach(() => {
  localStorage.clear();
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});

afterEach(() => {
  flushSync(() => root.unmount());
  container.remove();
  vi.restoreAllMocks();
});

function render(ui: ReactElement) {
  flushSync(() => root.render(<ThemeProvider>{ui}</ThemeProvider>));
}

function typeText(value: string) {
  const el = container.querySelector<HTMLDivElement>('[contenteditable="true"]')!;
  flushSync(() => {
    el.textContent = value;
    el.dispatchEvent(new Event("input", { bubbles: true }));
  });
}

it("wakes once for user typing, not restored drafts or queued-message edits", () => {
  const wake = vi.spyOn(api, "post").mockResolvedValue(undefined);
  const composerRef = { current: null as IssueChatComposerHandle | null };
  const key = "wake-composer-draft";
  saveDraft(key, "Saved draft");
  function WakeComposer({ queued = false }: { queued?: boolean }) {
    const { noteTyping } = useWakeIntent("wake-composer-task", { enabled: true });
    return <TaskChatComposer composerRef={composerRef} workMode="standard" draftKey={key}
      onAdd={vi.fn()} onNoteTyping={noteTyping}
      queuedEdit={queued ? { commentId: "queued", body: "Queued text" } : null}
      onSaveQueuedEdit={vi.fn()} />;
  }
  vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible");
  render(<WakeComposer />);
  expect(wake).toHaveBeenCalledExactlyOnceWith("/issues/wake-composer-task/wake-intent", { reason: "open" });
  wake.mockClear();
  flushSync(() => composerRef.current!.restoreDraft("Returned message"));
  expect(wake).not.toHaveBeenCalled();
  typeText("First typed change");
  typeText("Second typed change");
  typeText("Third typed change");
  expect(wake).toHaveBeenCalledExactlyOnceWith("/issues/wake-composer-task/wake-intent", { reason: "typing" });
  wake.mockClear();
  vi.spyOn(Date, "now").mockReturnValue(Date.now() + 60_000);
  render(<WakeComposer queued />);
  typeText("Editing an existing queued message");
  expect(wake).not.toHaveBeenCalled();
});
