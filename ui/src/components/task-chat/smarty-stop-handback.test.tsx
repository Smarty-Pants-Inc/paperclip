// @vitest-environment jsdom

import { act, createRef, type ComponentProps, type ReactElement } from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TaskChatComposer } from "./TaskChatComposer";
import type { IssueChatComposerHandle } from "../IssueChatThread";
import { ThemeProvider } from "../../context/ThemeContext";
import { clearDraft, discardStoppedCommentDrafts, loadDraftSubmission, saveDraft, saveDraftSubmission } from "../../lib/composer-draft";
import { CommentSubmissionUnknownError } from "../../lib/comment-submit-result";

// The session lookup never answers on its own; tests set the account directly.
vi.mock("../../api/auth", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/auth")>();
  return { ...actual, authApi: { ...actual.authApi, getSession: () => new Promise(() => {}) } };
});

vi.mock("@mdxeditor/editor", async () => {
  const React = await import("react");

  function setForwardedRef<T>(
    ref: React.ForwardedRef<T | null>,
    value: T | null,
  ) {
    if (typeof ref === "function") {
      ref(value);
      return;
    }
    if (ref) {
      (ref as React.MutableRefObject<T | null>).current = value;
    }
  }

  interface MockHandle {
    setMarkdown: (value: string) => void;
    insertMarkdown: (value: string) => void;
    focus: (callback?: () => void) => void;
  }

  const MDXEditor = React.forwardRef(function MockMDXEditor(
    {
      markdown,
      onChange,
      readOnly,
      contentEditableClassName,
      placeholder,
    }: {
      markdown: string;
      onChange?: (value: string) => void;
      readOnly?: boolean;
      contentEditableClassName?: string;
      placeholder?: string;
    },
    forwardedRef: React.ForwardedRef<MockHandle | null>,
  ) {
    const editableRef = React.useRef<HTMLDivElement>(null);
    const contentRef = React.useRef(markdown);
    const onChangeRef = React.useRef(onChange);
    onChangeRef.current = onChange;

    const handle = React.useMemo<MockHandle>(
      () => ({
        setMarkdown: (value: string) => {
          contentRef.current = value;
          if (editableRef.current) editableRef.current.textContent = value.replace(/(?:&#x20;)+$/, (suffix) => " ".repeat(suffix.length / 6));
        },
        insertMarkdown: (value: string) => {
          const next = contentRef.current
            ? `${contentRef.current}${value}`
            : value;
          contentRef.current = next;
          if (editableRef.current) editableRef.current.textContent = next;
          onChangeRef.current?.(next);
        },
        focus: (callback?: () => void) => {
          editableRef.current?.focus();
          callback?.();
        },
      }),
      [],
    );

    React.useEffect(() => {
      if (editableRef.current && contentRef.current) {
        editableRef.current.textContent = contentRef.current;
      }
      setForwardedRef(forwardedRef, handle);
      return () => setForwardedRef(forwardedRef, null);
    }, [forwardedRef, handle]);

    return (
      <div
        ref={editableRef}
        data-testid="mdx-editor"
        data-content-class-name={contentEditableClassName}
        data-placeholder={placeholder}
        contentEditable={!readOnly}
        suppressContentEditableWarning
        onInput={(e) => {
          const next = e.currentTarget.textContent ?? "";
          contentRef.current = next;
          onChangeRef.current?.(next);
        }}
      />
    );
  });

  return {
    CodeMirrorEditor: () => null,
    MDXEditor,
    codeBlockPlugin: () => ({}),
    codeMirrorPlugin: () => ({}),
    createRootEditorSubscription$: Symbol("createRootEditorSubscription$"),
    headingsPlugin: () => ({}),
    imagePlugin: () => ({}),
    linkDialogPlugin: () => ({}),
    linkPlugin: () => ({}),
    listsPlugin: () => ({}),
    markdownShortcutPlugin: () => ({}),
    quotePlugin: () => ({}),
    realmPlugin: (plugin: unknown) => () => plugin,
    tablePlugin: () => ({}),
    thematicBreakPlugin: () => ({}),
  };
});

vi.mock("../../lib/mention-deletion", () => ({
  mentionDeletionPlugin: () => ({}),
}));

vi.mock("../../lib/paste-normalization", () => ({
  pasteNormalizationPlugin: () => ({}),
}));

vi.mock("../../context/EditorAutocompleteContext", () => ({
  useEditorAutocomplete: () => ({ slashCommands: [] }),
  useTaskMentionPicker: () => ({ open: false, setOpen: () => {}, status: null, setStatus: () => {} }),
}));

let container: HTMLDivElement;
let root: Root | null = null;
let originalRangeRect: typeof Range.prototype.getBoundingClientRect;

beforeEach(() => {
  localStorage.clear();
  sessionStorage.clear();
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  // jsdom ranges have zero-size rects; the mention menu measures the caret.
  originalRangeRect = Range.prototype.getBoundingClientRect;
  Range.prototype.getBoundingClientRect = () => ({
    x: 32,
    y: 24,
    width: 12,
    height: 18,
    top: 24,
    right: 44,
    bottom: 42,
    left: 32,
    toJSON: () => ({}),
  });
});

afterEach(() => {
  flushSync(() => root?.unmount());
  root = null;
  container.remove();
  Range.prototype.getBoundingClientRect = originalRangeRect;
  window.getSelection()?.removeAllRanges();
});

function render(ui: ReactElement) {
  flushSync(() => root!.render(<ThemeProvider>{ui}</ThemeProvider>));
}

async function flushAsync() {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

function editable() {
  return container.querySelector<HTMLDivElement>('[data-testid="mdx-editor"]')!;
}

/** Simulate typing: set the contenteditable's text and fire an input event. */
function typeText(value: string) {
  const el = editable();
  flushSync(() => {
    el.textContent = value;
    el.dispatchEvent(new Event("input", { bubbles: true }));
  });
}

function pressKey(
  key: string,
  modifiers: { metaKey?: boolean; ctrlKey?: boolean; shiftKey?: boolean } = {},
) {
  flushSync(() => {
    editable().dispatchEvent(
      new KeyboardEvent("keydown", {
        key,
        ...modifiers,
        bubbles: true,
        cancelable: true,
      }),
    );
  });
}

function renderComposer(props: ComponentProps<typeof TaskChatComposer>) {
  render(<TaskChatComposer {...props} />);
}

type ReturnedComment = { id: string; body: string };

/** Call the mounted composer API with the newer optional ordering hint while
 * remaining type-compatible with older builds that declare only `comments`. */
function restoreStoppedMessages(
  composerRef: { current: IssueChatComposerHandle | null },
  comments: readonly ReturnedComment[],
  orderedIds?: readonly string[],
): readonly string[] {
  const composer = composerRef.current;
  if (!composer?.restoreStoppedMessages) throw new Error("Composer did not expose stopped-message restoration");
  let restored: readonly string[] = [];
  flushSync(() => {
    restored = Reflect.apply(
      composer.restoreStoppedMessages!,
      composer,
      orderedIds === undefined ? [comments] : [comments, orderedIds],
    ) as readonly string[];
  });
  return restored;
}

function storedStoppedComment(draftKey: string, id: string) {
  const prefix = `${draftKey}:stopped-comment:v1:`;
  for (let index = 0; index < localStorage.length; index += 1) {
    const key = localStorage.key(index);
    if (!key?.startsWith(prefix)) continue;
    const value = localStorage.getItem(key);
    if (value === null) continue;
    try {
      if ((JSON.parse(value) as { id?: unknown }).id === id) return { key, value };
    } catch { /* Ignore unrelated or torn storage entries. */ }
  }
  return null;
}

function storageKeysWithPrefix(prefix: string) {
  const keys: string[] = [];
  for (let index = 0; index < localStorage.length; index += 1) {
    const key = localStorage.key(index);
    if (key?.startsWith(prefix)) keys.push(key);
  }
  return keys;
}

describe("Smarty Stop hand-back drafts", () => {
  it("keeps successive returned messages in restore order before typed text", () => {
    const key = "task-chat-draft:successive-stop-order";
    const composerRef = createRef<IssueChatComposerHandle>();
    renderComposer({ composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key });
    typeText("typed");

    expect(restoreStoppedMessages(composerRef, [{ id: "A", body: "A" }], ["A"])).toEqual(["A"]);
    expect(editable().textContent).toBe("A\n\ntyped");
    expect(restoreStoppedMessages(composerRef, [{ id: "B", body: "B" }], ["A", "B"])).toEqual(["B"]);

    expect(editable().textContent).toBe("A\n\nB\n\ntyped");
    expect(localStorage.getItem(key)).toBe("A\n\nB\n\ntyped");
  });

  it("puts late S before early Q using the full [S, Q] order without duplicating Q", () => {
    const key = "task-chat-draft:late-stop-order";
    const composerRef = createRef<IssueChatComposerHandle>();
    renderComposer({ composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key });
    typeText("typed");

    expect(restoreStoppedMessages(composerRef, [{ id: "q", body: "Q" }], ["q"])).toEqual(["q"]);
    expect(editable().textContent).toBe("Q\n\ntyped");
    expect(restoreStoppedMessages(composerRef, [{ id: "s", body: "S" }], ["s", "q"])).toEqual(["s"]);

    expect(editable().textContent).toBe("S\n\nQ\n\ntyped");
    expect(editable().textContent?.match(/Q/g)).toHaveLength(1);
    expect(localStorage.getItem(key)).toBe("S\n\nQ\n\ntyped");
  });

  it("keeps durable returned A and Q when a reloaded SENT submission is confirmed", async () => {
    const key = "task-chat-draft:returned-before-pending-offset";
    const seedComposerRef = createRef<IssueChatComposerHandle>();
    renderComposer({ composerRef: seedComposerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key });
    expect(restoreStoppedMessages(seedComposerRef, [{ id: "A", body: "A" }], ["A"])).toEqual(["A"]);
    const returnedA = storedStoppedComment(key, "A");
    expect(returnedA).not.toBeNull();

    // Preserve only the durable per-message return from this composer. This
    // models another tab's receipt arriving beside a pending send snapshot.
    render(<></>);
    discardStoppedCommentDrafts(key, ["A"]);
    clearDraft(key);
    expect(localStorage.getItem(key)).toBeNull();

    let rejectSend!: (error: Error) => void;
    const onAdd = vi.fn(() => new Promise<void>((_resolve, reject) => { rejectSend = reject; }));
    renderComposer({ onAdd, workMode: "standard", draftKey: key });
    typeText("SENT");
    pressKey("Enter", { metaKey: true });
    await flushAsync();
    expect(onAdd).toHaveBeenCalledOnce();
    typeText("Q");
    expect(loadDraftSubmission(key)?.nextDraftOffset).toBe(6);
    rejectSend(new CommentSubmissionUnknownError());
    await flushAsync();
    await flushAsync();

    const pending = loadDraftSubmission(key);
    expect(pending?.nextDraftOffset).toBe(6);
    expect(localStorage.getItem(key)).toBe("SENT\n\nQ");
    expect(returnedA).not.toBeNull();
    localStorage.setItem(returnedA!.key, returnedA!.value);

    render(<></>);
    renderComposer({ onAdd, workMode: "standard", draftKey: key, confirmedSubmissionIds: new Set() });
    await flushAsync();
    expect(loadDraftSubmission(key)?.attemptId).toBe(pending?.attemptId);
    renderComposer({ onAdd, workMode: "standard", draftKey: key, confirmedSubmissionIds: new Set([pending!.attemptId]) });
    await flushAsync();

    expect(editable().textContent).toBe("A\n\nQ");
    expect(editable().textContent).not.toContain("SENT");
    expect(localStorage.getItem(key)).toBe("A\n\nQ");
    expect(loadDraftSubmission(key)).toBeNull();
  });

  it.each([false, true])("keeps the newer question last after typing one newline (edit returned text: %s)", (editReturned) => {
    const key = "task-chat-draft:edit-stop-order";
    const composerRef = createRef<IssueChatComposerHandle>();
    const props = { composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key } as const;
    renderComposer(props);
    expect(restoreStoppedMessages(composerRef, [{ id: "A", body: "A" }])).toEqual(["A"]);
    typeText("A\nquestion");
    if (editReturned) {
      typeText("Edited opening\nquestion");
      render(<></>);
      renderComposer(props);
    }
    expect(restoreStoppedMessages(composerRef, [{ id: "B", body: "B" }], ["A", "B"])).toEqual(["B"]);
    const expected = `${editReturned ? "Edited opening" : "A"}\n\nB\n\nquestion`;
    expect(editable().textContent).toBe(expected);
    expect(localStorage.getItem(key)).toBe(expected);
    render(<></>);
    renderComposer(props);
    expect(editable().textContent).toBe(expected);
  });

  it.each([false, true])("keeps a right-edge edit with its line (edit and newline together: %s)", (together) => {
    const key = `task-chat-draft:stop-right-edge-${together}`;
    const composerRef = createRef<IssueChatComposerHandle>();
    const props = { composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key } as const;
    renderComposer(props);
    expect(restoreStoppedMessages(composerRef, [{ id: "A", body: "A" }])).toEqual(["A"]);
    if (!together) typeText("A\nquestion");
    typeText("A!\nquestion");
    expect(editable().textContent).toBe("A!\nquestion");
    expect(restoreStoppedMessages(composerRef, [{ id: "B", body: "B" }], ["A", "B"])).toEqual(["B"]);

    const expected = "A!\n\nB\n\nquestion";
    expect(editable().textContent).toBe(expected);
    expect(localStorage.getItem(key)).toBe(expected);
    render(<></>);
    renderComposer(props);
    expect(editable().textContent).toBe(expected);
  });

  it.each(["A\nquestion", "question\n\nA"])("orders a late return after legacy draft %j", (body) => {
    const key = `task-chat-draft:legacy-stop-${body.startsWith("A")}`;
    const composerRef = createRef<IssueChatComposerHandle>();
    const props = { composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key } as const;
    localStorage.setItem(key, body);
    localStorage.setItem(`${key}:included-stopped:v1`, JSON.stringify({ body, ids: ["A"] }));
    localStorage.setItem(`${key}:stopped-comment:v1:A`, JSON.stringify({ id: "A", body: "A" }));
    renderComposer(props);
    expect(restoreStoppedMessages(composerRef, [{ id: "B", body: "B" }], ["A", "B"])).toEqual(["B"]);

    const expected = "A\n\nB\n\nquestion";
    expect(editable().textContent).toBe(expected);
    expect(localStorage.getItem(key)).toBe(expected);
    render(<></>);
    renderComposer(props);
    expect(editable().textContent).toBe(expected);
  });

  it("preserves edited legacy text without duplicating its durable copy", () => {
    const key = "task-chat-draft:edited-legacy-stop";
    const composerRef = createRef<IssueChatComposerHandle>();
    const body = "Edited opening\n\nquestion";
    localStorage.setItem(key, body);
    localStorage.setItem(`${key}:included-stopped:v1`, JSON.stringify({ body, ids: ["A"] }));
    localStorage.setItem(`${key}:stopped-comment:v1:A`, JSON.stringify({ id: "A", body: "A" }));
    renderComposer({ composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key });
    expect(restoreStoppedMessages(composerRef, [{ id: "B", body: "B" }], ["A", "B"])).toEqual(["B"]);
    expect(editable().textContent?.split("\n\n").sort()).toEqual(["B", "Edited opening", "question"]);
  });

  it("orders a durable Q from another tab using the full [S, Q] receipt", () => {
    const key = "paperclip:agent-chat-draft:stale-stop-order";
    const composerRef = createRef<IssueChatComposerHandle>();
    const props = { composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key } as const;
    renderComposer(props);
    typeText("question");
    // Another tab saved Q and acknowledged it; this tab never saw its text.
    localStorage.setItem(`${key}:stopped-comment:v1:q`, JSON.stringify({ id: "q", body: "Q" }));
    localStorage.setItem(`${key}:stopped-order:v1`, JSON.stringify(["q"]));
    expect(restoreStoppedMessages(composerRef, [{ id: "s", body: "S" }], ["s", "q"])).toEqual(["s"]);
    const beforeReload = editable().textContent;
    render(<></>);
    renderComposer(props);
    expect(editable().textContent).toBe("S\n\nQ\n\nquestion");
    expect(beforeReload).toBe(editable().textContent);
  });

  it("refuses a conflicting A before writing B", () => {
    const key = "task-chat-draft:stop-conflict";
    const composerRef = createRef<IssueChatComposerHandle>();
    renderComposer({ composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key });
    const previous = JSON.stringify({ id: "A", body: "Other A" });
    localStorage.setItem(`${key}:stopped-comment:v1:A`, previous);
    expect(restoreStoppedMessages(composerRef, [{ id: "A", body: "A" }, { id: "B", body: "B" }])).toEqual([]);
    expect(localStorage.getItem(`${key}:stopped-comment:v1:A`)).toBe(previous);
    expect(localStorage.getItem(`${key}:stopped-comment:v1:B`)).toBeNull();
    expect(editable().textContent).toBe("");
  });

  it("does not restore a missing copy from an order hint alone", () => {
    const key = "task-chat-draft:stop-hint-only";
    const composerRef = createRef<IssueChatComposerHandle>();
    const props = { composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key } as const;
    renderComposer(props);
    localStorage.setItem(`${key}:stopped-order:v1`, JSON.stringify(["q"]));
    expect(restoreStoppedMessages(composerRef, [{ id: "s", body: "S" }], ["s", "q"])).toEqual(["s"]);
    expect(localStorage.getItem(`${key}:stopped-comment:v1:q`)).toBeNull();
    render(<></>);
    renderComposer(props);
    expect(editable().textContent).toBe("S");
  });

  it.each([false, true])("keeps the next question when confirmation cannot save it (confirmed at mount: %s)", (atMount) => {
    const key = `task-chat-draft:stop-settlement-quota-${atMount}`;
    const attemptId = "00000000-0000-4000-8000-000000000001";
    saveDraft(key, "SENT\n\nquestion");
    saveDraftSubmission(key, { attemptId, reviewed: false, nextDraftOffset: 6 });
    const props = { onAdd: vi.fn(), workMode: "standard", draftKey: key } as const;
    if (!atMount) renderComposer(props);
    const setItem = Storage.prototype.setItem;
    let blockedSuffixWrites = 0;
    const storage = vi.spyOn(Storage.prototype, "setItem").mockImplementation(function (this: Storage, k, v) {
      if (k === key && v === "question") {
        blockedSuffixWrites++;
        throw new DOMException("Draft store full", "QuotaExceededError");
      }
      setItem.call(this, k, v);
    });
    let blocked: { visible: string | null; stored: string | null; attemptId: string | undefined };
    try {
      renderComposer({ ...props, confirmedSubmissionIds: new Set([attemptId]) });
      blocked = { visible: editable().textContent, stored: localStorage.getItem(key), attemptId: loadDraftSubmission(key)?.attemptId };
    } finally {
      storage.mockRestore();
    }
    renderComposer({ ...props, confirmedSubmissionIds: new Set([attemptId]) });
    const settled = { visible: editable().textContent, stored: localStorage.getItem(key), submission: loadDraftSubmission(key) };

    expect(blockedSuffixWrites).toBeGreaterThan(0);
    expect({ blocked, settled }).toEqual({
      blocked: { visible: "question", stored: "SENT\n\nquestion", attemptId },
      settled: { visible: "question", stored: "question", submission: null },
    });
    expect(props.onAdd).not.toHaveBeenCalled();
  });

  it("recovers A, B in restore order when a torn snapshot reverses real storage key order", async () => {
    const key = "task-chat-draft:torn-stop-order";
    const composerRef = createRef<IssueChatComposerHandle>();
    renderComposer({ composerRef, onAdd: vi.fn(), workMode: "standard", draftKey: key });
    expect(restoreStoppedMessages(composerRef, [{ id: "A", body: "A" }], ["A"])).toEqual(["A"]);
    expect(restoreStoppedMessages(composerRef, [{ id: "B", body: "B" }], ["A", "B"])).toEqual(["B"]);
    const returnedA = storedStoppedComment(key, "A");
    const returnedB = storedStoppedComment(key, "B");
    expect(returnedA).not.toBeNull();
    expect(returnedB).not.toBeNull();

    // Drop the whole-draft snapshot but retain each independently durable
    // return receipt and order hint, as after a torn write/reload.
    render(<></>);
    clearDraft(key);
    localStorage.removeItem(returnedA!.key);
    localStorage.setItem(returnedA!.key, returnedA!.value);
    expect(storageKeysWithPrefix(`${key}:stopped-comment:v1:`)).toEqual([returnedB!.key, returnedA!.key]);

    renderComposer({ onAdd: vi.fn(), workMode: "standard", draftKey: key });
    await flushAsync();
    expect(editable().textContent).toBe("A\n\nB");
    expect(localStorage.getItem(key)).toBe("A\n\nB");
  });
});
