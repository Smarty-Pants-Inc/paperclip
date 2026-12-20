import {
  forwardRef,
  useCallback,
  useContext,
  useEffect,
  useImperativeHandle,
  useLayoutEffect,
  useRef,
  useState,
  type ClipboardEvent,
  type DragEvent,
  type KeyboardEvent,
} from "react";
import { createPortal, flushSync } from "react-dom";
import { QueryClientContext } from "@tanstack/react-query";
import { whenPageSettles } from "@/lib/when-page-settles";
import type {
  MarkdownEditorProps,
  MarkdownEditorRef,
  MentionOption,
} from "./MarkdownEditor";
import { applyTextareaListKeyDown } from "../lib/textarea-list-editing";
import { findMentionMatch, matchingMentions, mentionMarkdown } from "../lib/editor-mentions";
import { finishNativePastes, literalMarkdown, snapshotPaste, trackNativePastes, type NativePaste } from "../lib/native-markdown-paste";
import { looksLikeMarkdownPaste } from "../lib/markdownPaste";
import { movedPlainOffset, type PlainTextSelection } from "../lib/plain-text-caret";
import { FILE_DROP_TARGET_ATTRIBUTE } from "../lib/file-drop-target";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import {
  hasAgentChatPainted,
  isAgentChatRoute,
  whenAgentChatPainted,
} from "@/hooks/useChatInitialLoadSettled";
import { cn } from "../lib/utils";

export type { MarkdownEditorProps, MarkdownEditorRef, MentionOption };

type MarkdownEditorComponent = typeof import("./MarkdownEditor")["MarkdownEditor"];

let loadedEditor: MarkdownEditorComponent | null = null;
let loadPromise: Promise<MarkdownEditorComponent> | null = null;
const loadListeners = new Set<() => void>();

/**
 * Dynamically load the heavy MDXEditor/Lexical/CodeMirror bundle on demand.
 * Subsequent calls reuse the resolved module so repeat mounts are synchronous.
 */
export function loadMarkdownEditor(): Promise<MarkdownEditorComponent> {
  if (loadedEditor) return Promise.resolve(loadedEditor);
  if (!loadPromise) {
    loadPromise = import("./MarkdownEditor")
      .then((mod) => {
        loadedEditor = mod.MarkdownEditor;
        for (const listener of loadListeners) listener();
        return mod.MarkdownEditor;
      })
      .catch((error) => {
        loadPromise = null;
        throw error;
      });
  }
  return loadPromise;
}

/** Test-only helper to clear the cached lazy module between test cases. */
export function __resetLazyMarkdownEditorForTest() {
  loadedEditor = null;
  loadPromise = null;
  loadListeners.clear();
}

export interface LazyMarkdownEditorProps extends MarkdownEditorProps {
  /**
   * Controls when the rich MarkdownEditor chunk starts loading:
   * - `"immediate"` (default): start loading on mount while rendering an
   *   interactive textarea shell until the chunk arrives.
   * - `"idle-or-focus"`: paint the interactive textarea shell first and load
   *   the rich editor chunk on user interaction (pointerdown/focus/typing) or
   *   after first paint idle so initial route render stays fast.
   */
  deferLoad?: "immediate" | "idle-or-focus";
  onSubmitWaiting?: (waiting: boolean) => void;
}

function isSubmitKeyEvent(
  event: KeyboardEvent<HTMLTextAreaElement>,
  submitKey: "enter" | "mod-enter",
  composing: boolean,
): boolean {
  if (
    event.key !== "Enter" ||
    composing ||
    event.nativeEvent.isComposing ||
    event.keyCode === 229 ||
    event.shiftKey ||
    event.altKey
  ) {
    return false;
  }
  if (submitKey === "enter") return true;
  return event.metaKey || event.ctrlKey;
}

/**
 * Clean post-paint settle delay on `/chats/:agentRef` before idle-upgrading
 * the lightweight `<textarea>` shell to the full `MarkdownEditor` chunk.
 * Explicit user interaction (pointerdown, focus, typing, drop, `ref.focus()`)
 * still upgrades immediately with zero delay.
 */
export const AGENT_CHAT_POST_PAINT_IDLE_DELAY_MS = 500;

function schedulePostPaintIdle(callback: () => void): () => void {
  let cancelled = false;
  let rafId: number | null = null;
  let idleId: number | null = null;
  let timerId: ReturnType<typeof setTimeout> | null = null;
  let delayTimerId: ReturnType<typeof setTimeout> | null = null;
  let cancelPaintWait: (() => void) | null = null;
  const run = () => {
    if (!cancelled) callback();
  };

  const scheduleIdleNow = () => {
    if (cancelled) return;
    const win = window as Window & {
      requestIdleCallback?: (cb: () => void, opts?: { timeout: number }) => number;
      cancelIdleCallback?: (id: number) => void;
    };
    if (typeof win.requestIdleCallback === "function") {
      idleId = win.requestIdleCallback(run, { timeout: 400 });
    } else {
      timerId = setTimeout(run, 120);
    }
  };

  const scheduleIdleAfterFrame = (minDelayMs: number) => {
    if (cancelled) return;
    const afterFrame = () => {
      if (cancelled) return;
      if (minDelayMs > 0) {
        delayTimerId = setTimeout(() => {
          delayTimerId = null;
          scheduleIdleNow();
        }, minDelayMs);
      } else {
        scheduleIdleNow();
      }
    };
    if (typeof window !== "undefined" && typeof window.requestAnimationFrame === "function") {
      rafId = window.requestAnimationFrame(() => {
        rafId = null;
        afterFrame();
      });
    } else {
      timerId = setTimeout(run, minDelayMs);
    }
  };

  // On agent-chat routes, keep the lightweight `<textarea>` shell through
  // first paint AND a clean post-paint settle window so downloading/parsing
  // MarkdownEditor never competes with initial paint or `load`. Explicit user
  // interaction (focus, pointerdown, typing, drop, ref.focus) still loads
  // immediately.
  const onAgentChat =
    typeof window !== "undefined" && isAgentChatRoute(window.location.pathname);
  if (onAgentChat && !hasAgentChatPainted()) {
    cancelPaintWait = whenAgentChatPainted(() => {
      cancelPaintWait = null;
      scheduleIdleAfterFrame(AGENT_CHAT_POST_PAINT_IDLE_DELAY_MS);
    });
  } else {
    scheduleIdleAfterFrame(onAgentChat ? AGENT_CHAT_POST_PAINT_IDLE_DELAY_MS : 0);
  }

  return () => {
    cancelled = true;
    cancelPaintWait?.();
    cancelPaintWait = null;
    if (rafId !== null && typeof window !== "undefined" && typeof window.cancelAnimationFrame === "function") {
      window.cancelAnimationFrame(rafId);
    }
    if (idleId !== null && typeof window !== "undefined") {
      const win = window as Window & { cancelIdleCallback?: (id: number) => void };
      win.cancelIdleCallback?.(idleId);
    }
    if (delayTimerId !== null) {
      clearTimeout(delayTimerId);
    }
    if (timerId !== null) {
      clearTimeout(timerId);
    }
  };
}

export const LazyMarkdownEditor = forwardRef<MarkdownEditorRef, LazyMarkdownEditorProps>(
  function LazyMarkdownEditor(props, ref) {
    const {
      deferLoad = "immediate",
      onSubmitWaiting,
      value,
      onChange,
      ariaLabel,
      placeholder,
      className,
      contentClassName,
      onBlur,
      imageUploadHandler,
      onDropFile,
      fileDropTarget = "editor",
      bordered = true,
      onSubmit,
      submitKey = "mod-enter",
      readOnly = false,
      ...restProps
    } = props;

    const [Editor, setEditor] = useState<MarkdownEditorComponent | null>(() => loadedEditor);
    const [uploadError, setUploadError] = useState<string | null>(null);
    const innerRef = useRef<MarkdownEditorRef>(null);
    // Even inserting a hidden editor wrapper restyles the visible thread.
    // Let the editor finish initializing off-document instead. The visible
    // field remains the sole owner of focus and user input until the handoff.
    const [stage] = useState(() => !loadedEditor && typeof document !== "undefined"
      ? document.createElement("div") : null);
    const [staging, setStaging] = useState(Boolean(stage));
    const queryClient = useContext(QueryClientContext);
    const slotRef = useRef<HTMLDivElement>(null);
    const fallbackRef = useRef<HTMLTextAreaElement>(null);
    const focusedFallbackRef = useRef(false);
    const pendingFocusRef = useRef(false);
    const composingRef = useRef(false);
    const dismissedMention = useRef<number | null>(null);
    const pendingUpgradeRef = useRef(false);
    const loadingStartedRef = useRef(Boolean(loadedEditor));
    const mountedRef = useRef(true);
    const pendingValueRef = useRef<{ value: string; insertedAt?: number } | null>(null);
    const selectionRef = useRef<PlainTextSelection | undefined>(undefined);
    const bindFallback = useCallback((node: HTMLTextAreaElement | null) => {
      // Read the final native range at detach, including edits made after loading began.
      const field = fallbackRef.current;
      if (!node && field && focusedFallbackRef.current) {
        selectionRef.current = {
          start: field.selectionStart, end: field.selectionEnd, direction: field.selectionDirection,
        };
      }
      fallbackRef.current = node;
    }, []);
    const latestValueRef = useRef(value);
    useLayoutEffect(() => {
      // A newer controlled draft supersedes a transfer still waiting for the chunk.
      if (pendingValueRef.current?.value !== value) pendingValueRef.current = null;
      latestValueRef.current = value;
    }, [value]);
    const latestOnChangeRef = useRef(onChange);
    latestOnChangeRef.current = onChange;
    const latestReadOnlyRef = useRef(readOnly);
    latestReadOnlyRef.current = readOnly;

    useEffect(() => {
      mountedRef.current = true;
      return () => {
        mountedRef.current = false;
      };
    }, []);

    const pastes = useRef<NativePaste[]>([]);
    const editorReady = useRef(false);
    const loadFailed = useRef(false);
    const submitQueued = useRef(false);
    const [submitReady, setSubmitReady] = useState(false);
    const resumeSubmit = useCallback(() => {
      if (!submitQueued.current) return;
      submitQueued.current = false;
      setSubmitReady(true);
    }, []);
    const finishPastes = useCallback(() => {
      const field = fallbackRef.current;
      if (!field || !pastes.current.length) return;
      const { text, deferred } = finishNativePastes(
        field, pastes.current, innerRef.current?.formatPaste, focusedFallbackRef.current && !submitQueued.current,
      );
      pastes.current = deferred;
      latestValueRef.current = text;
      latestOnChangeRef.current(text);
      resumeSubmit();
    }, [resumeSubmit]);
    const queuePendingSubmit = useCallback(() => {
      if (!pastes.current.length) return false;
      submitQueued.current = true;
      onSubmitWaiting?.(true);
      if (editorReady.current && !composingRef.current) finishPastes();
      return true;
    }, [finishPastes, onSubmitWaiting]);
    // The owner must have committed the converted draft before onSubmit reads it.
    useEffect(() => {
      if (!submitReady) return;
      setSubmitReady(false);
      onSubmitWaiting?.(false);
      onSubmit?.();
    }, [submitReady, onSubmitWaiting, onSubmit]);

    const applyLoadedEditor = useCallback((mod: MarkdownEditorComponent) => {
      // Typing again in a staged source draft must not clear the handoff
      // waiting for blur just because the module is already cached.
      if (!mountedRef.current || editorReady.current) return;
      if (composingRef.current) {
        pendingUpgradeRef.current = true;
        return;
      }
      pendingUpgradeRef.current = false;
      loadFailed.current = false;
      setEditor((current: MarkdownEditorComponent | null) => current ?? mod);
    }, []);

    const startLoading = useCallback(() => {
      if (loadedEditor) {
        applyLoadedEditor(loadedEditor);
        return;
      }
      // Reimporting a failed module on every keystroke just replays its
      // cached failure, potentially after Send has cleared the live draft.
      if (loadingStartedRef.current || (loadFailed.current && fallbackRef.current?.value)) return;
      loadingStartedRef.current = true;
      void loadMarkdownEditor()
        .then((mod) => {
          applyLoadedEditor(mod);
        })
        .catch(() => {
          // Leave the draft and its selection untouched. Escape for storage
          // only when the owner reads it for submission, not in the field.
          loadingStartedRef.current = false;
          loadFailed.current = true;
          pastes.current = [];
          if (mountedRef.current) resumeSubmit();
        });
    }, [applyLoadedEditor, resumeSubmit]);

    useEffect(() => {
      if (Editor) return;
      if (loadedEditor) {
        applyLoadedEditor(loadedEditor);
        return;
      }
      const onLoaded = () => {
        if (loadedEditor) {
          applyLoadedEditor(loadedEditor);
        }
      };
      loadListeners.add(onLoaded);
      if (deferLoad === "immediate") {
        startLoading();
        return () => {
          loadListeners.delete(onLoaded);
        };
      }
      // A panel or navigation may have started during the post-paint delay.
      // Only speculative work yields; explicit interaction never waits here.
      let cancelSettle: (() => void) | undefined;
      const cancelIdle = schedulePostPaintIdle(() => {
        if (queryClient) cancelSettle = whenPageSettles(queryClient, startLoading);
        else startLoading();
      });
      return () => {
        loadListeners.delete(onLoaded);
        cancelIdle();
        cancelSettle?.();
      };
    }, [Editor, applyLoadedEditor, deferLoad, queryClient, startLoading]);

    // MDXEditor exposes a handle before its passive initialization attaches
    // Lexical's root. Keep the live textarea until that root (or the editor's
    // own error textarea) exists. Never move an active IME composition or
    // guess where a caret inside Markdown syntax belongs after formatting.
    const reveal = useCallback(() => {
      const field = fallbackRef.current;
      if (!composingRef.current) {
        editorReady.current = true;
        finishPastes();
      }
      if (composingRef.current || pastes.current.length || (field && focusedFallbackRef.current
        && innerRef.current?.canRestoreSelection?.(field.value, field.selectionStart, field.selectionEnd) === false)) {
        pendingUpgradeRef.current = true;
        return;
      }
      pendingUpgradeRef.current = false;
      setStaging(false);
    }, [finishPastes]);
    useLayoutEffect(() => {
      if (!Editor || !staging || !stage) return;
      const ready = () => stage.querySelector('[data-lexical-editor], [role="textbox"], textarea');
      if (ready()) return reveal();
      const observer = new MutationObserver(() => {
        if (!ready()) return;
        observer.disconnect();
        flushSync(reveal);
      });
      observer.observe(stage, { childList: true, subtree: true, attributeFilter: ["data-lexical-editor"] });
      return () => observer.disconnect();
    }, [Editor, staging, stage, reveal]);

    // Markdown can render at a different height from its source (especially
    // images). Keep the same viewport on blur, until the next edit or reset.
    useLayoutEffect(() => {
      if (!stage?.style.height) return;
      stage.style.height = "";
      stage.style.overflow = "";
    }, [stage, value]);

    useLayoutEffect(() => {
      if (!stage || staging || !slotRef.current) return;
      slotRef.current.append(stage);
      return () => stage.remove();
    }, [stage, staging]);

    useLayoutEffect(() => {
      if (!Editor || staging) return;
      const transfer = () => {
        const editor = innerRef.current;
        if (!editor) return;
        const pending = pendingValueRef.current;
        pendingValueRef.current = null;
        if (pending) editor.setValue?.(pending.value, pending.insertedAt);
        if (!focusedFallbackRef.current && !pendingFocusRef.current) return;
        focusedFallbackRef.current = false;
        pendingFocusRef.current = false;
        editor.focus(selectionRef.current);
        selectionRef.current = undefined;
      };
      if (innerRef.current) return transfer();
      const frame = requestAnimationFrame(transfer);
      return () => cancelAnimationFrame(frame);
    }, [Editor, staging]);

    useImperativeHandle(
      ref,
      () => ({
        queuePendingSubmit,
        literalFallback: () => loadFailed.current && !restProps.plainText && fallbackRef.current
          ? literalMarkdown(fallbackRef.current.value) : undefined,
        focus: () => {
          if (!fallbackRef.current && innerRef.current) {
            innerRef.current.focus();
            return;
          }
          pendingFocusRef.current = true;
          fallbackRef.current?.focus();
          startLoading();
        },
        setValue: (next: string, insertedAt?: number) => {
          if (!fallbackRef.current && innerRef.current) {
            pendingValueRef.current = null;
            innerRef.current.setValue?.(next, insertedAt);
            return;
          }
          // Stop returns text before the owner re-renders. A keystroke in between
          // must edit that text, without reporting the transfer as a user edit.
          const textarea = fallbackRef.current;
          pendingValueRef.current = { value: next, insertedAt };
          latestValueRef.current = next;
          if (!textarea) return;
          const { value: old, selectionStart, selectionEnd, selectionDirection } = textarea;
          textarea.value = next;
          if (document.activeElement === textarea) {
            textarea.setSelectionRange(
              movedPlainOffset(old, next, selectionStart, insertedAt),
              movedPlainOffset(old, next, selectionEnd, insertedAt),
              selectionDirection,
            );
          }
        },
        insertMarkdown: (markdown: string) => {
          if (latestReadOnlyRef.current) return;
          if (!fallbackRef.current && innerRef.current) {
            innerRef.current.insertMarkdown(markdown);
            return;
          }
          const textarea = fallbackRef.current;
          const current = latestValueRef.current;
          const isFocused = Boolean(
            textarea && typeof document !== "undefined" && document.activeElement === textarea,
          );
          const start = isFocused ? (textarea!.selectionStart ?? current.length) : current.length;
          const end = isFocused ? (textarea!.selectionEnd ?? current.length) : current.length;
          const next = `${current.slice(0, start)}${markdown}${current.slice(end)}`;
          pendingValueRef.current = null;
          latestValueRef.current = next;
          latestOnChangeRef.current(next);
          if (textarea && isFocused) {
            const caret = start + markdown.length;
            requestAnimationFrame(() => {
              if (fallbackRef.current) {
                fallbackRef.current.setSelectionRange(caret, caret);
              }
            });
          }
        },
        clear: () => {
          pendingValueRef.current = null;
          if (!fallbackRef.current && innerRef.current) {
            innerRef.current.clear?.();
            return;
          }
          if (fallbackRef.current) fallbackRef.current.value = "";
          latestValueRef.current = "";
          latestOnChangeRef.current("");
        },
      }),
      [queuePendingSubmit, restProps.plainText, startLoading],
    );

    function changeDraft(next: string) {
      if (readOnly) return;
      pendingValueRef.current = null;
      dismissedMention.current = null;
      if (pastes.current.length) {
        pastes.current = trackNativePastes(pastes.current, latestValueRef.current, next);
        if (!pastes.current.length) resumeSubmit();
      }
      latestValueRef.current = next;
      onChange(next);
      startLoading();
    }

    function handlePaste(event: ClipboardEvent<HTMLTextAreaElement>) {
      if (readOnly || restProps.plainText || loadFailed.current) return;
      const field = event.currentTarget;
      const paste = snapshotPaste(event.clipboardData, field.selectionStart);
      if (!paste || (!paste.data.types.includes("text/html") && looksLikeMarkdownPaste(paste.text))) return;
      event.preventDefault();
      const previous = field.value;
      field.setRangeText(paste.text, field.selectionStart, field.selectionEnd, "end");
      pastes.current = trackNativePastes(pastes.current, previous, field.value, true);
      pastes.current.push(paste);
      if (editorReady.current) finishPastes();
      else {
        latestValueRef.current = field.value;
        onChange(field.value);
        startLoading();
      }
    }

    const canDropFile = fileDropTarget !== "parent" && Boolean(imageUploadHandler || onDropFile);

    function handleDragOver(event: DragEvent<HTMLTextAreaElement>) {
      if (!canDropFile || readOnly) return;
      const items = event.dataTransfer?.items;
      const hasFile = items
        ? Array.from(items).some((item) => item.kind === "file")
        : (event.dataTransfer?.files?.length ?? 0) > 0;
      if (hasFile) {
        event.preventDefault();
      }
    }

    function handleDrop(event: DragEvent<HTMLTextAreaElement>) {
      if (!canDropFile || readOnly) return;
      const files = Array.from(event.dataTransfer?.files ?? []);
      if (files.length === 0) return;
      event.preventDefault();
      setUploadError(null);
      startLoading();
      void (async () => {
        for (const file of files) {
          if (file.type.startsWith("image/") && imageUploadHandler) {
            try {
              const url = await imageUploadHandler(file);
              const alt = (file.name || "image").replace(/[[\]]/g, "\\$&");
              const markdown = `\n\n![${alt}](${url})\n\n`;
              if (!fallbackRef.current && innerRef.current) {
                innerRef.current.insertMarkdown(markdown);
              } else {
                const next = `${latestValueRef.current}${markdown}`;
                latestValueRef.current = next;
                latestOnChangeRef.current(next);
              }
            } catch (error) {
              if (mountedRef.current) {
                setUploadError(
                  error instanceof Error && error.message
                    ? error.message
                    : "Failed to upload image",
                );
              }
            }
          } else if (onDropFile) {
            try {
              await onDropFile(file);
            } catch (error) {
              if (mountedRef.current) {
                setUploadError(
                  error instanceof Error && error.message
                    ? error.message
                    : "Failed to upload file",
                );
              }
            }
          }
        }
      })();
    }

    const editorImageUploadHandler = useCallback(
      async (file: File) => {
        setUploadError(null);
        return imageUploadHandler!(file);
      },
      [imageUploadHandler],
    );

    const editorDropFileHandler = useCallback(
      async (file: File) => {
        setUploadError(null);
        return onDropFile!(file);
      },
      [onDropFile],
    );

    const uploadErrorNotice = uploadError ? (
      <p className="mt-1 px-1 text-xs text-destructive" role="alert">
        {uploadError}
      </p>
    ) : null;

    const rich = Editor && (
        <>
          <Editor
            ref={innerRef}
            value={value}
            onChange={onChange}
            ariaLabel={ariaLabel}
            placeholder={placeholder}
            className={className}
            contentClassName={contentClassName}
            onBlur={onBlur}
            imageUploadHandler={imageUploadHandler ? editorImageUploadHandler : undefined}
            onDropFile={onDropFile ? editorDropFileHandler : undefined}
            fileDropTarget={fileDropTarget}
            bordered={bordered}
            onSubmit={onSubmit}
            submitKey={submitKey}
            readOnly={readOnly}
            {...restProps}
          />
          {uploadErrorNotice}
        </>
    );

    const fallback = (
      <div
        {...(canDropFile && !readOnly ? { [FILE_DROP_TARGET_ATTRIBUTE]: "" } : {})}
        className={cn(
          // Match the rich root's reserved row even for one short line. A
          // height change on blur would move Send between pointerdown and click.
          "relative paperclip-mdxeditor-scope min-h-10 leading-normal",
          ANALYTICS_MASK_CLASS,
          bordered ? "rounded-md border border-border bg-transparent" : "bg-transparent",
          className,
        )}
      >
        <textarea
          ref={bindFallback}
          aria-label={ariaLabel ?? "editable markdown"}
          data-testid="lazy-markdown-editor-fallback"
          data-native-markdown-draft=""
          data-placeholder={placeholder ?? ""}
          value={value}
          placeholder={placeholder}
          readOnly={readOnly}
          rows={1}
          onPointerDown={() => {
            if (!readOnly) startLoading();
          }}
          onFocus={() => {
            focusedFallbackRef.current = true;
            if (!readOnly) startLoading();
          }}
          onBlur={(event) => {
            focusedFallbackRef.current = false;
            pendingFocusRef.current = false;
            if (stage && Editor && pendingUpgradeRef.current && !composingRef.current) {
              const shell = event.currentTarget.parentElement;
              if (shell) {
                stage.style.height = `${shell.getBoundingClientRect().height}px`;
                stage.style.overflow = "auto";
              }
              reveal();
            }
            onBlur?.();
          }}
          onCompositionStart={() => {
            composingRef.current = true;
          }}
          onCompositionEnd={() => {
            composingRef.current = false;
            if (pendingUpgradeRef.current && loadedEditor) {
              if (Editor) reveal();
              else applyLoadedEditor(loadedEditor);
            }
          }}
          onChange={event => changeDraft(event.target.value)}
          onPaste={handlePaste}
          onDragOver={handleDragOver}
          onDrop={handleDrop}
          onKeyDown={(event) => {
            if (readOnly) return;
            const textarea = event.currentTarget;
            const { selectionStart, selectionEnd } = textarea;
            // Resolve the same first @ match as the rich menu before Enter
            // can send a partial name. Use the active range, not lastIndexOf.
            const acceptMention = event.key === "Enter" && !event.shiftKey && !event.altKey && !event.metaKey && !event.ctrlKey;
            if ((acceptMention || event.key === "Escape") && restProps.mentions?.length
              && selectionStart === selectionEnd && dismissedMention.current !== selectionStart
              && !composingRef.current && !event.nativeEvent.isComposing && event.keyCode !== 229) {
              const match = findMentionMatch(textarea.value, selectionStart);
              if (match?.trigger === "mention") {
                const option = matchingMentions(restProps.mentions, match.query)[0];
                if (option) {
                  event.preventDefault();
                  event.stopPropagation();
                  if (event.key === "Escape") dismissedMention.current = selectionStart;
                  else {
                    textarea.setRangeText(`${mentionMarkdown(option)} `, match.atPos, match.endPos, "end");
                    changeDraft(textarea.value);
                  }
                  return;
                }
              }
            }
            if (onSubmit && isSubmitKeyEvent(event, submitKey, composingRef.current)) {
              event.preventDefault();
              event.stopPropagation();
              if (!queuePendingSubmit()) onSubmit();
              return;
            }
            // Lexical's plain-text plugin inserts a literal line break; list
            // continuation and indentation belong only to Markdown fields.
            if (restProps.plainText) return;
            const next = applyTextareaListKeyDown(
              {
                value,
                selectionStart: textarea.selectionStart ?? value.length,
                selectionEnd: textarea.selectionEnd ?? value.length,
              },
              {
                key: event.key,
                shiftKey: event.shiftKey,
                metaKey: event.metaKey,
                ctrlKey: event.ctrlKey,
                altKey: event.altKey,
                isComposing: composingRef.current || event.nativeEvent.isComposing,
                keyCode: event.keyCode,
              },
              { submitKey },
            );
            if (!next) return;
            event.preventDefault();
            onChange(next.value);
            requestAnimationFrame(() => {
              if (fallbackRef.current) {
                fallbackRef.current.setSelectionRange(next.selectionStart, next.selectionEnd);
              }
            });
          }}
          className={cn(
            "block w-full resize-none border-0 bg-transparent text-foreground placeholder:text-muted-foreground outline-none",
            "field-sizing-content paperclip-mdxeditor-content",
            bordered ? "min-h-10 px-2.5 py-1.5" : "p-0!",
            contentClassName,
          )}
        />
        {uploadErrorNotice}
      </div>
    );
    if (!stage) return rich ?? fallback;
    return (
      <>
        {staging && fallback}
        <div ref={slotRef} className="contents" />
        {rich && createPortal(rich, stage)}
      </>
    );
  },
);
