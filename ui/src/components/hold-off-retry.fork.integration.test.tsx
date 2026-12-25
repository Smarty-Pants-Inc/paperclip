// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { TaskInterruptionPresentation } from "@paperclipai/shared";
import { readApiJson } from "../api/response";
import { brokeOffTwice, HOLD_OFF_WORDS, holdOffInEarlyAnswers, withHoldOffWords } from "../lib/hold-off-words.fork";
import { EARLY_CHAT_BOOTSTRAP_GLOBAL } from "../lib/issue-detail-preload-events";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { askBeforeRetry, RetryQuestion } from "./RetryQuestion.fork";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const SERVER = "The agent's turn failed again after Paperclip continued it automatically. The saved work is kept. Check the failed run, then Retry the task.";

describe("build 17: hold off instead of Retry", () => {
  it("the server's sentence is replaced where the server puts it, alone and inside a longer one", async () => {
    const answer = await readApiJson(new Response(JSON.stringify({ unblockDescriptor: { owner: "board", action: SERVER }, executionBlocker: { nextAction: `Stopped "here". ${SERVER} See the run.` },
      interruption: { retryWait: { message: SERVER } }, runs: [{ error: SERVER }], items: [{ whyNow: SERVER }], title: "Press Retry to continue.", count: 2, none: null })));
    expect(answer).toEqual({ unblockDescriptor: { owner: "board", action: HOLD_OFF_WORDS }, executionBlocker: { nextAction: `Stopped "here". ${HOLD_OFF_WORDS} See the run.` },
      interruption: { retryWait: { message: HOLD_OFF_WORDS } }, runs: [{ error: HOLD_OFF_WORDS }], items: [{ whyNow: HOLD_OFF_WORDS }], title: "Press Retry to continue.", count: 2, none: null });
  });

  // Opened in an editor and saved, changed words would be written back for good.
  it("what people and agents wrote stays word for word, also where it quotes the sentence", async () => {
    const quote = `The card says: "${SERVER}" Why?`;
    const written = { comments: [{ body: quote }, SERVER], document: { title: quote, content: { markdown: quote, error: quote }, body: SERVER }, issue: { title: SERVER, description: quote,
      plan: SERVER, comment: SERVER }, interruption: { body: quote, description: quote, content: quote, markdown: quote } };
    expect(await readApiJson(new Response(JSON.stringify(written)))).toEqual(written);
    const early = { [EARLY_CHAT_BOOTSTRAP_GLOBAL]: { promise: Promise.resolve(structuredClone(written)) } };
    holdOffInEarlyAnswers(early);
    expect(await early[EARLY_CHAT_BOOTSTRAP_GLOBAL].promise).toEqual(written);
  });

  it("an answer that a hard load asked for before the page's code ran has the words too", async () => {
    const early = { [EARLY_CHAT_BOOTSTRAP_GLOBAL]: { ref: "A-1", promise: Promise.resolve({ issue: { unblockDescriptor: { action: SERVER } } }) } };
    holdOffInEarlyAnswers(early);
    expect(await early[EARLY_CHAT_BOOTSTRAP_GLOBAL].promise).toEqual({ issue: { unblockDescriptor: { action: HOLD_OFF_WORDS } } });
  });

  let container: HTMLDivElement, root: ReturnType<typeof createRoot>;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(() => { act(() => root.unmount()); container.remove(); document.body.innerHTML = ""; });
  const presentation = (canRetry: boolean) => ({ state: "failed", responsibility: "system", canRetry, intentId: null, nextRetryAt: null, userAction: null,
    sourceRunIds: ["run-1"], observedRunId: "run-1" }) as unknown as TaskInterruptionPresentation;
  const blocker = { runId: "run-1", cause: "native_run_failed", nextAction: HOLD_OFF_WORDS, canRetry: true, canContinue: true } as never;

  it.each([true, false])("the task's notice shows the whole words and no other call to Retry (Retry allowed: %s)", canRetry => {
    act(() => root.render(<ExecutionBlockerNotice presentation={presentation(canRetry)} blocker={blocker} observedStatus="failed" canRetry={canRetry} onRetry={() => {}} />));
    expect(container.textContent).toContain(HOLD_OFF_WORDS);
    expect(container.textContent!.replace(HOLD_OFF_WORDS, "")).not.toMatch(/press retry|try again now/i);
  });

  it.each([true, false])("the card after a turn that broke off twice shows the words, not \"Press Retry\" (chat: %s)", chat => {
    const providerFailure = { schema: "paperclip.provider-failure.v1", provider: "openai", phase: "turn", category: "unknown", message: "The provider ended the turn.", retryability: "unknown" };
    const shown = (twice: boolean) => { act(() => root.render(<ExecutionBlockerNotice presentation={{ ...presentation(true), observedRunStatus: "failed", providerFailure } as never}
      observedStatus="failed" conversationMode={chat} nothingHeld brokeOffTwice={twice} canRetry onRetry={() => {}} />)); return container.textContent!; };
    expect(shown(false)).toContain("Press Retry to continue.");
    expect(shown(true)).toContain(HOLD_OFF_WORDS);
    expect(shown(true).replace(HOLD_OFF_WORDS, "")).not.toMatch(/press retry|try again now/i);
    expect(container.querySelector("[data-testid=task-execution-retry]"), "Retry stays").not.toBeNull();
  });

  it("only a turn that broke off twice is that case, never a start that fell while opening", () => {
    const task = (change: object) => withHoldOffWords({ status: "blocked", unblockDescriptor: { owner: "board", action: SERVER }, interruption: presentation(true), ...change } as never);
    expect(brokeOffTwice(task({}))).toBe(true);
    expect(brokeOffTwice(task({ unblockDescriptor: { owner: "board", action: "The run was stopped before it finished. Press Retry to start it again." } }))).toBe(false);
    expect(brokeOffTwice(task({ unblockDescriptor: null }))).toBe(false);
    expect(brokeOffTwice(task({ status: "in_progress" }))).toBe(false);
    expect(brokeOffTwice(task({ interruption: { ...presentation(true), providerFailure: { phase: "startup" } } }))).toBe(false);
    expect(brokeOffTwice(task({ interruption: { ...presentation(true), state: "retry_scheduled" } }))).toBe(false);
  });

  it("Retry acts only after the second yes, and not at all after Cancel", () => {
    const go = vi.fn(), cancel = vi.fn();
    act(() => root.render(<RetryQuestion />));
    const press = (name: string) => act(() => { [...document.querySelectorAll("button")].find(button => button.textContent === name)!.click(); });
    act(() => askBeforeRetry(go, cancel));
    expect(document.body.textContent).toContain("Retry can make your agent forget this conversation. Retry anyway?");
    expect(go).not.toHaveBeenCalled();
    press("Cancel");
    expect([go.mock.calls.length, cancel.mock.calls.length]).toEqual([0, 1]);
    act(() => askBeforeRetry(go, cancel));
    press("Retry");
    expect([go.mock.calls.length, cancel.mock.calls.length]).toEqual([1, 1]);
    expect(document.querySelector("[data-testid=retry-question]")).toBeNull();
  });
});
