// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HOLD_OFF_WORDS } from "../lib/hold-off-words.fork";
import { DECLINED, WAIT_BEFORE_WRITING, WRITE_INSTEAD, WRITE_TO_GO_ON, stopCard17 } from "../lib/stop-card-17.fork";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { READING_TIME_MS, StopCardOfTask17, WaitBeforeWriting17 } from "./StopCard17.fork";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const RECOVERED = "Saved work recovered. Retry continues from it.", CRASHED = "native_provider_process_crashed", GAVE_UP = "native_continuation_requires_reconciliation";
const refusal = { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request", providerCode: "provider_policy_refusal", message: "Provider declined this request.", retryability: "requires_action" };

/** The values are those that a server of build 17 gave after each of these stops. */
describe("build 17: the card after each stop", () => {
  let container: HTMLDivElement, root: ReturnType<typeof createRoot>;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(() => { act(() => root.unmount()); container.remove(); });
  const show = (interruption: object, errorCode: string, more: object = {}) => {
    act(() => root.render(<ExecutionBlockerNotice presentation={{ responsibility: "system", state: "failed", canRetry: true, intentId: null, nextRetryAt: null, userAction: null, sourceRunIds: ["run-1"], observedRunId: "run-1", ...interruption } as never}
      blocker={{ runId: "run-1", cause: GAVE_UP, nextAction: RECOVERED, canRetry: true, canContinue: true, workspaceRepairRequired: true } as never} observedStatus="failed" observedErrorCode={errorCode} canRetry onRetry={onRetry} {...more} />));
    return container.textContent!;
  };
  const onRetry = vi.fn(), button = () => container.querySelector<HTMLButtonElement>("[data-testid=task-execution-retry]");

  it.each([true, false])("the opening has just fallen, or the restart is on record: it asks her to wait, above the message box and not on the card (chat: %s)", conversationMode => {
    // One fall, second by second, as a server of build 17 told it: from the third answer on it offers a Retry, until its own restart.
    for (const moment of [{ state: "working", canRetry: false, recoveryStep: "checking_previous_run" }, { state: "working", canRetry: false }, { state: "failed", canRetry: true },
      { state: "failed", canRetry: false, retryWait: { reason: "workspace_repair_required", message: "Retry is waiting for Paperclip to recover the saved files. Your message is saved." } }]) {
      expect(show(moment, CRASHED, { conversationMode, taskStatus: "in_progress" })).toBe("");
      expect(stopCard17({ taskStatus: "in_progress", presentation: { responsibility: "system", ...moment } as never, errorCode: CRASHED })).toEqual({ kind: "wait", words: WAIT_BEFORE_WRITING });
    }
  });

  it("'Please wait' stands at once, long enough to be read, then only while it is true, and never on another task", () => {
    vi.useFakeTimers();
    const at = (taskId: string, now: boolean | "retry") => { act(() => root.render(<StopCardOfTask17.Provider value={{ taskId, kind: now === true ? "wait" : now || null }}><WaitBeforeWriting17 /></StopCardOfTask17.Provider>)); return container.textContent; };
    const later = (ms: number) => { act(() => { vi.advanceTimersByTime(ms); }); return container.textContent; };
    expect(at("a", false)).toBe("");
    expect(at("a", true)).toBe(WAIT_BEFORE_WRITING);
    expect(at("a", false)).toBe(WAIT_BEFORE_WRITING); // over after a moment
    expect(later(READING_TIME_MS - 1)).toBe(WAIT_BEFORE_WRITING);
    expect(later(1)).toBe("");
    expect(at("a", true)).toBe(WAIT_BEFORE_WRITING);
    expect(later(60_000)).toBe(WAIT_BEFORE_WRITING); // still true
    expect(at("a", false)).toBe("");
    at("a", true);
    expect(at("a", "retry")).toBe(""); // the server has given up meanwhile: never two contrary sentences
    at("a", true);
    expect(at("b", false)).toBe("");
    vi.useRealTimers();
  });

  it("the sandbox's stop is not confirmed: nothing is promised, the server's words stay", () => {
    expect(show({ state: "retry_scheduled", canRetry: false, nextRetryAt: "2099-01-01T00:00:00.000Z" }, CRASHED, { taskStatus: "in_progress", blocker: { nextAction: "Recovering saved work…", workspaceRepairRequired: true } })).toContain("Recovering saved work…");
  });

  it.each([CRASHED, "native_checkpoint_resume_refused", GAVE_UP])("the server has given up (%s): it asks for a message, and Retry stays", errorCode => {
    for (const taskStatus of ["blocked", "todo"]) expect(show({}, errorCode, { taskStatus })).toBe(`${WRITE_INSTEAD}Retry`);
    act(() => button()!.click());
    expect(onRetry).toHaveBeenCalledOnce();
    onRetry.mockClear();
  });

  it.each([CRASHED, "native_checkpoint_resume_refused"])("a blocked task has been given up (%s), also in the second in which the server still says it works: Retry is grey until the server takes it", errorCode => {
    for (const moment of [{ state: "working", canRetry: false }, { state: "failed", canRetry: false }]) {
      expect(show(moment, errorCode, { taskStatus: "blocked" })).toBe(`${WRITE_INSTEAD}Retry`);
      expect(button()!.disabled).toBe(true);
    }
    show({}, errorCode, { taskStatus: "blocked" });
    expect(button()!.disabled).toBe(false);
  });

  it("the next try is an hour off and will meet the same refusal: it asks for a message", () => {
    expect(show({ state: "retry_scheduled", canRetry: false, retryScheduledReason: "hourly_backoff", nextRetryAt: "2099-01-01T00:00:00.000Z" }, GAVE_UP)).toBe(WRITE_TO_GO_ON);
  });

  it.each([1, 2])("a refusal by the provider, %s in a row: no Retry, and nothing asks to send it again", times => {
    expect(show({ canRetry: times === 2, providerFailure: refusal }, "adapter_failed", { blocker: null, nothingHeld: true, brokeOffTwice: times === 2 })).toBe(DECLINED);
    expect(show({ canRetry: times === 2 }, "adapter_failed", { blocker: null, nothingHeld: true, brokeOffTwice: times === 2, observedResultJson: { providerFailure: refusal } })).toBe(DECLINED);
    expect(button()).toBeNull();
  });

  it("two broken turns, a run at work and a Retry just pressed stay as they were", () => {
    expect(show({}, "adapter_failed", { blocker: null, nothingHeld: true, brokeOffTwice: true })).toBe(`${HOLD_OFF_WORDS}Retry`);
    expect(show({ state: "working", canRetry: false }, "", { blocker: null, observedStatus: "running", observedErrorCode: null })).toBe("");
    expect(show({}, CRASHED, { optimistic: true })).not.toContain(WRITE_INSTEAD);
  });
});
