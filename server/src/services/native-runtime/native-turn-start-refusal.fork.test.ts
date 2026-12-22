import { describe, expect, it } from "vitest";
import { NativeTurnStartRefusedError } from "../../vendor/paperclip-runner/index.js";
import { continuesAutomatically, isPersonOwnedFailureCode } from "../continuation-cause.js";
import { nativeSessionFailureDisposition, nativeSessionFailureSourceCode } from "./native-session-executor.js";
import { NATIVE_TURN_START_REFUSED, nativeTurnStartRefusalMessage } from "./native-turn-start-refusal.js";

const PLAN = /^This agent can't work in Plan mode\. No agent work started/;
const mode = (requested: "default" | "plan") => new NativeTurnStartRefusedError("collaboration_mode_mismatch", { kind: "collaboration_mode", requested });

describe("a start that can never succeed as asked", () => {
  it.each([
    ["the session's own refusal of the mode", mode("plan"), PLAN],
    ["the same refusal inside a wrapper", new Error("native_session_recovery_failed", { cause: mode("plan") }), PLAN],
    ["a refused return to the default mode", mode("default"), /^The agent's provider can't work in the mode this task asks for/],
    ["a per-turn setting the provider does not have", new NativeTurnStartRefusedError("x", { kind: "turn_reasoning" }), /can't change its reasoning for one message/],
    ["Codex without a plan preset", new Error("planning_mode_unsupported: installed Codex app-server did not expose a usable native plan collaboration mode (Error: plan preset is absent)"), PLAN],
    ["the Runner's Codex without a model", new Error("PRP command turn.start failed: {\"message\":\"planning_mode_unsupported: Codex reported no model for native plan collaboration mode\"}"), PLAN],
    ["the Pi driver's refusal, from the Runner", new Error("PRP command turn.start failed: {\"message\":\"Pi base supports default collaboration mode only; plan mode is unavailable\"}"), PLAN],
    ["planning with the computer's own login", new Error("preconfigured ACPX read-only execution is not supported; use isolated mode or native Codex"), PLAN],
  ])("%s is final and a person's to change", (_name, error, message) => {
    expect(nativeTurnStartRefusalMessage(error)).toMatch(message);
    const code = nativeSessionFailureSourceCode(error);
    expect(code).toBe(NATIVE_TURN_START_REFUSED);
    expect(nativeSessionFailureDisposition(1, new Date(), code)).toEqual({ phase: "terminal_failure", failureCode: code, nextAttemptAt: null });
    expect(isPersonOwnedFailureCode(code)).toBe(true);
    for (const contextSnapshot of [{}, { wakeReason: "issue_recovery_action_restored" }])
      expect(continuesAutomatically({ status: "failed", errorCode: code, retryOfRunId: null, scheduledRetryReason: null, contextSnapshot })).toBe(false);
  });

  it.each([
    ["a transport that failed while asking for the plan mode", "planning_mode_unsupported: installed Codex app-server did not expose a usable native plan collaboration mode (Error: PRP Codex transport is closed)", "planning_mode_unsupported"],
    ["a session that could plan but was opened in the other mode", "collaboration_mode_mismatch: requested plan, effective default", "native_session_interrupted"],
    ["an interrupted session", "collaboration transport lost", "native_session_interrupted"],
  ])("control: %s keeps its own recovery", (_name, message, code) => {
    expect(nativeTurnStartRefusalMessage(new Error(message))).toBeNull();
    expect(nativeSessionFailureSourceCode(new Error(message))).toBe(code);
    expect(nativeSessionFailureDisposition(1, new Date(), nativeSessionFailureSourceCode(new Error(message))).phase).toBe("retryable_failure");
  });
});
