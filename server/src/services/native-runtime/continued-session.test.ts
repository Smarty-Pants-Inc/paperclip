import { expect, it } from "vitest";
import { sessionCannotContinue } from "./continued-session.js";

it("recognizes only an unrecoverable session's code or retained-binding refusal", () => {
  expect(sessionCannotContinue({ errorCode: "native_provider_state_incompatible" })).toBe(true);
  expect(sessionCannotContinue({ error: "native_controller_recovery_missing_evidence:retained_sandbox_binding" })).toBe(true);
  expect(sessionCannotContinue({ error: "native_session_interrupted: x; exact checkpoint resume refused: native_controller_recovery_missing_evidence:retained_sandbox_binding",
    resultJson: { nativeExactResumeRefusal: { refusal: "native_controller_recovery_missing_evidence:retained_sandbox_binding" } } })).toBe(true);
  expect(sessionCannotContinue({ errorCode: "adapter_failed", error: "ordinary provider failure" })).toBe(false);
  expect(sessionCannotContinue({ errorCode: "adapter_failed", error: "expected native_controller_recovery_missing_evidence:retained_sandbox_binding" })).toBe(false);
});
// Pure classifier regression: current refusal precedence and exact tokens have no cheaper isolated proof.
