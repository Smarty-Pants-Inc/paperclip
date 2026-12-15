import { describe, expect, it } from "vitest";
import { resolveCompletionContinuation } from "../drivers/completion-continuation.js";
import {
  isPrpCompletionWaitRefusal,
  PRP_RESPONSE_WAKE_WITHOUT_WAIT_REFUSAL,
  PRP_RESULT_ALREADY_ACCEPTED_MESSAGE,
} from "./completion-result.js";

describe("which refused completion reports mean the task could not hold a wait", () => {
  it("counts the contract's two wait refusals, including the Runner's own, and nothing else", async () => {
    const runnerRefusal = await resolveCompletionContinuation({ reportedWorkDisposition: "yielded" }, "run", async () => ({}))
      .then(() => "", (error: Error) => error.message);
    expect(isPrpCompletionWaitRefusal(runnerRefusal)).toBe(true);
    expect(isPrpCompletionWaitRefusal(PRP_RESPONSE_WAKE_WITHOUT_WAIT_REFUSAL)).toBe(true);
    for (const other of ["Invalid semantic result.", PRP_RESULT_ALREADY_ACCEPTED_MESSAGE,
      "Review-only runs cannot yield to a task monitor; resolve the assigned review or report its blocker.",
      "The turn ended while checking completion. The result was not accepted."])
      expect(isPrpCompletionWaitRefusal(other)).toBe(false);
  });
});
