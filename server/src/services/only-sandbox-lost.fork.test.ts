import { describe, expect, it } from "vitest";
import { NO_OTHER_ON_RECORD, onlySandboxLostText } from "./only-sandbox-lost.fork.js";

const RETRY = "Retry continues the task from the last saved version, of December 24, 2026 at 11:57 AM UTC, without those files.";
const evidence = (state: string, code: string, savedAt: string | null = "2026-12-24T11:57:00.000Z") => ({ onlySandboxLost: { sandbox: "mark", savedAt },
  systemRecovery: { state, failure: { evidenceFingerprint: "mark", cause: { label: "sandbox_absent", code } } } });

describe("what the page says of files whose sandbox the provider can't show", () => {
  it.each([
    [NO_OTHER_ON_RECORD, `Paperclip can't fetch the unsaved files from the previous run: the provider says that their sandbox no longer exists. ${RETRY}`],
    ["SEVERAL_AT_ONCE", `Paperclip can't fetch the unsaved files from the previous run: the provider says that their sandbox no longer exists, and that several others went at the same time. ${RETRY}`],
    ["LIST_GAVE_NO_ANSWER", `Paperclip can't fetch the unsaved files from the previous run: the provider doesn't say whether the sandbox still exists. ${RETRY}`],
    ["KEY_SEES_NO_OTHER", "Paperclip can't fetch the unsaved files from the previous run: Paperclip's access to the provider finds none of this environment's sandboxes, so the access is probably at fault, "
      + `not your files. If you can, have it checked before a Retry. ${RETRY}`],
  ])("names the doubt once the two hours are over: %s", (code, text) => {
    expect(onlySandboxLostText(evidence("exhausted", code))).toBe(text);
    // Before that only the one that nobody but a person can settle.
    expect(onlySandboxLostText(evidence("scheduled", code))).toBe(code === NO_OTHER_ON_RECORD ? text : null);
  });

  it("says that the task starts again when nothing was saved, and only when the two hours are over", () => {
    expect(onlySandboxLostText(evidence("exhausted", NO_OTHER_ON_RECORD, null))).toMatch(/no longer exists\. Retry starts the task again from its original files, without those: nothing was saved before\.$/);
    expect(onlySandboxLostText(evidence("scheduled", NO_OTHER_ON_RECORD, null))).toBeNull();
  });

  it("says nothing of another fault", () => {
    expect(onlySandboxLostText(evidence("exhausted", "STILL_LISTED"))).toBeNull();
    expect(onlySandboxLostText({ ...evidence("exhausted", NO_OTHER_ON_RECORD), onlySandboxLost: undefined })).toBeNull();
  });
});
