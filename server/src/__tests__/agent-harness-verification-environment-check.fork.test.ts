import { describe, expect, it } from "vitest";
import type { AdapterEnvironmentTestResult } from "@paperclipai/adapter-utils";
import { assertHarnessTestPassed } from "../services/agent-harness-verification.js";

// Fork: a retryable failed check makes the test environment unavailable; keep which check it was.
describe("harness verification keeps the environment check", () => {
  const result = (checks: AdapterEnvironmentTestResult["checks"]): AdapterEnvironmentTestResult => ({
    adapterType: "test", status: "fail", testedAt: new Date().toISOString(), checks,
  });

  it("keeps the code of the first retryable error check, never its message", () => {
    const failed = result([
      { code: "probe_warning", level: "warn", message: "private provider warning", retryable: true },
      { code: "opencode_cwd_invalid", level: "error", message: "private provider output", retryable: true },
      { code: "opencode_command_unresolvable", level: "error", message: "second check", retryable: true },
    ]);
    let thrown: unknown;
    try { assertHarnessTestPassed(failed); } catch (error) { thrown = error; }
    expect(thrown).toMatchObject({ code: "test_environment_unavailable", environmentCheck: "opencode_cwd_invalid" });
    expect(JSON.stringify(thrown)).not.toContain("private provider");
  });

  it("keeps no environment check for a configuration failure", () => {
    let thrown: unknown;
    try { assertHarnessTestPassed(result([{ code: "opencode_command_unresolvable", level: "error", message: "x" }])); }
    catch (error) { thrown = error; }
    expect(thrown).toMatchObject({ code: "harness_command_unavailable" });
    expect(thrown).not.toHaveProperty("environmentCheck");
  });
});
