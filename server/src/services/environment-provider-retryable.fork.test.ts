// Fork-only guards (Smarty-Pants-Inc/paperclip). Re-homed from the fork's
// environment-provider-unavailable-error.test.ts when the upstream merge took
// upstream's file byte for byte. Keep upstream's test file untouched.
//
// Guards:
// - A provider's opt-in retryable hint is read only from the validated acquire
//   envelope, never message text.
// - A definite 403 refusal stays non-retryable even when the provider sets
//   retryable true.
// - A validated retryable refusal before provider work is retried boundedly;
//   false and absent hints are not.
import { describe, expect, it } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import {
  readTransientEnvironmentProviderFailure,
  readTransientLeaseAcquisitionFailure,
} from "./environment-provider-unavailable-error.js";

describe("provider-marked retryable lease refusals (fork)", () => {
  it("reads a provider's opt-in retryable hint only from the validated acquire envelope", () => {
    const retryable = new JsonRpcCallError({ code: -32000, message: "creator_logins_box_refused (reason: not_waitable)",
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { retryable: true, retryAfterMs: 30_000 } } });
    expect(readTransientEnvironmentProviderFailure(retryable)).toEqual({ retryable: true, retryAfterMs: 30_000 });
    const falseHint = new JsonRpcCallError({ code: -32000, message: "private",
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { retryable: false } } });
    expect(readTransientEnvironmentProviderFailure(falseHint)).toBeNull();
    const messageOnly = new JsonRpcCallError({ code: -32000, message: "retryable: true creator_logins_box_refused (reason: not_waitable)" });
    expect(readTransientEnvironmentProviderFailure(messageOnly)).toBeNull();
  });

  it("keeps a definite 403 refusal non-retryable even when the provider sets retryable true", () => {
    const refused = new JsonRpcCallError({ code: -32000, message: "forbidden",
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 403, retryable: true } } });
    expect(readTransientEnvironmentProviderFailure(refused)).toBeNull();
    expect(readTransientLeaseAcquisitionFailure(refused, { id: "run-1", companyId: "company-1" })).toBeNull();
  });

  it("retries a validated provider retryable refusal before provider work", () => {
    const run = { id: "run-1", companyId: "company-1" };
    const retryable = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
      message: "creator_logins_box_refused (reason: not_waitable)",
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { retryable: true, retryAfterMs: 30_000 } } });
    expect(readTransientLeaseAcquisitionFailure(new Error("lease", { cause: retryable }), run))
      .toEqual({ retryable: true, retryAfterMs: 30_000 });
  });

  it("keeps absent and false retryable hints non-retryable", () => {
    const run = { id: "run-1", companyId: "company-1" };
    const absent = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
      message: "creator_logins_box_refused (reason: not_waitable)" });
    const falseHint = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
      message: "creator_logins_box_refused (reason: not_waitable)",
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { retryable: false } } });
    expect(readTransientLeaseAcquisitionFailure(absent, run)).toBeNull();
    expect(readTransientLeaseAcquisitionFailure(falseHint, run)).toBeNull();
  });
});
