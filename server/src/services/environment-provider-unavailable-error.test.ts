import { describe, expect, it } from "vitest";
import { environmentAcquireErrorData, environmentResumeErrorData, isRetryableEnvironmentErrorCode, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, readEnvironmentAcquisitionDiagnostic } from "@paperclipai/plugin-sdk";
import { captureEnvironmentAcquisitionDiagnostic } from "./environment-acquisition-diagnostics.js";
import {
  ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_MAX_MS,
  EnvironmentProviderUnavailableError,
  findEnvironmentProviderUnavailableError,
  readProviderUnavailableWindow,
  readTransientEnvironmentProviderFailure,
  readTransientLeaseAcquisitionFailure,
  readTransientSandboxCreationRefusal,
} from "./environment-provider-unavailable-error.js";

function withStatus(status: number, key: "status" | "statusCode" = "status") {
  return Object.assign(new Error("provider refused"), { [key]: status });
}

describe("readTransientEnvironmentProviderFailure", () => {
  it.each([408, 425, 429, 500, 502, 503, 504, 520, 524, 529, 599])("treats HTTP %i as transient", (status) => {
    expect(readTransientEnvironmentProviderFailure(withStatus(status))).toEqual({ httpStatus: status });
  });

  it("reads statusCode as well as status", () => {
    expect(readTransientEnvironmentProviderFailure(withStatus(503, "statusCode"))).toEqual({ httpStatus: 503 });
  });

  it.each(["ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "EPIPE", "EAI_AGAIN", "ENETUNREACH",
    "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_SOCKET", "CONNECTION_FAILED"])("treats errno %s as transient", (code) => {
    expect(readTransientEnvironmentProviderFailure(Object.assign(new Error("closed"), { code })))
      .toEqual({ errorCode: code });
  });

  it.each(["ENOTFOUND", "ABORT_ERR", "EACCES"])("does not retry errno %s", (code) => {
    expect(readTransientEnvironmentProviderFailure(Object.assign(new Error("x"), { code }))).toBeNull();
  });

  it.each([
    ["ENOTFOUND", false, true],
    ["EAI_AGAIN", true, true],
    ["ABORT_ERR", false, false],
    ["EACCES", false, false],
  ] as const)("scopes errno %s: first acquisition %s, reattach to a reached host %s", (code, acquisition, reattach) => {
    expect(isRetryableEnvironmentErrorCode(code)).toBe(acquisition);
    expect(isRetryableEnvironmentErrorCode(code, "first_acquisition")).toBe(acquisition);
    expect(isRetryableEnvironmentErrorCode(code, "known_host")).toBe(reattach);
  });

  it.each([400, 401, 403, 404, 409, 422, 501, 505])("does not retry HTTP %i", (status) => {
    expect(readTransientEnvironmentProviderFailure(withStatus(status))).toBeNull();
  });

  it("finds transient evidence on a wrapped cause", () => {
    const wrapped = new Error("outer", { cause: new Error("middle", { cause: withStatus(502) }) });
    expect(readTransientEnvironmentProviderFailure(wrapped)).toEqual({ httpStatus: 502 });
  });

  it("stops at a definite non-transient status instead of reading deeper causes", () => {
    const outer = Object.assign(new Error("bad request", { cause: withStatus(503) }), { status: 400 });
    expect(readTransientEnvironmentProviderFailure(outer)).toBeNull();
  });

  it("reads the validated plugin RPC envelope", () => {
    const rpcError = Object.assign(new Error("rpc failed"), {
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 429 } },
    });
    expect(readTransientEnvironmentProviderFailure(rpcError)).toEqual({ httpStatus: 429 });
  });

  const stagingLeaseTimeout = (diagnostic: { phase: string; elapsedMs: number; budgetMs: number; providerState?: string }) =>
    Object.assign(new Error("Daytona lease acquisition timed out; allocation cleanup is pending"), {
      data: { schema: "paperclip/environment-creation-cleanup/v1",
        cleanup: { providerLeaseId: "paperclip-create-05f81d77", companyId: "company", environmentId: "environment",
          runId: "f41857b6", attemptId: "05f81d77", accountFingerprint: "a".repeat(64),
          labels: { "paperclip-provider": "daytona", "paperclip-create-attempt": "05f81d77" } },
        acquisitionDiagnostic: diagnostic },
    });

  it("treats an acquisition that reached its deadline as transient", () => {
    const timeout = stagingLeaseTimeout({ phase: "create", elapsedMs: 300_004, budgetMs: 300_000, providerState: "creating" });
    expect(readTransientEnvironmentProviderFailure(new Error("outer", { cause: timeout }))).toEqual({ acquisitionTimedOut: true });
  });

  it("does not retry an acquisition whose first failure came before its deadline", () => {
    expect(readTransientEnvironmentProviderFailure(stagingLeaseTimeout({ phase: "workspace", elapsedMs: 100, budgetMs: 300_000 }))).toBeNull();
  });

  it("never parses message text", () => {
    expect(readTransientEnvironmentProviderFailure(new Error("HTTP 502 Bad Gateway ECONNRESET"))).toBeNull();
  });
});

describe("EnvironmentProviderUnavailableError", () => {
  it.each([
    [{ httpStatus: 429 }, "rate_limit"],
    [{ httpStatus: 408 }, "timeout"],
    [{ httpStatus: 504 }, "timeout"],
    [{ errorCode: "ETIMEDOUT" }, "timeout"],
    [{ httpStatus: 502 }, "overloaded"],
    [{ errorCode: "ECONNRESET" }, "overloaded"],
  ] as const)("classifies %o as %s", (evidence, category) => {
    const error = new EnvironmentProviderUnavailableError({
      environmentName: "env", driver: "daytona", evidence, cause: null,
    });
    expect(error.providerFailure.category).toBe(category);
    expect(error.providerFailure.retryability).toBe("transient");
  });

  it("names an acquisition timeout in plain words", () => {
    const error = new EnvironmentProviderUnavailableError({
      environmentName: "Paperclip Sandbox", driver: "sandbox", evidence: { acquisitionTimedOut: true }, cause: null,
    });
    expect(error.providerFailure).toMatchObject({ category: "timeout", retryability: "transient", phase: "startup" });
    expect(error.providerFailure.message).toContain("did not finish starting");
    expect(error.providerFailure.message).not.toMatch(/ETIMEDOUT|undefined/);
  });

  it("falls back to a generic provider label for an unsafe driver key", () => {
    const error = new EnvironmentProviderUnavailableError({
      environmentName: "env", driver: "bad driver <x>", evidence: { httpStatus: 502 }, cause: null,
    });
    expect(error.providerFailure.provider).toBe("environment");
  });

  it("is found through wrapper causes", () => {
    const inner = new EnvironmentProviderUnavailableError({
      environmentName: "env", driver: "ssh", evidence: { errorCode: "ECONNREFUSED" }, cause: null,
    });
    expect(findEnvironmentProviderUnavailableError(new Error("outer", { cause: inner }))).toBe(inner);
    expect(findEnvironmentProviderUnavailableError(new Error("plain"))).toBeNull();
  });
});

describe("readTransientLeaseAcquisitionFailure", () => {
  const run = { id: "run-1", companyId: "company-1" };
  const creationFailure = (elapsedMs: number, runId = run.id) => {
    const error = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
      message: "Daytona lease acquisition timed out; allocation cleanup is pending",
      data: { schema: "paperclip/environment-creation-cleanup/v1",
        cleanup: { providerLeaseId: "paperclip-create-1", companyId: run.companyId, environmentId: "env-1", runId,
          attemptId: "attempt-1", accountFingerprint: "a".repeat(64), labels: {} },
        acquisitionDiagnostic: { phase: "create", elapsedMs, budgetMs: 300_000 } } });
    captureEnvironmentAcquisitionDiagnostic(error, { companyId: run.companyId, environmentId: "env-1", runId },
      readEnvironmentAcquisitionDiagnostic(error));
    return error;
  };

  it("keeps the provider's transient status", () => {
    expect(readTransientLeaseAcquisitionFailure(withStatus(503), run)).toEqual({ httpStatus: 503 });
  });

  it("retries a creation that hit the acquisition deadline", () => {
    expect(readTransientLeaseAcquisitionFailure(new Error("wrapped", { cause: creationFailure(300_000) }), run))
      .toEqual({ acquisitionTimedOut: true });
  });

  it("retries a provisional creation that did not finish", () => {
    expect(readTransientLeaseAcquisitionFailure(creationFailure(12_000), run)).toEqual({ reason: "acquisition_incomplete" });
  });

  it("retries a sandbox the provider could not start and already removed", () => {
    const error = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
      message: "Daytona could not start the sandbox; it was removed.",
      data: { schema: "paperclip/environment-acquire-error/v1",
        acquisitionDiagnostic: { phase: "create", elapsedMs: 38_000, budgetMs: 90_000, providerState: "error" } } });
    captureEnvironmentAcquisitionDiagnostic(error, { companyId: run.companyId, environmentId: "env-1", runId: run.id },
      readEnvironmentAcquisitionDiagnostic(error));
    expect(readTransientLeaseAcquisitionFailure(new Error("lease", { cause: error }), run)).toEqual({ reason: "provider_start_failed" });
    const unavailable = new EnvironmentProviderUnavailableError({ environmentName: "Daytona warm", driver: "sandbox",
      evidence: { reason: "provider_start_failed" }, cause: error });
    expect(unavailable.providerFailure).toMatchObject({ retryability: "transient", providerCode: "provider_start_failed" });
    expect(unavailable.message).toContain("the provider could not start the sandbox");
  });

  it.each(["creating", "pending_build", "building_snapshot", "pulling_snapshot", "starting", "other", "absent"] as const)(
    "retries a removed sandbox whose creation failed in state %s",
    (providerState) => {
      const error = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
        message: "Daytona could not start the sandbox; it was removed.",
        data: { schema: "paperclip/environment-acquire-error/v1",
          acquisitionDiagnostic: { phase: "create", elapsedMs: 12_000, budgetMs: 90_000, providerState } } });
      captureEnvironmentAcquisitionDiagnostic(error, { companyId: run.companyId, environmentId: "env-1", runId: run.id },
        readEnvironmentAcquisitionDiagnostic(error));
      expect(readTransientLeaseAcquisitionFailure(new Error("lease", { cause: error }), run)).toEqual({ reason: "acquisition_incomplete" });
    },
  );

  it("names a later-step failure an unfinished acquisition, not a start failure", () => {
    const error = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "x",
      data: { schema: "paperclip/environment-acquire-error/v1",
        acquisitionDiagnostic: { phase: "shell", elapsedMs: 38_000, budgetMs: 90_000, providerState: "error" } } });
    captureEnvironmentAcquisitionDiagnostic(error, { companyId: run.companyId, environmentId: "env-1", runId: run.id },
      readEnvironmentAcquisitionDiagnostic(error));
    expect(readTransientLeaseAcquisitionFailure(error, run)).toEqual({ reason: "acquisition_incomplete" });
  });

  it("does not retry a removed sandbox whose step was never recorded for this run", () => {
    const error = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "x",
      data: { schema: "paperclip/environment-acquire-error/v1",
        acquisitionDiagnostic: { phase: "create", elapsedMs: 38_000, budgetMs: 90_000, providerState: "error" } } });
    expect(readTransientLeaseAcquisitionFailure(error, run)).toBeNull();
  });

  it("ignores an unfinished-creation diagnostic recorded for another run", () => {
    expect(readTransientLeaseAcquisitionFailure(creationFailure(12_000, "run-2"), run)).toBeNull();
  });

  it("retries a plugin RPC deadline", () => {
    const timeout = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.TIMEOUT, message: "RPC call timed out" });
    expect(readTransientLeaseAcquisitionFailure(timeout, run)).toEqual({ acquisitionTimedOut: true });
  });

  const pg = (code: string) => Object.assign(new Error("database error"), { name: "PostgresError", code });
  it.each([
    ["a terminated connection", pg("57P01")],
    ["a connection failure", pg("08006")],
    ["too many connections", pg("53300")],
    ["a lock timeout", pg("55P03")],
    ["a closed connection", Object.assign(new Error("closed"), { code: "CONNECTION_CLOSED" })],
    ["a Drizzle wrapper around a statement timeout", new Error("Failed query: select 1\nparams: ", { cause: pg("57014") })],
  ])("retries %s while recording the lease", (_label, cause) => {
    expect(readTransientLeaseAcquisitionFailure(new Error("lease", { cause }), run)).toEqual({ reason: "database_error" });
  });

  it.each([
    ["a unique violation", pg("23505")],
    ["an undefined column", pg("42703")],
    ["a Drizzle wrapper around a syntax error", new Error("Failed query: select\nparams: ", { cause: pg("42601") })],
    ["a bare Drizzle wrapper", new Error("Failed query: select 1\nparams: ")],
    ["an errno that looks like a SQLSTATE", Object.assign(new Error("x"), { code: "EPERM" })],
  ])("does not retry %s", (_label, cause) => {
    expect(readTransientLeaseAcquisitionFailure(new Error("lease", { cause }), run)).toBeNull();
  });

  it("does not retry a definite non-transient status, even with other evidence", () => {
    const refused = Object.assign(new Error("unauthorized", { cause: creationFailure(300_000) }), { status: 401 });
    expect(readTransientLeaseAcquisitionFailure(refused, run)).toBeNull();
  });

  it("retries a provider connection failure reported across the worker RPC", () => {
    const rpcError = new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "read EADDRNOTAVAIL",
      data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { errorCode: "CONNECTION_FAILED" } } });
    expect(readTransientLeaseAcquisitionFailure(new Error("lease", { cause: rpcError }), run))
      .toEqual({ errorCode: "CONNECTION_FAILED" });
  });

  it("does not retry an error without structured evidence", () => {
    expect(readTransientLeaseAcquisitionFailure(new Error("Daytona lease acquisition timed out"), run)).toBeNull();
  });

  it("names the reason in the board-facing failure", () => {
    const error = new EnvironmentProviderUnavailableError({ environmentName: "Sandbox", driver: "daytona",
      evidence: { reason: "database_error" }, cause: null });
    expect(error.providerFailure).toMatchObject({ category: "overloaded", providerCode: "database_error" });
    expect(error.message).toContain("a database query failed while recording the lease");
  });
});

describe("a provider that names when it starts sandboxes again", () => {
  const nowMs = Date.parse("2026-12-05T15:00:00.000Z");
  const until = "2026-12-05T15:20:00.000Z";
  // The worker-side envelope for a refused resume, exactly as the SDK builds it.
  const resumeRefusal = (fields: Record<string, unknown>) => new JsonRpcCallError({ code: -32000, message: "resume refused",
    data: environmentResumeErrorData(Object.assign(new Error("private"), fields)) });

  it("reads the time from a refused resume, through wrappers", () => {
    expect(readProviderUnavailableWindow(resumeRefusal({ status: 429, unavailableUntil: until }), nowMs))
      .toEqual({ httpStatus: 429, unavailableUntil: until });
    expect(readProviderUnavailableWindow(new Error("wrapped", { cause: resumeRefusal({ unavailableUntil: until }) }), nowMs))
      .toEqual({ unavailableUntil: until });
  });

  it.each([
    ["a refusal with no time", { status: 429 }],
    ["a time that has passed", { status: 429, unavailableUntil: "2026-12-05T14:59:59.000Z" }],
    ["a time that is not an ISO instant", { status: 429, unavailableUntil: "in 20 minutes" }],
    ["an access refusal", { status: 403, unavailableUntil: until }],
    ["a missing sandbox", { status: 404, unavailableUntil: until }],
  ])("keeps the existing classification for %s", (_label, fields) => {
    expect(readProviderUnavailableWindow(resumeRefusal(fields), nowMs)).toBeNull();
  });

  it("ignores a time outside the validated resume envelope", () => {
    expect(readProviderUnavailableWindow(Object.assign(new Error("x"), { status: 429, unavailableUntil: until }), nowMs)).toBeNull();
    expect(readProviderUnavailableWindow(new JsonRpcCallError({ code: -32000, message: `paused until ${until}` }), nowMs)).toBeNull();
  });

  it("bounds a far or wrong time to the horizon", () => {
    expect(readProviderUnavailableWindow(resumeRefusal({ status: 429, unavailableUntil: "2099-01-01T00:00:00.000Z" }), nowMs))
      .toEqual({ httpStatus: 429, unavailableUntil: new Date(nowMs + ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_MAX_MS).toISOString() });
  });

  it("keeps the time on a refused create", () => {
    const ahead = new Date(Date.now() + 20 * 60_000).toISOString();
    const create = new JsonRpcCallError({ code: -32000, message: "create refused",
      data: environmentAcquireErrorData(new Error("create failed", { cause: Object.assign(new Error("private"), { status: 429, unavailableUntil: ahead }) })) });
    expect(readTransientEnvironmentProviderFailure(create)).toEqual({ httpStatus: 429, unavailableUntil: ahead });
  });

  it("treats a refused create that names a time but no status as unavailable until then", () => {
    const ahead = new Date(Date.now() + 20 * 60_000).toISOString();
    const held = (fields: Record<string, unknown>) => new JsonRpcCallError({ code: -32000, message: "create refused",
      data: environmentAcquireErrorData(Object.assign(new Error("private"), fields)) });
    expect(readTransientEnvironmentProviderFailure(held({ code: "start_held", unavailableUntil: ahead }))).toEqual({ unavailableUntil: ahead });
    // A definite refusal keeps its classification, and a time that has passed is no evidence.
    expect(readTransientEnvironmentProviderFailure(held({ status: 403, unavailableUntil: ahead }))).toBeNull();
    expect(readTransientEnvironmentProviderFailure(held({ unavailableUntil: new Date(Date.now() - 1000).toISOString() }))).toBeNull();
    expect(new EnvironmentProviderUnavailableError({ environmentId: "env-1", environmentName: "Boat", driver: "sandbox",
      evidence: { unavailableUntil: ahead }, cause: new Error("x") }).message)
      .toBe(`Environment provider for "Boat" starts no sandbox before ${ahead}.`);
  });

  it("tells the person when the task continues, and never names the 30-minute Retry", () => {
    const error = new EnvironmentProviderUnavailableError({ environmentId: "env-1", environmentName: "Boat", driver: "sandbox",
      evidence: { httpStatus: 429, unavailableUntil: until }, cause: new Error("x") });
    expect(error).toMatchObject({ code: "environment_provider_unavailable", unavailableUntil: until });
    expect(error.providerFailure).toMatchObject({ category: "rate_limit", httpStatus: 429, retryability: "transient", retryAt: until,
      message: `The provider for "Boat" starts no sandbox before ${until} (HTTP 429). No agent work had started. Paperclip continues this task automatically at that time.` });
    expect(new EnvironmentProviderUnavailableError({ environmentName: "Boat", driver: "sandbox", evidence: { httpStatus: 429 }, cause: null }))
      .toMatchObject({ unavailableUntil: null, providerFailure: { message: expect.stringContaining("for 30 minutes, use Retry") } });
  });

  it("answers a setup create that names only a time as unavailable until then, bounded", () => {
    const setup = (fields: Record<string, unknown>) => new JsonRpcCallError({ code: -32000, message: "setup refused",
      data: environmentAcquireErrorData(Object.assign(new Error("private"), fields)) });
    expect(readTransientSandboxCreationRefusal(setup({ unavailableUntil: until }), nowMs)).toEqual({ retryAfterSeconds: 1200,
      message: `The sandbox provider is not starting sandboxes until ${until}. Try again then.` });
    // A retryable status keeps its text; its time sets Retry-After.
    expect(readTransientSandboxCreationRefusal(setup({ status: 503, unavailableUntil: until }), nowMs)).toEqual({ retryAfterSeconds: 1200,
      message: "The sandbox provider was temporarily unavailable (HTTP 503). Try again in a few minutes." });
    expect(readTransientSandboxCreationRefusal(setup({ status: 503 }), nowMs)?.retryAfterSeconds).toBe(30);
    expect(readTransientSandboxCreationRefusal(setup({ unavailableUntil: "2099-01-01T00:00:00.000Z" }), nowMs)?.retryAfterSeconds)
      .toBe(ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_MAX_MS / 1000);
    // A definite refusal, a non-retryable errno, a passed time and a forged envelope stay server faults.
    expect(readTransientSandboxCreationRefusal(setup({ status: 403, unavailableUntil: until }), nowMs)).toBeNull();
    expect(readTransientSandboxCreationRefusal(setup({ code: "ENOTFOUND", unavailableUntil: until }), nowMs)).toBeNull();
    expect(readTransientSandboxCreationRefusal(setup({ unavailableUntil: "2026-12-05T14:59:59.000Z" }), nowMs)).toBeNull();
    expect(readTransientSandboxCreationRefusal(Object.assign(new Error("x"), { data: { schema: "paperclip/environment-acquire-error/v1",
      providerDiagnostic: { unavailableUntil: until } } }), nowMs)).toBeNull();
  });
});
