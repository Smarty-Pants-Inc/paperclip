import { isRetryableEnvironmentErrorCode, isRetryableEnvironmentHttpStatus, readEnvironmentResumeErrorDiagnostic } from "@paperclipai/plugin-sdk";
import { TRANSIENT_SANDBOX_CAUSES } from "./continuation-cause.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";

/**
 * Setup failure code for a preserved reusable sandbox that could not be
 * resumed before provider work began, where replacing it was not safe (see
 * `reusable-sandbox-resume-replacement.ts`). The failure is retried with the
 * bounded bootstrap budget; it never authorizes a replacement sandbox.
 */
export const REUSABLE_SANDBOX_RESUME_FAILED_CODE = "reusable_sandbox_resume_failed";

/** A reusable sandbox could not be resumed, but has not been proven lost. */
export class ReusableSandboxResumeError extends Error {
  readonly code = REUSABLE_SANDBOX_RESUME_FAILED_CODE;
  readonly provider: string;
  readonly providerLeaseId: string;
  /**
   * The provider answered the resume with an HTTP 5xx. That is an outage of
   * the provider, not a refusal of this sandbox, so the bounded retry owns it.
   */
  readonly providerOutage: boolean;
  // Fork: the existing bounded retry can wait for an outstanding warm save.
  readonly retryNotBefore?: Date | null;
  /** Fork: the refusal can pass by itself, so a task that waits for the provider goes on waiting. A denied access never does. */
  readonly passing: boolean;

  constructor(input: {
    provider: string;
    providerLeaseId: string;
    cause?: unknown;
    retryNotBefore?: Date | null;
  }) {
    // Record why the provider refused with closed labels only. The provider
    // message stays on `cause` and off the run record.
    const failure = input.cause === undefined ? null : sandboxProviderFailureLabel(input.cause);
    // A plugin worker refusal crosses JSON-RPC with only a message and an RPC
    // code; its safe status and errno travel in the validated error envelope.
    const envelope = input.cause === undefined ? null : readEnvironmentResumeErrorDiagnostic(input.cause);
    if (failure && envelope) {
      failure.status ??= envelope.httpStatus ?? null;
      failure.code ??= envelope.errorCode ?? null;
    }
    const detail = failure
      ? ` (cause=${failure.label}${failure.status !== null ? ` status=${failure.status}` : ""}${failure.code ? ` code=${failure.code}` : ""})`
      : "";
    super(
      `Reusable sandbox lease "${input.providerLeaseId}" could not be resumed${detail}; ` +
        "the lease was preserved and no replacement was created.",
      input.cause === undefined ? undefined : { cause: input.cause },
    );
    this.name = "ReusableSandboxResumeError";
    this.provider = input.provider;
    this.retryNotBefore = input.retryNotBefore;
    this.providerLeaseId = input.providerLeaseId;
    // Only the closed status decides: a gateway page's text can also read as a timeout.
    this.providerOutage = failure?.status != null && failure.status >= 500 && failure.status <= 599;
    // A status decides as well, whatever the text says; only a sandbox that still changes its state can answer 4xx for a
    // while. Without a status the typed errno decides, then the label.
    this.passing = failure !== null && failure.status !== 401 && failure.status !== 403
      && (failure.status !== null ? isRetryableEnvironmentHttpStatus(failure.status) || failure.label === "sandbox_state_transition"
        : isRetryableEnvironmentErrorCode(failure.code, "known_host") || (TRANSIENT_SANDBOX_CAUSES as readonly string[]).includes(failure.label));
  }
}

/** Read only the closed diagnostic written above, including on runs saved before
 * the access notice existed. An explicit HTTP status outranks a label inferred
 * from provider text. Neither the lease id nor provider text belongs on the card. */
export function sandboxResumeAccessDenied(run?: { errorCode?: string | null; error?: string | null } | null) {
  if (run?.errorCode !== REUSABLE_SANDBOX_RESUME_FAILED_CODE) return false;
  const diagnostic = /could not be resumed \(cause=([a-z_]+)(?: status=(\d{3}))?(?: code=[A-Z][A-Z0-9_]{1,31})?\); the lease was preserved and no replacement was created\.$/.exec(run.error ?? "");
  if (!diagnostic) return false;
  const [, label, status] = diagnostic;
  return status ? status === "401" || status === "403" : label === "provider_access_denied";
}

/** Find a resume failure through the orchestrator's error wrappers. */
export function findReusableSandboxResumeError(error: unknown): ReusableSandboxResumeError | null {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    if (cause instanceof ReusableSandboxResumeError) return cause;
  }
  return null;
}
