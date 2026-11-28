import type { PluginEnvironmentResumeLeaseResult } from "@paperclipai/plugin-sdk";

/**
 * The provider's resume reply named no lease and marked it expired. Resume never
 * acquires a replacement. Copy-back loss requires a separate explicit absence
 * proof; this legacy expired reply alone never authorizes discarding its files.
 */
export class RetainedSandboxAbsentError extends Error {
  constructor(readonly providerReply?: PluginEnvironmentResumeLeaseResult) {
    super("The provider confirmed the retained sandbox no longer exists. No replacement was acquired.");
    this.name = "RetainedSandboxAbsentError";
  }
}

/** A resume reply that confirms the sandbox is gone, as sandbox providers report it. */
export function resumeReplyConfirmsAbsence(reply: unknown): boolean {
  if (!reply || typeof reply !== "object") return false;
  const value = reply as { providerLeaseId?: unknown; metadata?: unknown };
  const metadata = value.metadata && typeof value.metadata === "object" ? value.metadata as Record<string, unknown> : {};
  const sentinel = metadata.workspaceSentinel && typeof metadata.workspaceSentinel === "object"
    ? metadata.workspaceSentinel as { result?: unknown } : null;
  return (value.providerLeaseId === null || value.providerLeaseId === undefined) && metadata.expired === true
    && (!sentinel || sentinel.result === "matched");
}
