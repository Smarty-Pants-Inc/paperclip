import type { IssueAssigneeAdapterOverrides } from "./types/issue.js";

export type IssueChatSelection = Pick<IssueAssigneeAdapterOverrides, "aiConnection" | "adapterConfig"> | null;

/** Only the saved choice travels with a message, never the rest of the adapter
 * configuration or the record of who made the choice. Null means inherit. */
export function issueChatSelection(overrides?: IssueAssigneeAdapterOverrides | null): IssueChatSelection {
  const config = overrides?.adapterConfig ?? {};
  const adapterConfig: Record<string, unknown> = {};
  for (const key of ["model", "piRpcThinkingLevel", "modelReasoningEffort", "reasoningEffort", "effort", "thinking", "variant"]) {
    if (config[key] !== undefined) adapterConfig[key] = config[key];
  }
  const aiConnection = overrides?.aiConnection;
  const hasConfig = Object.keys(adapterConfig).length > 0;
  if (!hasConfig && aiConnection == null) return null;
  return { ...(hasConfig ? { adapterConfig } : {}), ...(aiConnection != null ? { aiConnection } : {}) };
}
