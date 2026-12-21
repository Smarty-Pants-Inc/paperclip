import { agentsApi } from "../../api/agents";
import { ApiError } from "../../api/api-error";

export class AgentSaveCancelled extends Error {
  constructor() { super("Changes not saved. Your conversations are unchanged."); }
}

/** Only an interactive configuration save can ask for consent to repeat the PATCH. */
export async function saveAgentSettings(id: string, patch: Record<string, unknown>, companyId?: string) {
  let confirmed: string | undefined;
  for (;;) {
    try {
      return await agentsApi.update(id, confirmed
        ? { ...patch, confirmResetConversations: true, savedSessionFingerprint: confirmed }
        : patch, companyId);
    } catch (error) {
      if (!(error instanceof ApiError) || error.status !== 409) throw error;
      const body = error.body as { code?: unknown; details?: { savedSessionCount?: unknown; savedSessionFingerprint?: unknown } } | null;
      const count = body?.details?.savedSessionCount;
      const fingerprint = body?.details?.savedSessionFingerprint;
      if (body?.code !== "agent_config_change_resets_conversations" || typeof count !== "number"
        || !Number.isSafeInteger(count) || count < 1 || typeof fingerprint !== "string"
        || !/^[a-f0-9]{64}$/.test(fingerprint) || fingerprint === confirmed) throw error;
      const changed = confirmed ? "Your saved conversations changed. " : "";
      const consequence = count === 1 ? "1 saved conversation will start over" : `${count} saved conversations will start over`;
      if (!window.confirm(`${changed}${consequence} if you save this change. Save anyway?`)) throw new AgentSaveCancelled();
      confirmed = fingerprint;
    }
  }
}
