import { agentsApi } from "../../api/agents";
import { ApiError } from "../../api/api-error";

export class AgentSaveCancelled extends Error {
  constructor() { super("Changes not saved. Your conversations are unchanged."); }
}

/** Only an interactive configuration save can ask for consent to repeat the PATCH. */
export async function saveAgentSettings(id: string, patch: Record<string, unknown>, companyId?: string) {
  try {
    return await agentsApi.update(id, patch, companyId);
  } catch (error) {
    if (!(error instanceof ApiError) || error.status !== 409) throw error;
    const body = error.body as { code?: unknown; details?: { savedSessionCount?: unknown } } | null;
    const count = body?.details?.savedSessionCount;
    if (body?.code !== "agent_config_change_resets_conversations" || typeof count !== "number"
      || !Number.isSafeInteger(count) || count < 1) throw error;
    const consequence = count === 1 ? "1 saved conversation will start over" : `${count} saved conversations will start over`;
    if (!window.confirm(`${consequence} if you save this change. Save anyway?`)) {
      throw new AgentSaveCancelled();
    }
    return agentsApi.update(id, { ...patch, confirmResetConversations: true }, companyId);
  }
}
