import { toolsApi } from "@/api/tools";
import { installPayload, type InstallState } from "@/lib/tool-installs";

/**
 * Save which agents may use a connection that is still being set up.
 *
 * A second try, or coming back later, continues the same draft. The server
 * accepts a new company-wide reach from a person who may configure the
 * connection, but refuses a saved one that is sent again when an agent is
 * another person's primary agent. So a saved one is left as it is.
 */
export async function saveDraftInstalls(companyId: string, connectionId: string, state: InstallState): Promise<void> {
  if (state.onAll) {
    const { installs } = await toolsApi.getConnectionInstalls(connectionId);
    if (installs.some((install) => install.targetType === "company")) return;
  }
  await toolsApi.putConnectionInstalls(connectionId, installPayload(companyId, state));
}
