import type { Db } from "@paperclipai/db";
import type { ConnectToolAppResult } from "@paperclipai/shared";
import { primaryAgentOf } from "../../primary-agent.js";

type SuggestedDefaults = ConnectToolAppResult["suggestedDefaults"];

/**
 * Who may use a person's own sign-in when nobody has chosen: that person's primary agent, or no agent at all.
 * Every agent is always somebody's explicit choice, never this server's default.
 */
export async function ownSignInAccess(db: Db, companyId: string, userId: string | null | undefined): Promise<{ agentIds: string[] }> {
  const primaryAgentId = userId ? await primaryAgentOf(db, companyId, userId) : null;
  return { agentIds: primaryAgentId ? [primaryAgentId] : [] };
}

/** An app's recommended defaults, with the access of a person's own sign-in. A shared or dedicated identity keeps what the app recommends. */
export async function defaultsForSignIn(
  db: Db,
  connection: { companyId: string; credentialPolicy: string },
  userId: string | null | undefined,
  recommended: SuggestedDefaults,
): Promise<SuggestedDefaults> {
  return connection.credentialPolicy === "per_user"
    ? { ...recommended, access: await ownSignInAccess(db, connection.companyId, userId) }
    : recommended;
}
