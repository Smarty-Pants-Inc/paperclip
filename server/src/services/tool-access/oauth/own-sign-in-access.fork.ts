import { and, eq } from "drizzle-orm";
import { toolConnectionInstalls, toolProfiles, type Db } from "@paperclipai/db";
import type { ConnectToolAppResult, FinishToolApp } from "@paperclipai/shared";
import { primaryAgentOf } from "../../primary-agent.js";
import { hasAgentAccessConfiguredMarker } from "../connection-access-boundary.js";

type SuggestedDefaults = ConnectToolAppResult["suggestedDefaults"];
type Connection = { id: string; companyId: string; config?: Record<string, unknown> | null };

/**
 * Who may use a person's own sign-in when this request brings no choice: whoever was saved for it, "no agents"
 * included, and otherwise that person's primary agent or nobody. Every agent is always somebody's explicit choice.
 */
export async function ownSignInAccess(db: Pick<Db, "select">, connection: Connection, userId: string | null | undefined): Promise<FinishToolApp["access"]> {
  const installs = await db.select({ targetType: toolConnectionInstalls.targetType, targetId: toolConnectionInstalls.targetId })
    .from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, connection.companyId), eq(toolConnectionInstalls.connectionId, connection.id)));
  if (installs.some((install) => install.targetType === "company")) return "all_agents";
  if (installs.length > 0) return { agentIds: installs.map((install) => install.targetId) };
  if (hasAgentAccessConfiguredMarker(connection.config ?? {})) return { agentIds: [] };
  const primaryAgentId = userId ? await primaryAgentOf(db as Db, connection.companyId, userId) : null;
  return { agentIds: primaryAgentId ? [primaryAgentId] : [] };
}

/** An app's recommended defaults, with the access of a person's own sign-in. A shared or dedicated identity keeps what the app recommends. */
export async function defaultsForSignIn(
  db: Db,
  connection: Connection & { credentialPolicy: string },
  userId: string | null | undefined,
  recommended: SuggestedDefaults,
): Promise<SuggestedDefaults> {
  return connection.credentialPolicy === "per_user"
    ? { ...recommended, access: await ownSignInAccess(db, connection, userId) }
    : recommended;
}

/**
 * Whether the access saved for a connection is in force. Whoever saves agents for an app saves its access profile with
 * them, and removing the app clears both, so saved agents without a profile mean that a person deleted the profile.
 */
export async function savedOwnAccess(db: Pick<Db, "select">, connection: Connection): Promise<"in_force" | "taken_away" | "never_saved"> {
  const [profile] = await db.select({ status: toolProfiles.status }).from(toolProfiles)
    .where(and(eq(toolProfiles.companyId, connection.companyId), eq(toolProfiles.profileKey, `app:${connection.id}`))).limit(1);
  if (profile) return profile.status === "active" ? "in_force" : "taken_away";
  if (!hasAgentAccessConfiguredMarker(connection.config ?? {})) return "never_saved";
  const [install] = await db.select({ id: toolConnectionInstalls.id }).from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, connection.companyId), eq(toolConnectionInstalls.connectionId, connection.id))).limit(1);
  return install ? "taken_away" : "never_saved";
}
