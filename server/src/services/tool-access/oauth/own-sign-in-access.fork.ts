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
  completedAccess?: FinishToolApp["access"] | null,
): Promise<SuggestedDefaults> {
  return connection.credentialPolicy === "per_user"
    ? { ...recommended, access: completedAccess ?? await ownSignInAccess(db, connection, userId) }
    : recommended;
}

/** A saved empty selection has a configured marker too. If its profile is gone, do not rebuild it. */
export async function savedOwnAccess(db: Pick<Db, "select">, connection: Connection): Promise<"in_force" | "taken_away" | "never_saved"> {
  const [profile] = await db.select({ status: toolProfiles.status }).from(toolProfiles)
    .where(and(eq(toolProfiles.companyId, connection.companyId), eq(toolProfiles.profileKey, `app:${connection.id}`))).limit(1);
  if (profile) return profile.status === "active" ? "in_force" : "taken_away";
  return hasAgentAccessConfiguredMarker(connection.config) ? "taken_away" : "never_saved";
}

/** Direct and Vercel sign-in activate the grant before discovery. A failed first discovery
 * can therefore leave an active personal connection whose setup still needs to finish. */
export async function needsOAuthSetup(
  db: Db,
  connection: Connection & { status: string; credentialPolicy: string },
): Promise<boolean> {
  return connection.status === "draft" || (
    connection.status === "active" && connection.credentialPolicy === "per_user"
    && await savedOwnAccess(db, connection) === "never_saved"
  );
}
