// Fork: a request carries a saved credential only to the address it was saved for.
import { isDeepStrictEqual } from "node:util";
import { and, eq } from "drizzle-orm";
import { toolConnections, toolOauthStates, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";
import { CREDENTIAL_DESTINATION_CHANGED, credentialDestinations, sameDestinations } from "./connection-credential-destination.js";

/** What a caller is told: the connection is fine, and the same call works on its new address. */
export const ADDRESS_CHANGED_DURING_CALL = {
  status: 422, code: CREDENTIAL_DESTINATION_CHANGED, message: "This connection's address changed during the call. Try again.",
} as const;

/**
 * Whether the stored connection has another address than this copy of it.
 *
 * Call it after a credential is read and before it is used. A connection gets
 * another address and another credential in one write, or the address first, so
 * whoever can read the credential of the new address can read that address too.
 */
export async function connectionAddressMoved(
  db: Pick<Db, "select">,
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "transport" | "config">,
): Promise<boolean> {
  const [stored] = await db.select({ config: toolConnections.config }).from(toolConnections)
    .where(and(eq(toolConnections.id, connection.id), eq(toolConnections.companyId, connection.companyId))).limit(1);
  return !stored || !sameDestinations(credentialDestinations(stored.config), credentialDestinations(connection.config))
    // A plugin takes its host from settings only the plugin understands, so any change of them counts.
    || (connection.transport === "plugin" && !isDeepStrictEqual(stored.config.settings, connection.config.settings));
}

/** Refuses to use a sign-in's token on `connection` when it was issued for another address, `issuedFor`'s. */
export function assertIssuedForAddress(
  issuedFor: Pick<typeof toolConnections.$inferSelect, "config">,
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "config">,
): void {
  if (sameDestinations(credentialDestinations(issuedFor.config), credentialDestinations(connection.config))) return;
  throw conflict("This app's address changed while you were signing in. Start the sign-in again.", {
    code: CREDENTIAL_DESTINATION_CHANGED, connectionId: connection.id,
  });
}

/**
 * Ends the sign-ins that were started at a connection's earlier address when
 * setup gives it another one. Their answer comes from the earlier address's
 * sign-in service, and would be handed to the new one's.
 */
export async function endSignInsAtEarlierAddress(
  db: Pick<Db, "delete">,
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "config">,
  config: Record<string, unknown>,
): Promise<void> {
  if (sameDestinations(credentialDestinations(connection.config), credentialDestinations(config))) return;
  await db.delete(toolOauthStates).where(and(eq(toolOauthStates.companyId, connection.companyId), eq(toolOauthStates.connectionId, connection.id)));
}
