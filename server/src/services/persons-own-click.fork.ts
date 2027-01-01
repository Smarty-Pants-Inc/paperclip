import { and, eq, sql } from "drizzle-orm";
import { companies, type Db } from "@paperclipai/db";

/**
 * Whether a real person did this with their own hand, signed in in a browser or an app (or as the local board of a server
 * without sign-in). Agents work with everything else that looks like a person: a person's API key, an assistant's
 * connection, and the accounts that a company lists as service accounts. What a person deletes is erased for good, so a
 * delete counts as a person's only if this says yes.
 */
export async function isPersonsOwnClick(db: Pick<Db, "select">, actor: Express.Request["actor"], companyId: string): Promise<boolean> {
  if (actor.type !== "board" || actor.runId) return false;
  if (actor.source === "local_implicit") return true;
  const signedIn = actor.source === "session" || (actor.source === "cloud_tenant" && !actor.supportSession);
  if (!signedIn || !actor.userId) return false;
  const [serviceAccount] = await db.select({ id: companies.id }).from(companies)
    .where(and(eq(companies.id, companyId), sql`${actor.userId} = any(${companies.serviceAccountUserIds})`)).limit(1);
  return !serviceAccount;
}
