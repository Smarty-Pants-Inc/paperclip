import { and, eq, sql } from "drizzle-orm";
import { companies, type Db } from "@paperclipai/db";

/**
 * The people whose own deletes erase for good, as user ids separated by commas. It's a setting of the server and not of the
 * company, because an account with the owner's role can change the company's settings, and agents work with such accounts.
 */
export const ERASING_USERS_VARIABLE = "PAPERCLIP_ERASING_USER_IDS";

/** Null where the server names nobody. A setting that is there but empty names no one: then no delete counts as a person's. */
function erasingUsers(): string[] | null {
  const ids = process.env[ERASING_USERS_VARIABLE];
  return ids === undefined ? null : ids.split(",").map((id) => id.trim()).filter(Boolean);
}

/**
 * Whether a person's own delete also erases the files in the store, with every version. Only where the server names its
 * people: until then a file is hidden there, as after every other delete.
 */
export function erasesFiles(actor: Express.Request["actor"], byPerson: boolean): boolean {
  return byPerson && (actor.source === "local_implicit" || erasingUsers() !== null);
}

/**
 * Whether a real person did this with their own hand, signed in in a browser or an app (or as the local board of a server
 * without sign-in). Agents work with everything else that looks like a person: a person's API key, an assistant's
 * connection, and the accounts that a company lists as service accounts. What a person deletes is erased for good, so a
 * delete counts as a person's only if this says yes. Where the server names its people, nobody else counts.
 */
export async function isPersonsOwnClick(db: Pick<Db, "select">, actor: Express.Request["actor"], companyId: string): Promise<boolean> {
  if (actor.type !== "board" || actor.runId) return false;
  if (actor.source === "local_implicit") return true;
  const signedIn = actor.source === "session" || (actor.source === "cloud_tenant" && !actor.supportSession);
  if (!signedIn || !actor.userId) return false;
  if (erasingUsers()?.includes(actor.userId) === false) return false;
  const [serviceAccount] = await db.select({ id: companies.id }).from(companies)
    .where(and(eq(companies.id, companyId), sql`${actor.userId} = any(${companies.serviceAccountUserIds})`)).limit(1);
  return !serviceAccount;
}
