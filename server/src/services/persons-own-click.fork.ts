import { companies, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import type { AuthorizationActor } from "./authorization.js";

export async function isPersonsOwnClick(db: Pick<Db, "select">, actor: AuthorizationActor, companyId: string) {
  const { userId, source } = actor;
  if (actor.type !== "board" || !userId || actor.supportSession || actor.runId || actor.keyId || actor.agentId) return false;
  const signedIn = (source === "session" && Boolean(actor.sessionId)) || source === "cloud_tenant";
  const localBoard = source === "local_implicit" && userId === "local-board";
  if (!signedIn && !localBoard) return false;

  const ids = process.env.PAPERCLIP_ERASING_USER_IDS;
  if (ids !== undefined && !ids.split(",").some((id) => id.trim() === userId)) return false;

  const [company] = await db.select({ serviceAccounts: companies.serviceAccountUserIds })
    .from(companies).where(eq(companies.id, companyId));
  return company !== undefined && !company.serviceAccounts.includes(userId);
}
