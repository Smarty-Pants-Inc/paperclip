// Fork: who may confer inbox:read. Only an authorized person: a board user who manages permissions
// (the same check the permission-grants route makes for a board user). Never an agent, a plugin or a
// package acting alone.
import type { Db } from "@paperclipai/db";
import { accessService } from "./access.js";

export async function actorMayConferInboxRead(
  db: Db,
  actor: { type: string; source?: string | null; userId?: string | null; isInstanceAdmin?: boolean },
  companyId: string,
): Promise<boolean> {
  if (actor.type !== "board") return false;
  if (actor.source === "local_implicit") return true;
  if (!actor.userId) return false;
  return accessService(db).canUser(companyId, actor.userId, "users:manage_permissions");
}
