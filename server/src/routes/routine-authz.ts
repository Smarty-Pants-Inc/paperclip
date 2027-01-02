import type { Request } from "express";
import type { accessService } from "../services/access.js";

/** What assertCompanyAccess asks of a person's write, for a read that only says what they could change. */
export function writesInCompany(req: Request, companyId: string): boolean {
  if (req.actor.source === "local_implicit" || req.actor.isInstanceAdmin || !Array.isArray(req.actor.memberships)) return true;
  const membership = req.actor.memberships.find((item) => item.companyId === companyId);
  return membership?.status === "active" && membership.membershipRole !== "viewer";
}

/** Whether this person could change routines here, asked on a read. The routes that change one decide again. */
export async function boardMayAssignTasksOnRead(access: Pick<ReturnType<typeof accessService>, "canUser">, req: Request, companyId: string) {
  if (req.actor.type !== "board") return false;
  if (req.actor.source === "local_implicit" || req.actor.isInstanceAdmin) return true;
  return writesInCompany(req, companyId) && access.canUser(companyId, req.actor.userId, "tasks:assign");
}
