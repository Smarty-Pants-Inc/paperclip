import { companies, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { companyResumeGraceUntil } from "./assigned-work-invariant.js";
import { issueTreeControlService } from "../issue-tree-control.js";

type IssueTreeControlService = ReturnType<typeof issueTreeControlService>;

/** The issue lock alone cannot detect a STOP or a quick Resume. Read the company again
 * before handing work to the board, without taking a lock that would delay the button. */
export async function companyDefersStranding(db: Pick<Db, "select">, issue: { companyId: string; createdAt: Date },
  onDeferredDeadline?: (at: number) => void) {
  const [company] = await db.select({ status: companies.status, pauseReason: companies.pauseReason, lastResumedAt: companies.lastResumedAt })
    .from(companies).where(eq(companies.id, issue.companyId));
  if (company?.status === "paused") return company.pauseReason === "emergency_stop";
  const until = companyResumeGraceUntil(company?.lastResumedAt, issue.createdAt);
  if (company?.status !== "active" || Date.now() >= until) return false;
  onDeferredDeadline?.(until);
  return true;
}

export async function isAutomaticRecoverySuppressedByPauseHold(
  db: Db,
  companyId: string,
  issueId: string,
  treeControlSvc: IssueTreeControlService = issueTreeControlService(db),
) {
  const activePauseHold = await treeControlSvc.getActivePauseHoldGate(companyId, issueId);
  return Boolean(activePauseHold);
}
