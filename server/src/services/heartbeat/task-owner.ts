import { and, asc, eq } from "drizzle-orm";
import { companies, companyMemberships, issues, type Db } from "@paperclipai/db";

/** The task's owner by the product's owner rule (run-preparation.ts:3651-3665):
 * the task's responsible user, else its parent task's, else the company's default/owner/first active user. */
export async function resolveTaskOwnerUserId(db: Pick<Db, "select">, companyId: string, issueId: string): Promise<string | null> {
  const [issue] = await db.select({ responsibleUserId: issues.responsibleUserId, parentId: issues.parentId })
    .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).limit(1);
  if (!issue) return null;
  if (issue.responsibleUserId) return issue.responsibleUserId;
  if (issue.parentId) {
    const [parent] = await db.select({ responsibleUserId: issues.responsibleUserId })
      .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issue.parentId))).limit(1);
    if (parent?.responsibleUserId) return parent.responsibleUserId;
  }
  const [company] = await db.select({ defaultResponsibleUserId: companies.defaultResponsibleUserId })
    .from(companies).where(eq(companies.id, companyId)).limit(1);
  if (company?.defaultResponsibleUserId) return company.defaultResponsibleUserId;
  const [owner] = await db.select({ userId: companyMemberships.principalId }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.status, "active"), eq(companyMemberships.membershipRole, "owner"),
  )).orderBy(asc(companyMemberships.createdAt), asc(companyMemberships.id)).limit(1);
  if (owner?.userId) return owner.userId;
  const [first] = await db.select({ userId: companyMemberships.principalId }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.status, "active"),
  )).orderBy(asc(companyMemberships.createdAt), asc(companyMemberships.id)).limit(1);
  return first?.userId ?? null;
}
