import { eq } from "drizzle-orm";
import { companies, type Db } from "@paperclipai/db";

/**
 * The company's status while it is being deleted. From the moment `deleteCompany` has checked that the company has no run and
 * has set it, no first run is admitted for the company, and no other change of status lifts it: a deletion that stops half
 * way and is retried keeps the same exclusion.
 */
export const COMPANY_DELETING_STATUS = "deleting";

/**
 * Whether the company is being deleted, read under a KEY SHARE lock on its row. Run admission calls this inside the
 * transaction that inserts the run, after its own locks: the deletion's fence holds the row FOR UPDATE while it checks for runs
 * and sets the status, so an admission either committed its run before that check (and the deletion is refused) or waits here
 * and then reads the committed status. A KEY SHARE lock is the one the insert's own foreign key takes on the company row, so
 * this adds no new lock order.
 */
export async function companyIsBeingDeleted(tx: Pick<Db, "select">, companyId: string): Promise<boolean> {
  const [company] = await tx.select({ status: companies.status }).from(companies)
    .where(eq(companies.id, companyId)).for("key share");
  return company?.status === COMPANY_DELETING_STATUS;
}
