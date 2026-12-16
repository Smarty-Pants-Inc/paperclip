import { eq } from "drizzle-orm";
import { companies, type Db } from "@paperclipai/db";

/**
 * Whether the company admits a run, read under a KEY SHARE lock on its row. Run admission calls this inside the transaction that
 * inserts the run, after its own locks. The deletion's claim holds the row FOR UPDATE while it checks for runs and archives
 * the company, so an admission either committed its run before that check (and the deletion is refused) or waits here and
 * then reads the committed status. A KEY SHARE lock is the one the insert's own foreign key takes on the company row, so this
 * adds no new lock order. A company that is not active (paused or archived) admits no run, as the unlocked status read that
 * precedes admission already says; this is the same answer, taken where it cannot be raced.
 */
export async function companyAdmitsRuns(tx: Pick<Db, "select">, companyId: string): Promise<boolean> {
  const [company] = await tx.select({ status: companies.status }).from(companies)
    .where(eq(companies.id, companyId)).for("key share");
  return company === undefined || company.status === "active";
}
