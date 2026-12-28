import { eq } from "drizzle-orm";
import { companies, type Db } from "@paperclipai/db";

/**
 * The deletion claim holds FOR UPDATE through its history check and archive.
 * Take the run FK's KEY SHARE in the admission transaction before touching a
 * deferred receipt: either the claim sees the run or admission sees the archive.
 */
export async function lockCompanyForAdmission(tx: Pick<Db, "select">, companyId: string) {
  const [company] = await tx.select({ status: companies.status }).from(companies)
    .where(eq(companies.id, companyId)).for("key share");
  return company?.status;
}

export async function companyAdmitsRuns(tx: Pick<Db, "select">, companyId: string): Promise<boolean> {
  return (await lockCompanyForAdmission(tx, companyId)) === "active";
}
