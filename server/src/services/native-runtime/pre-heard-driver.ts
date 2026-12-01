import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";

/** hq run 3566a78f (SMA-2880), created 2026-11-30T21:20:21Z, is the first run with an :input: item on hq: every run
 * begun before it ran a driver that cannot write one (paperclip-integration 86de3f9b2 added the item). */
const HEARD_DRIVER_FLOOR = "2026-11-30T21:20:21Z";
/** The three Pi proxies hq ran before it (platform-lead, 12-01 06:49Z); none writes a heard item. */
const OLD_PROXY_PATH = '$.**.opencodeProxySha256 ? (@ == "sha256:ecddf65e3cdc1b220f9bff0cb3bc26c3aa0db139f495f1e089a00d4aaefb7808" || @ == "sha256:333d158730d6a0c0028bab715e41773fa12a58218800b1dc3b6052eebf56fe96" || @ == "sha256:4c8a4dc52b3e39154692c9a2206ad9d1a92e0053a55fa6a1a606099d0e9ef6f5")';

/** Row-local: no event scan. A known old proxy anywhere in the profile, or a run begun before the heard driver. */
export const preHeardDriverSql = () => sql<boolean>`(coalesce(${heartbeatRuns.startedAt}, ${heartbeatRuns.createdAt}) < ${HEARD_DRIVER_FLOOR}::timestamptz
  or jsonb_path_exists(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb), ${OLD_PROXY_PATH}::jsonpath))`;

export async function preHeardDriverForRun(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [row] = await db.select({ value: preHeardDriverSql() }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  return row?.value ?? false;
}
