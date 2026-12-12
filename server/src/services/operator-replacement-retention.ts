import { and, eq, sql, type SQL } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";

type ReadDb = Pick<Db, "select">;

const receipt = environmentLeases.operatorReplacement;

/**
 * An operator replacement's saved state stays pinned from `requested` until it
 * settles: an unexpired request (the source lease's expiry against the DB
 * clock), a claim, a blocked move that still owes its recovery run, and a
 * committed move whose publication is pending. An expired, unclaimed request
 * confers no protection. Pins only stop removal; they never block a write.
 */
export const liveReplacementPin: SQL = sql`((${receipt}->>'phase' = 'requested'
    and (${environmentLeases.expiresAt} is null or ${environmentLeases.expiresAt} > clock_timestamp()))
  or ${receipt}->>'phase' = 'claimed'
  or (${receipt}->>'phase' = 'blocked' and ${receipt}->>'recoveryRunId' is not null)
  or (${receipt}->>'phase' = 'committed' and ${receipt}->>'publicationPending' = 'true'))`;

/** The same predicate for raw SQL over an `environment_leases` alias. */
export function liveReplacementPinText(alias: string): string {
  if (!/^[a-z_][a-z0-9_]*$/.test(alias)) throw new Error("operator_replacement_pin_alias_invalid");
  const r = `${alias}.operator_replacement`;
  return `((${r}->>'phase' = 'requested' and (${alias}.expires_at is null or ${alias}.expires_at > clock_timestamp()))
    or ${r}->>'phase' = 'claimed'
    or (${r}->>'phase' = 'blocked' and ${r}->>'recoveryRunId' is not null)
    or (${r}->>'phase' = 'committed' and ${r}->>'publicationPending' = 'true'))`;
}

/** Correlated condition: a live replacement in the snapshot's company names it. */
export function replacementPinsSnapshotSql(companyId: SQL, snapshotId: SQL): SQL {
  return and(sql`${environmentLeases.companyId} = ${companyId}`, liveReplacementPin,
    sql`${receipt}->>'snapshotId' = ${snapshotId}::text`)!;
}

/** The source lease whose live replacement pins this committed snapshot, if any. */
export async function replacementPinForSnapshot(db: ReadDb, input: { companyId: string; snapshotId: string }) {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(replacementPinsSnapshotSql(sql`${input.companyId}::uuid`, sql`${input.snapshotId}::uuid`)).limit(1);
  return row?.id ?? null;
}

/** True while a live replacement holds this exact backup manifest (or, without a manifest, this session scope). */
export async function replacementPinsBackup(db: ReadDb, input: { companyId: string; manifestSha256?: string | null; scopeDigest?: string | null }) {
  if (!input.manifestSha256 && !input.scopeDigest) return false;
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), liveReplacementPin,
    input.manifestSha256 ? sql`${receipt}->'backup'->>'manifestSha256' = ${input.manifestSha256}`
      : sql`${receipt}->'backup'->>'sessionScopeSha256' = ${input.scopeDigest}`,
  )).limit(1);
  return Boolean(row);
}

/**
 * True while a live replacement holds this native session: its session, its
 * backup scope, or either run (the source run or the claimed run). Expiration
 * and checkpoint retirement treat it like a live lease.
 */
export async function replacementPinsSession(db: ReadDb, input: {
  companyId: string; sessionId?: string | null; runIds: readonly string[]; scopeDigest?: string | null;
}) {
  const references: SQL[] = [];
  if (input.sessionId) references.push(sql`${receipt}->>'sessionId' = ${input.sessionId}`);
  if (input.scopeDigest) references.push(sql`${receipt}->'backup'->>'sessionScopeSha256' = ${input.scopeDigest}`);
  const runIds = [...new Set(input.runIds)];
  if (runIds.length) {
    const list = sql.join(runIds.map(id => sql`${id}`), sql`, `);
    references.push(sql`${receipt}->>'sourceRunId' in (${list})`, sql`${receipt}->>'runId' in (${list})`);
  }
  if (!references.length) return false;
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), liveReplacementPin, sql`(${sql.join(references, sql` or `)})`,
  )).limit(1);
  return Boolean(row);
}
