import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { changeWatchEpochs, chatEndpoints, type Db } from "@paperclipai/db";
import type { RetryRuleConfig } from "./config.js";

export type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type Epoch = typeof changeWatchEpochs.$inferSelect;

const key = (value: string) => sql`hashtextextended(${value}, 0)`;

/** Capture and the fold take the company's epoch key shared; only reconcile takes it exclusively. */
export async function lockEpochShared(tx: Tx, companyId: string) {
  await tx.execute(sql`select pg_advisory_xact_lock_shared(${key(`change-epoch:${companyId}`)})`);
}

export async function lockChangePull(tx: Tx, companyId: string, repositoryId: string, number: number) {
  await tx.execute(sql`select pg_advisory_xact_lock(${key(`change-pr:${companyId}:${repositoryId}:${number}`)})`);
}

export async function lockChangeHead(tx: Tx, companyId: string, repositoryId: string, headSha: string) {
  await tx.execute(sql`select pg_advisory_xact_lock(${key(`change-head:${companyId}:${repositoryId}:${headSha}`)})`);
}

export async function openEpoch(tx: Tx | Db, companyId: string): Promise<Epoch | null> {
  const [epoch] = await tx.select().from(changeWatchEpochs)
    .where(and(eq(changeWatchEpochs.companyId, companyId), isNull(changeWatchEpochs.endedAt))).limit(1);
  return epoch ?? null;
}

/** The companies whose pinned review endpoints this configuration watches. */
export async function desiredCompanies(db: Db, config: RetryRuleConfig): Promise<Set<string>> {
  if (config.mode !== "watch" || !config.reviews.length) return new Set();
  const rows = await db.select({ companyId: chatEndpoints.companyId }).from(chatEndpoints)
    .where(inArray(chatEndpoints.id, [...new Set(config.reviews.map(pin => pin.endpointId))]));
  return new Set(rows.map(row => row.companyId));
}

/**
 * Opens, keeps or ends each company's epoch to match this instance's configuration. It visits the union of the
 * companies with an open epoch and the companies the configuration wants, so a removed company or an `off`
 * switch ends its epoch too. Run only by the controller at its unscoped load (startup and resume); the pilot's
 * rollout keeps one authoritative controller configuration (RESULT, open gaps).
 */
export async function reconcileEpochs(db: Db, config: RetryRuleConfig): Promise<void> {
  const desired = await desiredCompanies(db, config);
  const open = await db.select({ companyId: changeWatchEpochs.companyId }).from(changeWatchEpochs)
    .where(isNull(changeWatchEpochs.endedAt));
  const companies = [...new Set([...desired, ...open.map(row => row.companyId)])].sort();
  for (const companyId of companies) {
    await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(${key(`change-epoch:${companyId}`)})`);
      const current = await openEpoch(tx, companyId);
      const wanted = desired.has(companyId) && config.mode === "watch" && config.digest !== null;
      if (current && wanted && current.configDigest === config.digest) return;
      if (current) {
        await tx.update(changeWatchEpochs).set({ endedAt: new Date(),
          endReason: wanted ? "config_changed" : config.mode === "watch" ? "company_unpinned" : "mode_off" })
          .where(and(eq(changeWatchEpochs.id, current.id), isNull(changeWatchEpochs.endedAt)));
      }
      if (wanted) {
        await tx.insert(changeWatchEpochs).values({ companyId, mode: "watch", configDigest: config.digest!,
          config: config.canonical! });
      }
    });
  }
}
