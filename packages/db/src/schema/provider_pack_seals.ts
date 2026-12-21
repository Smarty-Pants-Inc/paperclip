import { boolean, index, jsonb, pgTable, primaryKey, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * A fully verified remote provider-pack seal, durable across controller
 * processes. The key names the company, box or lease, boot, pack root, expected
 * digest and verification scope; `identity` is the stat-walk identity digest
 * printed by the pack's Node process. A persisted seal is reused only when a
 * fresh stat walk reports the same identity for the same key.
 */
export const providerPackSeals = pgTable(
  "provider_pack_seals",
  {
    companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
    targetKey: text("target_key").notNull(),
    bootId: text("boot_id").notNull(),
    packRoot: text("pack_root").notNull(),
    expectedDigest: text("expected_digest").notNull(),
    acceptProvenance: boolean("accept_provenance").notNull().default(false),
    requiredAssets: text("required_assets").notNull(),
    identity: text("identity").notNull(),
    manifest: jsonb("manifest").$type<Record<string, unknown>>().notNull(),
    verifiedAt: timestamp("verified_at", { withTimezone: true }).notNull().defaultNow(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    key: primaryKey({
      columns: [
        table.companyId,
        table.targetKey,
        table.bootId,
        table.packRoot,
        table.expectedDigest,
        table.acceptProvenance,
        table.requiredAssets,
      ],
    }),
    scopeIdx: index("provider_pack_seals_scope_idx").on(
      table.companyId,
      table.targetKey,
      table.packRoot,
      table.expectedDigest,
      table.acceptProvenance,
      table.requiredAssets,
    ),
  }),
);
