import { sql } from "drizzle-orm";
import type { SecretMoveConsumer } from "@paperclipai/shared";
import { index, integer, jsonb, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { companySecretProviderConfigs } from "./company_secret_provider_configs.js";
import { companySecrets } from "./company_secrets.js";

/**
 * The record of a company secret switched in place from Paperclip's own store to an external field. The old version
 * (`localVersion`) stays in `company_secret_versions`, disabled; the way back makes a copy of it current.
 */
export const companySecretMoves = pgTable(
  "company_secret_moves",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id),
    secretId: uuid("secret_id").notNull().references(() => companySecrets.id, { onDelete: "cascade" }),
    /** The provider vault the old version was stored with, if any; the way back sets it again. */
    fromProviderConfigId: uuid("from_provider_config_id")
      .references(() => companySecretProviderConfigs.id, { onDelete: "set null" }),
    toProviderConfigId: uuid("to_provider_config_id")
      .references(() => companySecretProviderConfigs.id, { onDelete: "set null" }),
    toExternalRef: text("to_external_ref").notNull(),
    localVersion: integer("local_version").notNull(),
    pointerVersion: integer("pointer_version").notNull(),
    rollbackVersion: integer("rollback_version"),
    consumers: jsonb("consumers").$type<SecretMoveConsumer[]>().notNull(),
    startedByUserId: text("started_by_user_id").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    rolledBackAt: timestamp("rolled_back_at", { withTimezone: true }),
    rolledBackByUserId: text("rolled_back_by_user_id"),
    rollbackReason: text("rollback_reason"),
  },
  (table) => ({
    companySecretIdx: index("company_secret_moves_company_secret_idx").on(table.companyId, table.secretId, table.createdAt),
    // One open move per secret.
    openMoveUq: uniqueIndex("company_secret_moves_open_uq").on(table.secretId).where(sql`${table.rolledBackAt} is null`),
  }),
);
