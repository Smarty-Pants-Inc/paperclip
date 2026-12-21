import { boolean, index, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * Durable attempt state for gateway sign-in. The relay mints the text
 * attempt id. The browser code and the authorization link are deliberately
 * absent: they exist only in the HTTP exchange with the user's browser and the
 * single relay request.
 */
export const aiGatewaySignInAttempts = pgTable(
  "ai_gateway_sign_in_attempts",
  {
    id: text("id").primaryKey().notNull(),
    companyId: uuid("company_id")
      .notNull()
      .references(() => companies.id, { onDelete: "cascade" }),
    startedByUserId: text("started_by_user_id").notNull(),
    provider: text("provider").$type<"anthropic" | "openai">().notNull(),
    account: text("account").notNull(),
    expectEmail: text("expect_email").notNull(),
    status: text("status")
      .$type<"waiting" | "checking" | "verified" | "failed" | "cancelled">()
      .notNull()
      .default("waiting"),
    email: text("email"),
    emailMatches: boolean("email_matches"),
    inferenceOk: boolean("inference_ok"),
    errorCode: text("error_code"),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    finishedAt: timestamp("finished_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    companyUserIdx: index("ai_gateway_sign_in_attempts_company_user_idx").on(
      table.companyId,
      table.startedByUserId,
    ),
  }),
);
