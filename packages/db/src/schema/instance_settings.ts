import { sql } from "drizzle-orm";
import { boolean, check, pgTable, uuid, text, timestamp, jsonb, uniqueIndex } from "drizzle-orm/pg-core";
import { environments } from "./environments.js";

export const instanceSettings = pgTable(
  "instance_settings",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    singletonKey: text("singleton_key").notNull().default("default"),
    defaultEnvironmentId: uuid("default_environment_id").references(() => environments.id, { onDelete: "set null" }),
    general: jsonb("general").$type<Record<string, unknown>>().notNull().default({}),
    experimental: jsonb("experimental").$type<Record<string, unknown>>().notNull().default({}),
    /**
     * The two server switches of the links between a person's primary agents: the guard and the emergency stop. They
     * are columns, not keys of the two texts above: a build from before them saves those texts whole and would drop
     * a saved "off", and a damaged text reads as its defaults. A yes or no that is never null can be neither.
     */
    primaryAgentLinksEnabled: boolean("primary_agent_links_enabled").notNull().default(false),
    primaryAgentLinksStopped: boolean("primary_agent_links_stopped").notNull().default(false),
    // Kept outside general so older servers can read and replace that JSON without losing an opt-out.
    automaticUpdates: boolean("automatic_updates").notNull().default(true),
    updateChannel: text("update_channel", { enum: ["nightly", "beta", "stable"] }).notNull().default("nightly"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    updateChannelCheck: check("instance_settings_update_channel_check", sql`${table.updateChannel} in ('nightly', 'beta', 'stable')`),
    singletonKeyIdx: uniqueIndex("instance_settings_singleton_key_idx").on(table.singletonKey),
  }),
);
