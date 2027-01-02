import { and, eq } from "drizzle-orm";
import { toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles, type Db, type toolConnections } from "@paperclipai/db";
import type { FinishToolAppResult } from "@paperclipai/shared";
import { toPolicy } from "../catalog/default-access.js";
import { toConnection } from "../connections/projection.js";
import { toProfile, toProfileBinding, toProfileEntry } from "../profiles/projection.js";

/** The access that is saved for a connection and in force, as the last step of a setup reports it. Changes nothing. */
export async function savedAccessResult(db: Db, connection: typeof toolConnections.$inferSelect): Promise<FinishToolAppResult> {
  const [profile] = await db.select().from(toolProfiles)
    .where(and(eq(toolProfiles.companyId, connection.companyId), eq(toolProfiles.profileKey, `app:${connection.id}`), eq(toolProfiles.status, "active")));
  const [entries, bindings, policies] = await Promise.all([
    db.select().from(toolProfileEntries).where(and(eq(toolProfileEntries.companyId, connection.companyId), eq(toolProfileEntries.profileId, profile!.id))),
    db.select().from(toolProfileBindings).where(and(eq(toolProfileBindings.companyId, connection.companyId), eq(toolProfileBindings.profileId, profile!.id))),
    db.select().from(toolPolicies).where(and(eq(toolPolicies.companyId, connection.companyId), eq(toolPolicies.enabled, true))),
  ]);
  return {
    connection: toConnection(connection),
    profile: toProfile(profile!),
    profileEntries: entries.map(toProfileEntry),
    profileBindings: bindings.map(toProfileBinding),
    policies: policies.filter((policy) => policy.policyType === "require_approval" && policy.config?.source === "app_gallery_finish" && policy.config.connectionId === connection.id).map(toPolicy),
  };
}
