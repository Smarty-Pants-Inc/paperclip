import { eq, inArray, sql } from "drizzle-orm";
import { agents, userWorkspacePreferences, type Db } from "@paperclipai/db";
import type { UpdateWorkspacePreference, WorkspacePreference } from "@paperclipai/shared";
import { instanceSettingsService } from "./instance-settings.js"; // Fork: for reasoningDisplayDefault.
import { persistActivity, publishActivity } from "./activity-log.js";
import { logger } from "../middleware/logger.js";

export function workspacePreferenceService(db: Db, scope: readonly string[] | "local_implicit" = []) {
  async function get(userId: string): Promise<WorkspacePreference> {
    // The row belongs to the person, but each choice names an agent. Project only
    // the caller's current companies, including on the read back after a save.
    const { classicWorkspaceEnabled, timeZone, updatedAt, reasoningDisplay } = userWorkspacePreferences;
    // Fork: this server's own settings for the chat are read beside the person's row.
    const [{ reasoningDisplayDefault, planModeHidden, skillCommandsHidden }, [row]] = await Promise.all([instanceSettingsService(db).getGeneral(), db.select({
      classicWorkspaceEnabled, timeZone, updatedAt,
      reasoningDisplay: scope === "local_implicit" ? reasoningDisplay : sql<WorkspacePreference["reasoningDisplay"] | null>`(
        select jsonb_object_agg(choice.key, choice.value)
        from jsonb_each(${reasoningDisplay}) as choice
        join ${agents} on ${agents.id} = choice.key::uuid
        where ${inArray(agents.companyId, [...scope])}
      )`,
    }).from(userWorkspacePreferences).where(eq(userWorkspacePreferences.userId, userId))]);
    return {
      userId,
      coordinatorWorkspaceEnabled: !(row?.classicWorkspaceEnabled ?? false),
      timeZone: row?.timeZone ?? null,
      // Omit the field when there are no visible choices.
      ...(row?.reasoningDisplay && Object.keys(row.reasoningDisplay).length > 0 ? { reasoningDisplay: row.reasoningDisplay } : {}),
      ...(reasoningDisplayDefault ? { reasoningDisplayDefault } : {}),
      ...(planModeHidden ? { planModeHidden } : {}),
      ...(skillCommandsHidden ? { skillCommandsHidden } : {}),
      updatedAt: row?.updatedAt.toISOString() ?? null,
    };
  }
  return {
    get,
    /** Updates only the fields the caller supplied. */
    async set(companyId: string, userId: string, update: UpdateWorkspacePreference): Promise<WorkspacePreference> {
      const changes = {
        ...(update.coordinatorWorkspaceEnabled === undefined ? {} : {
          coordinatorWorkspaceEnabled: update.coordinatorWorkspaceEnabled,
          classicWorkspaceEnabled: !update.coordinatorWorkspaceEnabled,
        }),
        ...(update.timeZone === undefined ? {} : { timeZone: update.timeZone }),
      };
      const entry = update.reasoningDisplay && { [update.reasoningDisplay.agentId]: update.reasoningDisplay.display };
      const result = await db.transaction(async tx => {
        const txDb = tx as unknown as Db;
        await tx.insert(userWorkspacePreferences).values({ userId, ...changes, ...(entry && { reasoningDisplay: entry }) })
          .onConflictDoUpdate({
            target: userWorkspacePreferences.userId,
            // Merge one agent's entry: another browser's choice for another agent stays.
            // An import from browser storage goes first, so a choice already saved wins.
            set: { ...changes, ...(entry && { reasoningDisplay: update.reasoningDisplay?.onlyIfUnset
              ? sql`${JSON.stringify(entry)}::jsonb || ${userWorkspacePreferences.reasoningDisplay}`
              : sql`${userWorkspacePreferences.reasoningDisplay} || ${JSON.stringify(entry)}::jsonb` }), updatedAt: new Date() },
          });
        const { publication } = await persistActivity(txDb, {
          companyId, actorType: "user", actorId: userId,
          action: "workspace_preferences.updated", entityType: "user_preference", entityId: userId,
        });
        return { preference: await workspacePreferenceService(txDb, scope).get(userId), publication };
      });
      // Persistence and its audit are already committed. A live-event failure
      // must not report that the saved personal preference was rolled back.
      try { publishActivity(result.publication); }
      catch (error) { logger.warn({ err: error }, "Could not publish workspace preference update"); }
      return result.preference;
    },
  };
}
