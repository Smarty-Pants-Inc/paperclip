import { and, eq, isNull, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  companyUserSidebarPreferences,
  userSidebarPreferences,
} from "@paperclipai/db";
import type { SidebarNavigationPins, SidebarOrderPreference } from "@paperclipai/shared";

function normalizeOrderedIds(value: unknown): string[] {
  if (!Array.isArray(value)) return [];

  const orderedIds: string[] = [];
  const seen = new Set<string>();
  for (const item of value) {
    if (typeof item !== "string") continue;
    const trimmed = item.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    orderedIds.push(trimmed);
  }
  return orderedIds;
}

function toPreference(orderedIds: unknown, updatedAt: Date | null): SidebarOrderPreference {
  return {
    orderedIds: normalizeOrderedIds(orderedIds),
    updatedAt,
  };
}

export function sidebarPreferenceService(db: Db) {
  async function getNavigationPins(companyId: string, userId: string): Promise<SidebarNavigationPins> {
    const row = await db.query.companyUserSidebarPreferences.findFirst({
      where: and(
        eq(companyUserSidebarPreferences.companyId, companyId),
        eq(companyUserSidebarPreferences.userId, userId),
      ),
    });
    const pins = row?.navigationPins;
    return { pins: pins == null ? null : normalizeOrderedIds(pins), updatedAt: pins == null ? null : row!.updatedAt };
  }

  return {
    async getCompanyOrder(userId: string): Promise<SidebarOrderPreference> {
      const row = await db.query.userSidebarPreferences.findFirst({
        where: eq(userSidebarPreferences.userId, userId),
      });
      return toPreference(row?.companyOrder ?? [], row?.updatedAt ?? null);
    },

    async upsertCompanyOrder(userId: string, orderedIds: string[]): Promise<SidebarOrderPreference> {
      const now = new Date();
      const normalized = normalizeOrderedIds(orderedIds);
      const [row] = await db
        .insert(userSidebarPreferences)
        .values({
          userId,
          companyOrder: normalized,
          updatedAt: now,
        })
        .onConflictDoUpdate({
          target: [userSidebarPreferences.userId],
          set: {
            companyOrder: normalized,
            updatedAt: now,
          },
        })
        .returning();
      return toPreference(row?.companyOrder ?? normalized, row?.updatedAt ?? now);
    },

    async getProjectOrder(companyId: string, userId: string): Promise<SidebarOrderPreference> {
      const row = await db.query.companyUserSidebarPreferences.findFirst({
        where: and(
          eq(companyUserSidebarPreferences.companyId, companyId),
          eq(companyUserSidebarPreferences.userId, userId),
        ),
      });
      return toPreference(row?.projectOrder ?? [], row?.updatedAt ?? null);
    },

    async upsertProjectOrder(
      companyId: string,
      userId: string,
      orderedIds: string[],
    ): Promise<SidebarOrderPreference> {
      const now = new Date();
      const normalized = normalizeOrderedIds(orderedIds);
      const [row] = await db
        .insert(companyUserSidebarPreferences)
        .values({
          companyId,
          userId,
          projectOrder: normalized,
          updatedAt: now,
        })
        .onConflictDoUpdate({
          target: [companyUserSidebarPreferences.companyId, companyUserSidebarPreferences.userId],
          set: {
            projectOrder: normalized,
            updatedAt: now,
          },
        })
        .returning();
      return toPreference(row?.projectOrder ?? normalized, row?.updatedAt ?? now);
    },

    getNavigationPins: (companyId: string, userId: string) => getNavigationPins(companyId, userId),

    /**
     * Saves a person's pins. With `expected`, it saves only while the stored list is still exactly that list
     * (null: never saved), in one statement, so a client that made its change on an older list cannot erase
     * another client's change; it then gets the stored list back to apply its change to.
     */
    async upsertNavigationPins(
      companyId: string,
      userId: string,
      pins: string[],
      expected?: string[] | null,
    ): Promise<{ saved: true; value: SidebarNavigationPins } | { saved: false; current: SidebarNavigationPins }> {
      const now = new Date();
      const value = { pins: normalizeOrderedIds(pins), updatedAt: now };
      const target = [companyUserSidebarPreferences.companyId, companyUserSidebarPreferences.userId];
      const row = { companyId, userId, navigationPins: value.pins, updatedAt: now };
      if (expected === undefined) {
        await db.insert(companyUserSidebarPreferences).values(row)
          .onConflictDoUpdate({ target, set: { navigationPins: value.pins, updatedAt: now } });
        return { saved: true, value };
      }
      const column = companyUserSidebarPreferences.navigationPins;
      const unchanged = expected === null
        ? isNull(column)
        : sql`${column} = ${JSON.stringify(normalizeOrderedIds(expected))}::jsonb`;
      const updated = await db.update(companyUserSidebarPreferences)
        .set({ navigationPins: value.pins, updatedAt: now })
        .where(and(
          eq(companyUserSidebarPreferences.companyId, companyId),
          eq(companyUserSidebarPreferences.userId, userId),
          unchanged,
        ))
        .returning({ id: companyUserSidebarPreferences.id });
      if (updated.length > 0) return { saved: true, value };
      if (expected === null) {
        const inserted = await db.insert(companyUserSidebarPreferences).values(row)
          .onConflictDoNothing({ target }).returning({ id: companyUserSidebarPreferences.id });
        if (inserted.length > 0) return { saved: true, value };
      }
      return { saved: false, current: await getNavigationPins(companyId, userId) };
    },
  };
}
