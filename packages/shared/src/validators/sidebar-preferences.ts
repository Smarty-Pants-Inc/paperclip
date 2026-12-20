import { z } from "zod";

const sidebarOrderedIdSchema = z.string().guid();

export const sidebarOrderPreferenceSchema = z.object({
  orderedIds: z.array(sidebarOrderedIdSchema),
  updatedAt: z.coerce.date().nullable(),
});

export const upsertSidebarOrderPreferenceSchema = z.object({
  orderedIds: z.array(sidebarOrderedIdSchema),
});

export type UpsertSidebarOrderPreference = z.infer<typeof upsertSidebarOrderPreferenceSchema>;

export const SIDEBAR_NAVIGATION_PINS_MAX = 100;
const SIDEBAR_NAVIGATION_PIN_MAX_LENGTH = 200;
/** The pin that opens the new-task dialog; every other pin is a route or a record. */
export const NEW_TASK_NAVIGATION_PIN = "new-task";

const UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
const RECORD_PIN = new RegExp(`^(?:agent-chat|task|project):(${UUID}):${UUID}$`, "i");
const ROUTE_PIN = /^\/(?!\/)[^\s]*$/;

/** The company a record pin (`agent-chat:`, `task:`, `project:`) belongs to, or null for any other pin. */
export function navigationPinCompanyId(pin: string): string | null {
  return RECORD_PIN.exec(pin)?.[1]?.toLowerCase() ?? null;
}

export function isNavigationPin(pin: string): boolean {
  return pin.length <= SIDEBAR_NAVIGATION_PIN_MAX_LENGTH
    && (pin === NEW_TASK_NAVIGATION_PIN || ROUTE_PIN.test(pin) || RECORD_PIN.test(pin));
}

export const upsertSidebarNavigationPinsSchema = z.object({
  pins: z.array(z.string().refine(isNavigationPin, "Not a navigation pin")).max(SIDEBAR_NAVIGATION_PINS_MAX),
  /** The list this change was made on (null: never saved). When given, the save happens only if the stored list is still that one. */
  expected: z.array(z.string().max(SIDEBAR_NAVIGATION_PIN_MAX_LENGTH)).max(SIDEBAR_NAVIGATION_PINS_MAX).nullable().optional(),
});

export type UpsertSidebarNavigationPins = z.infer<typeof upsertSidebarNavigationPinsSchema>;
