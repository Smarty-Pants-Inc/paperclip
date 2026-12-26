import { ITEM_TOUCHES, itemTouchesSchema, type ItemTouch } from "@paperclipai/shared";

/** A mark (what saying yes to an item touches) as a list this server knows, or null: none was saved, or something that is no such list. */
export function knownTouches(saved: unknown): ItemTouch[] | null {
  const parsed = itemTouchesSchema.safeParse(saved);
  return parsed.success ? parsed.data : null;
}

/** The mark in one order, so that two lists with the same values are the same mark. Null for no mark. */
export function touchesToSave(touches: readonly ItemTouch[] | null | undefined): ItemTouch[] | null {
  return touches?.length ? ITEM_TOUCHES.filter((value) => touches.includes(value)) : null;
}

/** Whether a saved mark and one that a repeated request brings are the same, no mark on both sides included. */
export function sameTouches(saved: unknown, sent: readonly ItemTouch[] | null | undefined): boolean {
  return JSON.stringify(saved ?? null) === JSON.stringify(touchesToSave(sent));
}

/** The values of a mark that reserve an item. */
export function reservingTouches(touches: readonly ItemTouch[] | null | undefined): ItemTouch[] {
  return (touches ?? []).filter((value) => value !== "none_of_these");
}
