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

/** The review of a task's plan: a confirmation of its plan document. It stays open to other agents, whatever the plan touches. */
function isPlanReview(card: { kind?: string | null; payload?: unknown }): boolean {
  const target = (card.payload as { target?: { type?: unknown; key?: unknown } | null } | null | undefined)?.target;
  return card.kind === "request_confirmation" && target?.type === "issue_document" && target.key === "plan";
}

/**
 * Whether the asker's mark closes a card to agents: one of the four values, on a card that is not addressed to an agent and is
 * no plan review. No mark, or one that this server does not know, closes nothing here; it reserves the card for whoever may
 * answer it for the person.
 */
export function markIsForPeople(card: { kind?: string | null; payload?: unknown; touches?: unknown; addresseeAgentId?: string | null }): boolean {
  return reservingTouches(knownTouches(card.touches)).length > 0 && !card.addresseeAgentId && !isPlanReview(card);
}

/** What a person hears, in the agent's words, when what they typed did not decide a marked card. */
const STILL_OPEN = "This card is still open. Please decide on the card itself.";
export const TELL_STILL_OPEN = ` Tell the person, where they wrote it: "${STILL_OPEN}"`;
export const TELL_STILL_OPEN_AFTER_NEWER = ` Read the newer message first. If that one does not decide the card either, tell the person: "${STILL_OPEN}"`;
