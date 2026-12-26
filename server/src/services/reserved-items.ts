import type { ItemTouch } from "@paperclipai/shared";
import { knownTouches, reservingTouches, touchesToSave } from "./item-mark.js";
import { OWNER_PRIMARY_AGENT_APPROVAL_TYPES } from "./owner-primary-agent-answers.js";
import { OWNER_PRIMARY_AGENT_INTERACTION_KINDS } from "./owner-answer-record.js";

/**
 * Whether an item needs its person's own words before their primary agent may answer it. The one place that decides it, for
 * every road by which an agent answers for a person: from the item's kind, the asker's mark (what saying yes touches) and,
 * when there is one, the answering agent's own statement. No setting lifts it.
 *
 * - The stricter of the two counts: one of the four values on either side reserves the item.
 * - An item with no mark is reserved: one from before marks, one that the server made itself, one whose asker left it out,
 *   and one whose saved mark this server does not know.
 * - Where the effect is fixed, the server decides alone, whatever an agent says: a hire, a secret for an agent, a budget.
 * - A kind that is not known here is reserved.
 *
 * `own_click_required` is a rule of its own: there no agent answers at all, with the person's words or without.
 */
export type ItemNeedsWords =
  | { needs: "their_words"; why: { kind: "value"; values: ItemTouch[]; saidBy: "asker" | "answerer" | "both" } | { kind: "no_mark" }
      | { kind: "fixed_effect"; effect: "hire" | "secret" | "budget" } | { kind: "unknown_kind" } }
  | { needs: "nothing"; why: { kind: "none_of_these" } };

/** Kinds of which the effect is fixed. The names are the approval types, and the card that binds a secret to an agent. */
const FIXED_EFFECTS: Readonly<Record<string, "hire" | "secret" | "budget">> = {
  hire_agent: "hire",
  secret_proposal: "secret",
  budget_override_required: "budget",
};

/** Whether the item's text is the asker's own, so that only the asker can say what saying yes touches. */
const isMarkedKind = (kind: string) =>
  ([...OWNER_PRIMARY_AGENT_INTERACTION_KINDS, ...OWNER_PRIMARY_AGENT_APPROVAL_TYPES] as string[]).includes(kind);

export function itemNeedsTheirWords(item: {
  /** The card's kind, the approval's type, or `secret_proposal` for a card that binds a secret. */
  kind: string;
  /** The asker's mark, as it is saved. */
  askerTouches: unknown;
  /** What the answering agent says, once there is one. */
  answererTouches?: readonly ItemTouch[] | null;
}): ItemNeedsWords {
  if (Object.hasOwn(FIXED_EFFECTS, item.kind)) return { needs: "their_words", why: { kind: "fixed_effect", effect: FIXED_EFFECTS[item.kind]! } };
  if (!isMarkedKind(item.kind)) return { needs: "their_words", why: { kind: "unknown_kind" } };
  const mark = knownTouches(item.askerTouches);
  const [asked, answered] = [reservingTouches(mark), reservingTouches(item.answererTouches)];
  if (asked.length || answered.length) {
    return { needs: "their_words", why: { kind: "value", values: touchesToSave([...asked, ...answered])!,
      saidBy: asked.length && answered.length ? "both" : asked.length ? "asker" : "answerer" } };
  }
  return mark ? { needs: "nothing", why: { kind: "none_of_these" } } : { needs: "their_words", why: { kind: "no_mark" } };
}
