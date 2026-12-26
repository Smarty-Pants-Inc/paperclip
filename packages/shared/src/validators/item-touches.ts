import { z } from "zod";

/**
 * Fork: what saying yes to a card or an approval touches. The one that asks sends it with the item, and a person's primary
 * agent sends it with an answer for that person. Any of the first four, on either side, reserves the item: the agent answers
 * it only with a message that the person wrote after the item came up. So does an item without a mark.
 */
export const ITEM_TOUCHES = [
  /** A payment, a purchase, a price or anything that costs something. */
  "money",
  /** Text or files that go to somebody outside the organization: an e-mail, a post, a reply to a customer. */
  "words_leaving_the_org",
  /** A right, a role, a key, a password, a sign-in or a connection. */
  "access",
  /** Data or work that is gone afterwards. */
  "deleting",
  /** None of the four. It stands alone. */
  "none_of_these",
] as const;
export type ItemTouch = (typeof ITEM_TOUCHES)[number];

/** A list, because one item can touch more than one of them. */
export const itemTouchesSchema = z.array(z.enum(ITEM_TOUCHES)).min(1).max(ITEM_TOUCHES.length - 1).superRefine((value, ctx) => {
  if (new Set(value).size !== value.length) {
    ctx.addIssue({ code: z.ZodIssueCode.custom, message: "touches must not name a value twice" });
  }
  if (value.length > 1 && value.includes("none_of_these")) {
    ctx.addIssue({ code: z.ZodIssueCode.custom, message: "none_of_these stands alone: leave it out, or send nothing else in touches" });
  }
});

/** What a person's primary agent sends with each answer for that person. The server ignores it from anybody else. */
export const answerForPersonFields = {
  /** What this answer touches, by the agent's own reading. The stricter of this and the asker's mark counts. */
  touches: itemTouchesSchema.optional(),
  /** One sentence that says why. Whoever can open the item reads it. */
  touchesReason: z.string().trim().max(500).optional(),
  /** For a reserved item: the id of a message that started this turn, in which the person wrote after the item came up. */
  citedMessageId: z.string().guid().optional(),
};

/** What a person's primary agent said with one answer for that person, as a reader of the item gets it. */
export type AnswerForPerson = {
  agentId: string;
  agentName: string;
  forUserId: string;
  /** What saying yes touches, by whoever asked. Null: the item had no mark. */
  askerTouches: string[] | null;
  touches: string[];
  reason: string;
  answeredAt: string;
  /** Null when the item needed no words of the person's. `message` is there only for a reader who may open the chat it stands in. */
  words: { message: { issueId: string; commentId: string } | null } | null;
};
