import {
  DEFERRED_WAKE_CONTEXT_KEY,
  isParkedBlockedChatPeerCommentPayload,
} from "../../../lib/queued-comment-context.js";
import { parseObject } from "./values.js";

/** The chat session generation a parked blocked-chat peer receipt was saved in. */
export function parkedBlockedChatPeerSessionGeneration(payload: unknown): number {
  const context = parseObject(parseObject(payload)[DEFERRED_WAKE_CONTEXT_KEY]);
  const generation = context.conversationSessionGeneration;
  return typeof generation === "number" && Number.isSafeInteger(generation) && generation >= 0 ? generation : 0;
}

/** A parked peer receipt may be adopted only by a normal chat turn in the same session generation. */
export function parkedBlockedChatPeerAdoptable(input: {
  payload: unknown;
  isConversation: boolean;
  allowParkedBlockedChatPeerComments: boolean;
  conversationSessionGeneration: number;
}): boolean {
  return input.isConversation &&
    input.allowParkedBlockedChatPeerComments &&
    isParkedBlockedChatPeerCommentPayload(input.payload) &&
    parkedBlockedChatPeerSessionGeneration(input.payload) === input.conversationSessionGeneration;
}
