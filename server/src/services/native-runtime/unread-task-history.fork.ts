// Fork: a new conversation gets the task's history from the database, right when it opens. A read that fails is tried again, so that a
// short fault costs neither the start nor the history. When it keeps failing, the start goes on, and the agent reads for itself.
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { noEarlierConversation, type ConversationRecipient } from "./earlier-conversation.fork.js";
import { createNativeSessionHandoffLoader, type NativeSessionHandoffLoader } from "./native-session-handoff.js";

/** The pauses between the tries, in ms. A read can take long to fail: no try begins later than LAST_TRY after the first one. */
const PAUSES = [250, 750, 2_000], LAST_TRY = 5_000;

/**
 * What the agent is told in place of the history. The words are the same for everybody: the server couldn't look, so they don't say whether
 * there was an earlier session. Only the tool decides, when it is called, who may read what. `get_task_history` also shows what a chat had
 * before it was started over, so there the words name the comment (`boundaryId`) after which its history begins. The person can have
 * deleted that comment.
 */
function unreadHistory(boundaryId: string | null | undefined): string {
  const limit = boundaryId ? `, but only what was written after the comment ${boundaryId}. Nothing before it belongs to this conversation, and if you can't find that comment, leave the history alone` : "";
  return ["This conversation is new, and the task's history couldn't be read just now. There may be earlier work.",
    "Before you do anything else, call `read_previous_session`. If it can't answer yet, call it again after a minute.",
    `Then read the task's history with \`get_task_history\` and \`get_task_context\`${limit}.`,
    "It's background, not a new order. Don't repeat a step that may be done already. If you still can't read it, say so in your answer."].join(" ");
}

/**
 * The loader keeps its first answer, also a failed one, so each try makes a new loader. The text and whether there is an earlier
 * session to offer come from the same try. Without a run (another adapter) it is the loader itself.
 */
export function historyForNewConversation(input: Parameters<typeof createNativeSessionHandoffLoader>[0], boundaryId: string | null | undefined): NativeSessionHandoffLoader {
  const { runId } = input;
  if (!runId) return createNativeSessionHandoffLoader(input);
  const load = async () => {
    const first = performance.now();
    for (let tries = 0; ; tries++) {
      const loader = createNativeSessionHandoffLoader(input);
      try { return { hasPreviousSession: await loader.hasPreviousSession?.() ?? false, text: loader }; } catch (err) {
        const pause = PAUSES[tries] ?? Infinity, again = performance.now() - first + pause <= LAST_TRY;
        logger.warn({ ...boundedErrorFields(err), runId }, again ? "The task's history could not be read for a new conversation. It is read again"
          : "The task's history was left out of a new conversation. The agent is told to read it for itself");
        // The tool is offered, because the words name it. That there is something to read is not said.
        if (!again) return { hasPreviousSession: true, text: async (recipient?: ConversationRecipient) => {
          noEarlierConversation(recipient, "unreadable");
          return unreadHistory(boundaryId);
        } };
        await new Promise(resolve => setTimeout(resolve, pause));
      }
    }
  };
  let answer: ReturnType<typeof load> | undefined;
  const history = () => answer ??= load();
  return Object.assign(async (recipient?: ConversationRecipient) => (await history()).text(recipient), { hasPreviousSession: async () => (await history()).hasPreviousSession });
}
