// Fork: a new conversation gets the task's history from the database, right when it opens. A read that fails is tried again, so that a
// short fault costs neither the start nor the history.
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { createNativeSessionHandoffLoader, type NativeSessionHandoffLoader } from "./native-session-handoff.js";

/** The pauses between the tries, in ms. A read can take long to fail: no try begins later than LAST_TRY after the first one. */
const PAUSES = [250, 750, 2_000], LAST_TRY = 5_000;

/**
 * The loader keeps its first answer, also a failed one, so each try makes a new loader. The text and whether there is an earlier
 * session to offer come from the same try. Without a run (another adapter) it is the loader itself.
 */
export function historyForNewConversation(input: Parameters<typeof createNativeSessionHandoffLoader>[0]): NativeSessionHandoffLoader {
  const { runId } = input;
  if (!runId) return createNativeSessionHandoffLoader(input);
  const load = async () => {
    const first = performance.now();
    for (let tries = 0; ; tries++) {
      const loader = createNativeSessionHandoffLoader(input);
      try { return { text: await loader(), hasPreviousSession: await loader.hasPreviousSession?.() ?? false }; } catch (err) {
        const pause = PAUSES[tries] ?? Infinity;
        if (performance.now() - first + pause > LAST_TRY) throw err;
        logger.warn({ ...boundedErrorFields(err), runId }, "The task's history could not be read for a new conversation. It is read again");
        await new Promise(resolve => setTimeout(resolve, pause));
      }
    }
  };
  let answer: ReturnType<typeof load> | undefined;
  const history = () => answer ??= load();
  return Object.assign(async () => (await history()).text, { hasPreviousSession: async () => (await history()).hasPreviousSession });
}
