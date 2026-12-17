import { createContext, useContext } from "react";

/**
 * True while the reader has scrolled away from the end of the thread, so the scroller is not following it.
 * A running reply keeps its work rows drawn for such a reader: a fold would make the thread shorter under them.
 */
const ReaderAwayContext = createContext(false);

export const TaskChatReaderAwayProvider = ReaderAwayContext.Provider;

export function useTaskChatReaderAway() {
  return useContext(ReaderAwayContext);
}
