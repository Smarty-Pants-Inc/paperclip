import { createContext } from "react";

/** What the person who looks at this task may delete on it. The server decides again on every call. */
export interface PersonDelete {
  issueId: string;
  /** Deletes a saved message of the viewer's own, and rejects with the server's answer. Null: nothing may be deleted here. */
  deleteMessage: ((commentId: string) => Promise<void>) | null;
  canDeleteFiles: boolean;
  /** When the task's file list was last read, in milliseconds; 0 until then. A message keeps the names of its files in its text, so a
   * file it names that a later list lacks was deleted. */
  filesReadAt: number;
}

/** Null outside the task page: nothing there offers a delete. */
export const PersonDeleteContext = createContext<PersonDelete | null>(null);
