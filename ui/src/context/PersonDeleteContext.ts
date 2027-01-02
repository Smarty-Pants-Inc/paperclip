import { createContext } from "react";

export interface FileOfTask {
  attachmentId: string;
  filename: string;
}

/** What the person who looks at this task may delete on it. The server decides again on every call. */
export interface PersonDelete {
  /** Deletes a saved message of the viewer's own, and rejects with the server's answer. Null: nothing may be deleted here. */
  deleteMessage: ((commentId: string) => Promise<void>) | null;
  /** Opens the page's question about a file of this task. Null: nothing may be deleted here. */
  askToDeleteFile: ((file: FileOfTask) => void) | null;
  /** When the task's file list was last read, in milliseconds; 0 until then. A file of this task is on a list read after its message. */
  filesReadAt: number;
}

/** Null outside the task page: nothing there offers a delete. */
export const PersonDeleteContext = createContext<PersonDelete | null>(null);
