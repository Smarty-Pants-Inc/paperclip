/** What the queue knows about a message the session draws instead of the tray: the opt-in timer's countdown, or its
 * failed send. The queue still runs the timer; the message's own line shows it. */
export interface TaskChatQueuedMessageState {
  sendingInSeconds?: number;
  cancel?: () => void;
  failure?: string;
  retry?: () => void;
}

/** The strip's own actions, for the messages the session draws: one change at a time for the whole queue, and none while
 * a Stop is under way. There are none while the strip is not on the page (a pause, or no composer). */
export interface TaskChatQueueControls {
  blocked: boolean;
  steer: (commentId: string) => Promise<void>;
  interrupt: (commentId: string) => Promise<void>;
  discard: (commentId: string) => Promise<void>;
  move: (orderedCommentIds: string[]) => Promise<void>;
  edit: (commentId: string) => void;
}
