/** What the queue knows about a message the session draws instead of the tray: the opt-in timer's countdown, or its
 * failed send. The queue still runs the timer; the message's own line shows it. */
export interface TaskChatQueuedMessageState {
  sendingInSeconds?: number;
  cancel?: () => void;
  failure?: string;
  retry?: () => void;
}
