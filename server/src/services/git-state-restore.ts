/** R53: evidence key on the hold that stays active as the person's wait after a
 * refused Git-state Retry restored the last saved files without a turn. */
export const GIT_STATE_RESTORED_KEY = "gitStateRestored" as const;

/** What that Retry did, shown as the task note and the hold's next action. */
export const GIT_STATE_RESTORED_TEXT = "Retry restored the last saved files. The files that run did not save are kept aside for recovery, "
  + "not applied, and the agent will not repeat its completed actions. Send a message to continue.";
