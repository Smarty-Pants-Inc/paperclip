/**
 * Fork: what a person reads while a Retry waits for an earlier turn of the same task (previous-turn-gate.fork.ts).
 * Only these sentences: the server and the pages take them from here.
 */
export const PREVIOUS_TURN_WORDS = {
  /** The wait's name: the strip above the message box, the run list, the task's details. */
  title: "Waiting to avoid double work",
  /** Under the title in the strip. True in both cases below, so it names no time. */
  strip: "Earlier work on this task may still be running, so the agent waits a while and then goes on by itself.",
  /** On the page, when the earlier turn's files are saved. The agent goes on within about three minutes. */
  waiting: "Earlier work on this task may still be running, so the agent is waiting to keep out of its way. The agent goes on by itself within about three minutes.",
  /** On the page, when they are not saved. The agent goes on once the old sandbox has stopped, after an hour at most. */
  waitingForStop: "Earlier work on this task may still be running on the agent’s previous computer, so the agent is waiting for that computer to stop. It goes on by itself once the stop is confirmed, or after up to about an hour if no confirmation comes.",
  /** On the page of the run that did not start. The next one is planned already. */
  run: "This attempt didn’t start, because earlier work on this task could still have been running. The next attempt is already planned and starts by itself.",
  /** Case C, on the page and on the failed run: this start failed, no other one is planned, and a Retry a little later helps. */
  pressAgain: "This start failed. Wait about three minutes, then press Retry.",
} as const;
