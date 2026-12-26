/**
 * Fork: the reason of a run that waits until another run has given the agent's files back. It stands alone because files that
 * import each other in a circle read it while they load: from here it is always there, whichever of them is opened first.
 */
export const AGENT_DIRECTORY_BUSY_RETRY_REASON = "agent_directory_busy";
