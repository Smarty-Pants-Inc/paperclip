import { runningProcesses } from "../adapters/index.js";

/** Runs this server process is executing, from the claim until their closing is
 * done. Every service instance shares it: a finished run row alone does not say
 * that this server is done with the run. */
export const activeRunExecutions = new Set<string>();

export const liveRunExecutions = {
  has(id: string) {
    return runningProcesses.has(id) || activeRunExecutions.has(id);
  },
};
