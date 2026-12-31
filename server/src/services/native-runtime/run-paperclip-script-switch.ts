/**
 * The sandboxed run_paperclip_script tool is off unless this deployment turns
 * it on with PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT=true.
 *
 * Off, the tool is neither advertised nor authorized, and the served native
 * tool contract is the one from before the tool existed
 * (paperclip.native-tool-contract.v20). Provider threads keep the tool
 * declarations they started with, so an unchanged contract lets a kept
 * provider session resume on a build with or without this code, in either
 * direction. On, the tool and the contract that declares it (v21) are served.
 *
 * Read at each call so a process picks up its configured environment.
 */
export const RUN_PAPERCLIP_SCRIPT_SWITCH = "PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT";

export function runPaperclipScriptEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env[RUN_PAPERCLIP_SCRIPT_SWITCH]?.trim().toLowerCase() === "true";
}
