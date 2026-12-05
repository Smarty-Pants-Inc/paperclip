export type ProcessRole = "full" | "board-read";

/** Process-local: never persisted in the shared instance/company settings. */
export function processRole(env: NodeJS.ProcessEnv = process.env): ProcessRole {
  const role = env.PAPERCLIP_PROCESS_ROLE;
  if (role === undefined || role === "full") return "full";
  if (role === "board-read") return "board-read";
  throw new Error("PAPERCLIP_PROCESS_ROLE must be full or board-read");
}
